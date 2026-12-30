// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// New in postgres_exporter_ng, 2026. No copyright line: this is newly written
// code and its holder is not settled, so none is asserted.

// Reading the metrics this package defines, out of the package itself.
//
// The catalogue has to describe every metric the exporter publishes, and a
// catalogue maintained by hand beside the code describes whatever it described
// when someone last remembered. So the mechanical half is read from the source
// with Go's own parser: names, labels and the file each one lives in.
//
// The extractor fails rather than skipping. A descriptor built in a shape it
// cannot resolve is a metric that would otherwise be absent from the inventory
// and therefore absent from everything checked against it, which is the same
// silent gap this exists to close.

package collector

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"strconv"
	"strings"
)

// metricDefinition is one prometheus.NewDesc in this package.
type metricDefinition struct {
	Name   string
	Help   string
	Labels []string
	File   string
	Line   int
	// Symbol is the package-level variable the descriptor is assigned to, or
	// the map key it is stored under. It is how a value type found at an
	// emission site is attached back to the metric.
	Symbol string
	// Types are the prometheus value types this descriptor is emitted with.
	// More than one is a finding, not a shape to accommodate.
	Types []string
}

// packageSymbols holds the package-level string and []string values the
// descriptor calls refer to, so an identifier can be resolved to what it
// stands for.
type packageSymbols struct {
	strings map[string]string
	slices  map[string][]string
}

// parsePackageFiles parses every source file of the package in dir except the
// tests. Reading the directory rather than using parser.ParseDir, which is
// deprecated and which this does not need: the question is what the package
// declares, not which build configuration selects it.
func parsePackageFiles(dir string) (*token.FileSet, []*ast.File, error) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("reading %s: %w", dir, err)
	}

	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, dir+"/"+name, nil, 0)
		if err != nil {
			return nil, nil, fmt.Errorf("parsing %s: %w", name, err)
		}
		files = append(files, file)
	}
	if len(files) == 0 {
		return nil, nil, fmt.Errorf("no source files found in %s", dir)
	}
	return fset, files, nil
}

// labelFreeCollectors returns, for every collector that uses at least one
// descriptor with no labels, the names of the series those descriptors carry.
//
// It is derived rather than listed, in two steps, because a hand-written list
// goes stale silently. First every prometheus.NewDesc in the package with an
// empty label slice. Then every file that names one of those descriptors,
// which is not always the file that declares it: aurora_replication publishes
// pg_replication.go's two descriptors and declares none of its own, so a check
// that looked only at declarations would miss the collector this test was
// written for.
//
// The second step looks for the descriptor's variable in the positions that
// hand it onwards: an argument to a call, the right of an assignment or a var
// declaration, an element of a composite literal, the value of a keyed
// element, a returned result. It used to match one shape only, the first
// argument of prometheus.MustNewConstMetric, which left four ways of
// emitting the same descriptor unseen: assigning it to a local first,
// holding it in a slice, passing it to a helper closure like the one in
// pg_stat_walreceiver.go, and calling prometheus.NewConstMetric instead of
// the Must form. The scope check then passed for a database-scoped collector
// publishing a label-free series, which is the defect it exists to catch.
//
// Matching every mention instead was tried and gave up too much. It reported
// a collector that only compares the variable, one that declares a descriptor
// and never emits it, and one with an unrelated local of the same name. The
// hand-on positions keep the four shapes above and drop the first two.
//
// The third is narrowed rather than dropped. Nothing here resolves an
// identifier to the object it names, so a local variable called
// pgReplicationLag is indistinguishable from the descriptor. A local that
// only gets compared is quiet now, and one that reaches any of the positions
// above still reports. That needs a local named exactly after one of seven
// package-level descriptors, and it fails loudly when it happens.
//
// The keyed-element and return cases are not decoration. sharedLabelsMetric
// is constructed as a keyed literal in pg_stat_user_tables.go, so without
// them the derivation was blind to a shape this package already writes.
//
// A bare identifier sent on a channel is left out deliberately rather than
// by omission. PostgresCollector.Describe in collector.go sends descriptors
// on one, and describing a descriptor publishes no series, so counting a send
// would make that function a scope failure the moment a label-free descriptor
// joined the list. The count of them was written here and went stale the next
// time Describe changed, which is why it is not written here now. A descriptor used as a map key is
// left out for the same kind of reason: a key position is where a descriptor
// is looked up, not where it is handed on.
//
// What is left proves use rather than emission. A bare assignment such as
// _, _ = pgX, pgY counts, so the messages say a collector uses a descriptor
// rather than that it publishes a series.
//
// One shape is still invisible here: a descriptor built inside a function
// rather than assigned to a package-level variable. readMetricInventory does
// not see it either, so it has no Symbol to match. TestCatalogCoversEveryMetric
// fails on that case, which is why it is left to it.
func labelFreeCollectors(dir string) (map[string][]string, error) {
	defs, err := readMetricInventory(dir)
	if err != nil {
		return nil, err
	}
	registered, err := readCollectorRegistrations(dir)
	if err != nil {
		return nil, err
	}
	fset, files, err := parsePackageFiles(dir)
	if err != nil {
		return nil, err
	}

	// The package-level variable each label-free descriptor is assigned to,
	// and the metric name it stands for.
	nameOf := map[string]string{}
	for _, d := range defs {
		if len(d.Labels) == 0 && d.Symbol != "" {
			nameOf[d.Symbol] = d.Name
		}
	}
	if len(nameOf) == 0 {
		return nil, fmt.Errorf("no label-free descriptors found in %s", dir)
	}

	out := map[string][]string{}
	seen := map[string]bool{}
	var failures []string
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			// The positions that hand a descriptor onwards: an argument to a
			// call, the right of an assignment or a var declaration, an
			// element of a composite literal. A descriptor reaches a
			// MustNewConstMetric through one of these however many steps it
			// takes to get there.
			var handedOn []ast.Expr
			switch node := n.(type) {
			case *ast.CallExpr:
				handedOn = node.Args
			case *ast.AssignStmt:
				handedOn = node.Rhs
			case *ast.ValueSpec:
				handedOn = node.Values
			case *ast.CompositeLit:
				handedOn = node.Elts
			case *ast.KeyValueExpr:
				handedOn = []ast.Expr{node.Value}
			case *ast.ReturnStmt:
				handedOn = node.Results
			default:
				return true
			}

			for _, expr := range handedOn {
				ident, ok := expr.(*ast.Ident)
				if !ok {
					continue
				}
				metric, ok := nameOf[ident.Name]
				if !ok {
					continue
				}
				pos := fset.Position(ident.Pos())
				path := trimDir(pos.Filename)
				collector, ok := registered[path]
				if !ok {
					failures = append(failures,
						fmt.Sprintf("%s:%d passes on the label-free descriptor for %s and the file registers no collector, so its scope cannot be checked",
							path, pos.Line, metric))
					continue
				}
				if key := collector + "/" + metric; !seen[key] {
					seen[key] = true
					out[collector] = append(out[collector], metric)
				}
			}
			return true
		})
	}
	if len(failures) > 0 {
		return nil, fmt.Errorf("reading label-free emitters:\n%s", strings.Join(failures, "\n"))
	}
	for _, metrics := range out {
		sort.Strings(metrics)
	}
	return out, nil
}

// readCollectorRegistrations returns the collector name each source file
// registers, keyed by file name. Every collector file calls registerCollector
// once from its init, which is what makes a descriptor's file enough to say
// which collector publishes it.
func readCollectorRegistrations(dir string) (map[string]string, error) {
	fset, files, err := parsePackageFiles(dir)
	if err != nil {
		return nil, err
	}
	symbols := collectSymbols(files)

	out := map[string]string{}
	var failures []string
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			ident, ok := call.Fun.(*ast.Ident)
			if !ok || ident.Name != "registerCollector" || len(call.Args) == 0 {
				return true
			}
			pos := fset.Position(call.Pos())
			path := trimDir(pos.Filename)
			name, err := resolveName(call.Args[0], symbols)
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s:%d: %s", path, pos.Line, err))
				return true
			}
			if previous, seen := out[path]; seen {
				failures = append(failures,
					fmt.Sprintf("%s registers both %s and %s, so a descriptor in it no longer names one collector", path, previous, name))
				return true
			}
			out[path] = name
			return true
		})
	}
	if len(failures) > 0 {
		return nil, fmt.Errorf("reading collector registrations:\n%s", strings.Join(failures, "\n"))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no registerCollector calls found in %s", dir)
	}
	return out, nil
}

// readMetricInventory parses the non-test files of this package and returns
// every metric a prometheus.NewDesc call defines.
func readMetricInventory(dir string) ([]metricDefinition, error) {
	fset, files, err := parsePackageFiles(dir)
	if err != nil {
		return nil, err
	}

	symbols := collectSymbols(files)

	var out []metricDefinition
	var failures []string
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !isSelector(call.Fun, "prometheus", "NewDesc") {
				return true
			}
			pos := fset.Position(call.Pos())
			def := metricDefinition{File: trimDir(pos.Filename), Line: pos.Line}

			if len(call.Args) < 3 {
				failures = append(failures,
					fmt.Sprintf("%s:%d: NewDesc with %d arguments", def.File, def.Line, len(call.Args)))
				return true
			}

			name, err := resolveName(call.Args[0], symbols)
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s:%d: %s", def.File, def.Line, err))
				return true
			}
			def.Name = name

			labels, err := resolveStrings(call.Args[2], symbols)
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s:%d: labels: %s", def.File, def.Line, err))
				return true
			}
			def.Labels = labels

			if help, err := resolveString(call.Args[1], symbols); err == nil {
				def.Help = help
			}

			out = append(out, def)
			return true
		})
	}

	if len(failures) > 0 {
		return nil, fmt.Errorf("could not read %d descriptor(s):\n  %s",
			len(failures), strings.Join(failures, "\n  "))
	}

	attachSymbols(files, fset, out)
	attachValueTypes(files, out)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].File < out[j].File
	})
	return out, nil
}

// collectSymbols records every package-level string and []string value, so an
// identifier used as a name part or a label list can be resolved.
func collectSymbols(files []*ast.File) packageSymbols {
	sym := packageSymbols{strings: map[string]string{}, slices: map[string][]string{}}
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || (gen.Tok != token.CONST && gen.Tok != token.VAR) {
				continue
			}
			for _, spec := range gen.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					if s, err := resolveString(vs.Values[i], sym); err == nil {
						sym.strings[name.Name] = s
						continue
					}
					if ss, err := resolveStrings(vs.Values[i], sym); err == nil {
						sym.slices[name.Name] = ss
					}
				}
			}
		}
	}
	return sym
}

// resolveName reads a descriptor's fully qualified name, which is either a
// literal or a BuildFQName of three parts.
func resolveName(expr ast.Expr, sym packageSymbols) (string, error) {
	if call, ok := expr.(*ast.CallExpr); ok && isSelector(call.Fun, "prometheus", "BuildFQName") {
		if len(call.Args) != 3 {
			return "", fmt.Errorf("BuildFQName with %d arguments", len(call.Args))
		}
		parts := make([]string, 0, 3)
		for _, arg := range call.Args {
			s, err := resolveString(arg, sym)
			if err != nil {
				return "", fmt.Errorf("BuildFQName argument: %w", err)
			}
			if s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "_"), nil
	}
	s, err := resolveString(expr, sym)
	if err != nil {
		return "", fmt.Errorf("metric name: %w", err)
	}
	return s, nil
}

// resolveString reads a string literal, a known identifier, or a concatenation
// of those.
func resolveString(expr ast.Expr, sym packageSymbols) (string, error) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind != token.STRING {
			return "", fmt.Errorf("a %s literal where a string was expected", e.Kind)
		}
		return strconv.Unquote(e.Value)
	case *ast.Ident:
		if v, ok := sym.strings[e.Name]; ok {
			return v, nil
		}
		return "", fmt.Errorf("unknown identifier %q", e.Name)
	case *ast.BinaryExpr:
		if e.Op != token.ADD {
			return "", fmt.Errorf("unsupported operator %s", e.Op)
		}
		left, err := resolveString(e.X, sym)
		if err != nil {
			return "", err
		}
		right, err := resolveString(e.Y, sym)
		if err != nil {
			return "", err
		}
		return left + right, nil
	default:
		return "", fmt.Errorf("unsupported expression %T", expr)
	}
}

// resolveStrings reads a []string literal, nil, or a known identifier.
func resolveStrings(expr ast.Expr, sym packageSymbols) ([]string, error) {
	switch e := expr.(type) {
	case *ast.Ident:
		if e.Name == "nil" {
			return nil, nil
		}
		if v, ok := sym.slices[e.Name]; ok {
			return append([]string{}, v...), nil
		}
		return nil, fmt.Errorf("unknown identifier %q", e.Name)
	case *ast.CompositeLit:
		out := []string{}
		for _, el := range e.Elts {
			s, err := resolveString(el, sym)
			if err != nil {
				return nil, err
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported expression %T", expr)
	}
}

func isSelector(expr ast.Expr, pkg, name string) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == pkg
}

func trimDir(path string) string {
	if i := strings.LastIndex(path, "/"); i >= 0 {
		return path[i+1:]
	}
	return path
}

// attachSymbols records which variable or map key each descriptor is stored
// under, by position: the inventory already knows where every NewDesc call is,
// so the enclosing assignment identifies it.
func attachSymbols(files []*ast.File, fset *token.FileSet, defs []metricDefinition) {
	byPos := map[string]int{}
	for i, d := range defs {
		byPos[fmt.Sprintf("%s:%d", d.File, d.Line)] = i
	}
	key := func(n ast.Node) (int, bool) {
		pos := fset.Position(n.Pos())
		i, ok := byPos[fmt.Sprintf("%s:%d", trimDir(pos.Filename), pos.Line)]
		return i, ok
	}

	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.ValueSpec:
				for i, v := range node.Values {
					if i >= len(node.Names) {
						continue
					}
					if j, ok := key(v); ok {
						defs[j].Symbol = node.Names[i].Name
					}
				}
			case *ast.KeyValueExpr:
				if j, ok := key(node.Value); ok {
					if lit, isLit := node.Key.(*ast.BasicLit); isLit {
						if s, err := strconv.Unquote(lit.Value); err == nil {
							defs[j].Symbol = s
						}
					}
				}
			}
			return true
		})
	}
}

// attachValueTypes finds where each descriptor is turned into a metric and
// records the prometheus value type used there.
//
// Three shapes produce a metric in this package: MustNewConstMetric, the emit
// closure the shared-label collectors use, and a sharedLabelsMetric literal.
// All three take the descriptor first or as a named field, so the descriptor's
// symbol is what links an emission back to the inventory.
func attachValueTypes(files []*ast.File, defs []metricDefinition) {
	index := map[string]int{}
	for i, d := range defs {
		if d.Symbol != "" {
			index[d.Symbol] = i
		}
	}
	record := func(symbol, vtype string) {
		if i, ok := index[symbol]; ok && vtype != "" && !containsString(defs[i].Types, vtype) {
			defs[i].Types = append(defs[i].Types, vtype)
		}
	}

	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CallExpr:
				name := calleeName(node.Fun)
				if len(node.Args) < 1 {
					return true
				}
				switch name {
				case "MustNewConstMetric", "NewConstMetric", "emit":
					// The value type is the argument after the descriptor.
					if len(node.Args) >= 2 {
						record(descSymbol(node.Args[0]), valueTypeName(node.Args[1]))
					}
				case "MustNewConstHistogram", "NewConstHistogram":
					// A histogram carries no value type; its shape is the type.
					record(descSymbol(node.Args[0]), "Histogram")
				case "MustNewConstSummary", "NewConstSummary":
					record(descSymbol(node.Args[0]), "Summary")
				case "gauge":
					// A local closure in collector.go that wraps
					// MustNewConstMetric with GaugeValue and the server label.
					// Named here rather than followed, because the alternative
					// is a metric with no type at all, which
					// TestEveryMetricHasExactlyOneValueType then reports.
					record(descSymbol(node.Args[0]), "Gauge")
				}
			case *ast.CompositeLit:
				var symbol, vtype string
				for _, el := range node.Elts {
					kv, ok := el.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					ident, ok := kv.Key.(*ast.Ident)
					if !ok {
						continue
					}
					switch ident.Name {
					case "desc":
						symbol = descSymbol(kv.Value)
					case "vtype":
						vtype = valueTypeName(kv.Value)
					}
				}
				record(symbol, vtype)
			}
			return true
		})
	}
}

// descSymbol names the descriptor an expression refers to: a bare variable, or
// a map lookup with a literal key.
func descSymbol(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.IndexExpr:
		if lit, ok := e.Index.(*ast.BasicLit); ok {
			if s, err := strconv.Unquote(lit.Value); err == nil {
				return s
			}
		}
	}
	return ""
}

func valueTypeName(expr ast.Expr) string {
	if sel, ok := expr.(*ast.SelectorExpr); ok {
		if ident, ok := sel.X.(*ast.Ident); ok && ident.Name == "prometheus" {
			return strings.TrimSuffix(sel.Sel.Name, "Value")
		}
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

func calleeName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		return e.Sel.Name
	case *ast.Ident:
		return e.Name
	}
	return ""
}

func containsString(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}
