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

package collector

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"sync/atomic"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

// enginePath is the file that defines the engine's own descriptors, the ones
// Describe is responsible for. A collector's descriptors live in the
// collector's file and are not announced here.
const enginePath = "collector.go"

// engineDescriptors returns the descriptors defined in enginePath and the
// identifiers Describe sends, both read from the source.
//
// Reading the source is what makes this a derivation. A test that names the
// descriptors it expects is a second copy of the list, and the way a list goes
// wrong is that one copy is updated and the other is not. That is the history
// here: TestTheDeferralDescriptorIsDeclared named scrapeDeferredDesc, passed
// for months, and two further descriptors went missing from Describe beside
// it without anything noticing.
func engineDescriptors(t *testing.T) (defined, sent []string) {
	t.Helper()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, enginePath, nil, 0)
	if err != nil {
		t.Fatalf("parsing %s: %s", enginePath, err)
	}

	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.ValueSpec:
			// A descriptor is a variable whose value is a call to
			// prometheus.NewDesc. Anything else in a var block is not one.
			for i, name := range node.Names {
				if i >= len(node.Values) {
					continue
				}
				call, ok := node.Values[i].(*ast.CallExpr)
				if !ok {
					continue
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "NewDesc" {
					continue
				}
				pkg, ok := selector.X.(*ast.Ident)
				if !ok || pkg.Name != "prometheus" {
					continue
				}
				defined = append(defined, name.Name)
			}
		case *ast.FuncDecl:
			if node.Name.Name != "Describe" || node.Recv == nil {
				return true
			}
			// Every channel send in the body, which is the only thing
			// Describe does with a descriptor.
			ast.Inspect(node.Body, func(inner ast.Node) bool {
				send, ok := inner.(*ast.SendStmt)
				if !ok {
					return true
				}
				if ident, ok := send.Value.(*ast.Ident); ok {
					sent = append(sent, ident.Name)
				}
				return true
			})
		}
		return true
	})

	sort.Strings(defined)
	sort.Strings(sent)
	return defined, sent
}

// TestEveryEngineDescriptorIsDeclared checks that Describe announces every
// descriptor the engine defines, and nothing it does not.
//
// A descriptor emitted without being declared passes an ordinary registry and
// fails Gather on a pedantic one, so the shipped handler never reports it. It
// is invisible until somebody registers the engine somewhere stricter.
func TestEveryEngineDescriptorIsDeclared(t *testing.T) {
	defined, sent := engineDescriptors(t)

	// The premise. An empty derivation would agree with an empty Describe and
	// report nothing, which is the shape of check this exists to replace.
	if len(defined) == 0 {
		t.Fatalf("no descriptor definitions were found in %s, so this test proves nothing", enginePath)
	}
	if len(sent) == 0 {
		t.Fatalf("Describe was read as sending nothing, so this test proves nothing")
	}

	announced := map[string]bool{}
	for _, name := range sent {
		announced[name] = true
	}
	for _, name := range defined {
		if !announced[name] {
			t.Errorf("%s defines %s and Describe does not announce it, so a pedantic registry refuses the series", enginePath, name)
		}
	}

	owned := map[string]bool{}
	for _, name := range defined {
		owned[name] = true
	}
	for _, name := range sent {
		if !owned[name] {
			t.Errorf("Describe announces %s, which %s does not define as a descriptor; if the engine really owns a descriptor from another file, this test needs widening rather than silencing", name, enginePath)
		}
	}
}

// unsupportedEngine is deferringEngine's sibling for the other path that was
// emitting an undeclared descriptor, the collector the server cannot run.
type unsupportedEngine struct {
	p     PostgresCollector
	local map[string]Collector
}

func (u unsupportedEngine) Describe(ch chan<- *prometheus.Desc) { u.p.Describe(ch) }

func (u unsupportedEngine) Collect(ch chan<- prometheus.Metric) {
	runLocalCollectors(context.Background(), u.local, &instance{dsn: "postgresql://probe@198.51.100.9:5432/app"},
		ch, log.NewNopLogger(), "app")
}

// TestTheUnsupportedDescriptorIsDeclared is the behaviour behind the
// derivation above, for the descriptor that was actually missing.
//
// The source check says Describe announces it. This says a pedantic registry
// accepts the series, which is the thing an operator would hit. Before the
// fix this gather failed with an unregistered descriptor, and after PR #61 it
// was reachable on every non-Aurora server on every scrape rather than only
// on Aurora.
func TestTheUnsupportedDescriptorIsDeclared(t *testing.T) {
	var ran atomic.Int32

	engine := unsupportedEngine{
		p:     PostgresCollector{logger: log.NewNopLogger()},
		local: localCollectors(1, &ran, Unsupported(UnsupportedDistribution)),
	}

	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(engine); err != nil {
		t.Fatalf("registering: %s", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gathering an unsupported collector through a pedantic registry: %s", err)
	}

	// The premise. A gather that produced nothing would pass the check above
	// without having exercised the descriptor at all.
	found := false
	for _, f := range families {
		if f.GetName() == "pg_scrape_collector_unsupported" {
			found = true
		}
	}
	if !found {
		t.Errorf("the unsupported series was not gathered, so this proves nothing: %d families", len(families))
	}
	if ran.Load() != 1 {
		t.Errorf("the collector ran %d times, want 1, so the gathered series is not the one this test is about", ran.Load())
	}
}
