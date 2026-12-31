package main

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/blang/semver/v4"
	"github.com/prometheus/client_golang/prometheus"
)

// The two engines publish into one registry. Prometheus refuses to gather two
// descriptors that share a name and disagree about help or labels, so a name
// published by both is a defect that breaks every scrape of a server that has
// the rows to produce it.
//
// That is not a hypothetical. The rename in #71 gave the slot collector the
// name pg_replication_slots_active, which the query engine's built-in map had
// been publishing all along. Every scrape of a server with at least one
// replication slot returned a gather error from then until #74, and the only
// trace was a log line, because pg_exporter_last_scrape_error stayed at 0.
//
// TestBothEnginesGatherTogether catches this at runtime, but only for names
// whose rows exist in the fixture it builds. This check needs no rows and no
// server. It compares every name the built-in maps can declare against every
// name a collector declares, so it covers namespaces no integration fixture
// reaches.
//
// The standing decision of 2026-11-21 is that the query engine collects no
// built-in metric at all, so the correct size of the overlap is zero and will
// stay zero as the remaining namespaces are retired.
func TestTheTwoEnginesShareNoMetricName(t *testing.T) {
	engine := namesTheBuiltinMapsCanDeclare(t)
	collectors := namesTheCollectorsDeclare(t)

	// Either set arriving empty would make the intersection empty for a reason
	// that has nothing to do with the invariant, which is how a check ends up
	// unable to report anything but success. Both guards below are derived
	// from the thing being read, not from a number written down here, because
	// a written-down count goes stale and then gets adjusted to whatever the
	// code does.
	//
	// The engine guard: every namespace that maps at least one column to a
	// metric must contribute at least one name. That catches a reader which
	// returns nothing, or which silently drops a namespace, without this test
	// restating how makeDescMap spells a name.
	wantNamespaces := 0
	for _, mapping := range builtinMetricMaps {
		for _, column := range mapping.columnMappings {
			if column.usage != DISCARD && column.usage != LABEL {
				wantNamespaces++
				break
			}
		}
	}
	gotNamespaces := map[string]bool{}
	for _, namespace := range engine {
		gotNamespaces[namespace] = true
	}
	if len(gotNamespaces) != wantNamespaces {
		t.Fatalf("read names from %d of the %d built-in namespaces that publish one, so this "+
			"test is comparing an incomplete set against the collectors", len(gotNamespaces), wantNamespaces)
	}
	if wantNamespaces == 0 {
		t.Fatalf("no built-in namespace publishes a metric any more, which is the end state " +
			"this project is working towards. Delete this test rather than leave it passing " +
			"because one side is empty")
	}

	var shared []string
	for name := range engine {
		if collectors[name] {
			shared = append(shared, name)
		}
	}
	sort.Strings(shared)

	for _, name := range shared {
		t.Errorf("%s is declared by the query engine's built-in map %q and by a collector. "+
			"Prometheus drops one of the two when it gathers them, and which one varies "+
			"between scrapes. Remove the namespace from builtinMetricMaps, which is the "+
			"standing decision anyway, or rename the collector metric", name, engine[name])
	}
}

// namesTheBuiltinMapsCanDeclare runs the production naming path rather than
// rebuilding it. makeDescMap is what the exporter calls, so a change to how it
// spells a name, such as the _milliseconds suffix on a duration, is reflected
// here without this test being told.
func namesTheBuiltinMapsCanDeclare(t *testing.T) map[string]string {
	t.Helper()

	// makeDescMap substitutes this flag into every namespace. It is a kingpin
	// default, so it is empty until the command line is parsed, and a test
	// binary never parses one.
	previous := *metricPrefix
	*metricPrefix = "pg"
	defer func() { *metricPrefix = previous }()

	fqName := regexp.MustCompile(`fqName: "([^"]+)"`)
	found := map[string]string{}

	// Columns are version gated, so one version does not declare everything.
	// Every supported version is cheap here and leaves no gap.
	for _, version := range []string{"15.0.0", "16.0.0", "17.0.0", "18.0.0", "19.0.0"} {
		descs := makeDescMap(semver.MustParse(version), prometheus.Labels{}, builtinMetricMaps)
		for namespace, mapping := range descs {
			for _, column := range mapping.columnMappings {
				if column.desc == nil {
					continue
				}
				match := fqName.FindStringSubmatch(column.desc.String())
				if match == nil {
					t.Fatalf("could not read a metric name out of %s, so this test is "+
						"comparing nothing against the collectors", column.desc.String())
				}
				found[match[1]] = namespace
			}
		}
	}
	return found
}

// namesTheCollectorsDeclare reads the catalogue rather than parsing the
// collector package, which is a different Go package and keeps its inventory
// reader in a test file. TestCatalogCoversEveryMetric holds the catalogue and
// the collector descriptors to the same set in both directions, so the
// catalogue is the collector name list and a drift fails there first.
func namesTheCollectorsDeclare(t *testing.T) map[string]bool {
	t.Helper()

	const catalogue = "../../docs/metric-catalog.md"
	body, err := os.ReadFile(catalogue)
	if err != nil {
		t.Fatalf("reading %s: %v", catalogue, err)
	}

	// The catalogue guard, also derived. Every row that opens with a quoted
	// name has to parse. Comparing the strict pattern against a loose one
	// catches a regex that stopped matching after a formatting change, which
	// would otherwise show up as an empty overlap and a passing test.
	row := regexp.MustCompile("^\\| `(pg_[a-z0-9_]+)` \\|")
	looksLikeARow := regexp.MustCompile("^\\| `")

	names := map[string]bool{}
	loose := 0
	for _, line := range strings.Split(string(body), "\n") {
		if looksLikeARow.MatchString(line) {
			loose++
		}
		if match := row.FindStringSubmatch(line); match != nil {
			names[match[1]] = true
		}
	}
	if loose == 0 {
		t.Fatalf("%s has no metric rows at all, so the collector side of this comparison is empty", catalogue)
	}
	if len(names) != loose {
		t.Fatalf("%s has %d rows that open with a quoted name but only %d parsed, so this test "+
			"is comparing a partial collector list", catalogue, loose, len(names))
	}
	return names
}
