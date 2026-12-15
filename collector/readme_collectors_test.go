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
	"os"
	"regexp"
	"sort"
	"testing"
)

const readmePath = "../README.md"

// readmeCollectorEntry matches one collector flag entry in the README and the
// default it claims, which sit on consecutive lines:
//
//   - `[no-]collector.locks`
//     Enable the `locks` collector (default: enabled).
//
// The collector name is captured twice, from the flag and from the sentence,
// so that the two can be compared. RE2 has no backreference, so the entry
// naming a different collector than its flag is caught in the loop below
// rather than by the pattern refusing to match.
var readmeCollectorEntry = regexp.MustCompile(
	"(?s)`\\[no-\\]collector\\.([a-z0-9_]+)`\\s*\\n\\s*Enable the `([a-z0-9_]+)` collector \\(default: (enabled|disabled)\\)")

// TestReadmeDocumentsEveryCollector holds the README's flag list to the
// collectors that exist.
//
// The catalogue has TestCatalogRecordsWhetherACollectorRunsByDefault. The
// README had nothing, and it had drifted: six collectors were missing, one
// flag was listed for a collector that is not registered, and four defaults
// were stated backwards: database_wraparound, postmaster and
// stat_wal_receiver all ship enabled and were listed as disabled, and wal
// ships disabled and was listed as enabled. The list is what an operator
// reads before deciding what to turn off, so a wrong default there is a wrong
// decision.
func TestReadmeDocumentsEveryCollector(t *testing.T) {
	content, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("reading the README: %s", err)
	}

	documented := map[string]bool{}
	for _, m := range readmeCollectorEntry.FindAllStringSubmatch(string(content), -1) {
		if _, repeated := documented[m[1]]; repeated {
			t.Errorf("%s is listed twice in the README", m[1])
		}
		if m[1] != m[2] {
			t.Errorf("the README entry for --[no-]collector.%s describes the %s collector, so one of the two names is wrong", m[1], m[2])
		}
		documented[m[1]] = m[3] == "enabled"
	}
	if len(documented) == 0 {
		t.Fatal("no collector flags were found in the README, so this test proves nothing. The entry format has changed and this regex with it")
	}
	if len(collectorDefaults) == 0 {
		t.Fatal("no collectors are registered, so this test proves nothing")
	}

	names := make([]string, 0, len(collectorDefaults))
	for name := range collectorDefaults {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		documentedDefault, listed := documented[name]
		if !listed {
			t.Errorf("the %s collector is registered and the README does not list --[no-]collector.%s", name, name)
			continue
		}
		if documentedDefault != collectorDefaults[name] {
			t.Errorf("the README says --collector.%s defaults to %s and it defaults to %s",
				name, enabledWord(documentedDefault), enabledWord(collectorDefaults[name]))
		}
	}

	listed := make([]string, 0, len(documented))
	for name := range documented {
		listed = append(listed, name)
	}
	sort.Strings(listed)
	for _, name := range listed {
		if _, registered := collectorDefaults[name]; !registered {
			t.Errorf("the README lists --[no-]collector.%s and no collector by that name is registered", name)
		}
	}
}

func enabledWord(enabled bool) string {
	if enabled {
		return "enabled"
	}
	return "disabled"
}
