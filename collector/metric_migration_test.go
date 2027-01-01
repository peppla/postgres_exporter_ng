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

// Keeping the migration mapping and the shipped query files in step.
//
// docs/metric-migration.md says what replaces each namespace in the query
// files PMM ships. The files are data rather than code, so a namespace can be
// added to one without anything noticing, and the first sign would be a
// retirement that quietly dropped it.

package collector

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v2"
)

const migrationPath = "../docs/metric-migration.md"

// shippedQueryFiles are the query files this repository ships, relative to
// the collector package. All of them. queries-postgres-uptime.yml was missing
// from this list, so its namespace was in no document and no drift check, and
// a namespace added to it would have stayed invisible.
var shippedQueryFiles = []string{
	"../queries-postgres-uptime.yml",
}

// retiredNamespaces were shipped in a query file that no longer exists:
// queries-hr.yml, removed on 2026-12-12, queries-mr.yaml, removed on
// 2026-12-29, and queries-lr.yaml, removed on 2026-12-31. Each was removed
// once every metric in it had a replacement or a recorded decision not to
// replace it.
//
// They are listed here because deleting the file deleted what
// TestMigrationMappingCoversEveryShippedNamespace reads. Without this list the
// mapping rows for these six could be deleted and no test would notice, which
// would leave somebody upgrading with no record of where their metrics went.
// The rows outlive the file precisely because the file is gone.
var retiredNamespaces = []string{
	"pg_custom_replication_slots",
	"pg_custom_stat_wal_receiver",
	"pg_custom_stat_replication",
	"pg_custom_stat_activity_walsender",
	"pg_custom_stat_subscription",
	"pg_custom_publication",

	// queries-mr.yaml. These three are not pg_custom_ names. The file used
	// namespaces that collide with the collectors publishing the same
	// measurement, which is why two of its three metrics were published
	// twice under one name and separated only by the server label.
	"pg_replication",
	"pg_postmaster",
	"pg_database",

	// queries-lr.yaml. The first two collide with the collectors publishing
	// the same measurement, which is why nineteen of its metrics were
	// published twice under one name. The third is the last pg_custom_
	// namespace that shipped.
	"pg_stat_user_tables",
	"pg_statio_user_tables",
	"pg_custom_database_size_custom",
}

// retiredMetrics is every metric queries-hr.yml published, recovered from the
// file at the commit before it was deleted. The breaking changes document
// needs a removal row for each one, and nothing else holds it to that now
// that the file TestBreakingChangesListEveryCustomMetric read is gone.
//
// Namespaces are not enough here. A namespace name is a prefix of every one
// of its metric names, so a check for the namespace is satisfied by any one
// surviving row: 18 of these 24 rows could be deleted and a namespace check
// would still pass. The list is spelled out metric by metric for that reason.
var retiredMetrics = []string{
	"pg_custom_replication_slots_active",
	"pg_custom_replication_slots_restart_lsn_bytes",
	"pg_custom_replication_slots_confirmed_flush_lsn_bytes",
	"pg_custom_stat_wal_receiver_written_lsn_bytes",
	"pg_custom_stat_wal_receiver_latest_end_lsn_bytes",
	"pg_custom_stat_wal_receiver_lag_bytes",
	"pg_custom_stat_wal_receiver_latest_end_time_seconds",
	"pg_custom_stat_wal_receiver_lag_time_seconds",
	"pg_custom_stat_wal_receiver_last_msg_send_time_seconds",
	"pg_custom_stat_wal_receiver_last_msg_receipt_time_seconds",
	"pg_custom_stat_replication_flush_lsn_bytes",
	"pg_custom_stat_replication_write_lsn_bytes",
	"pg_custom_stat_replication_replay_lsn_bytes",
	"pg_custom_stat_replication_write_lag_seconds",
	"pg_custom_stat_replication_flush_lag_seconds",
	"pg_custom_stat_replication_replay_lag_seconds",
	"pg_custom_stat_activity_walsender_backend_start_unix",
	"pg_custom_stat_subscription_received_lsn",
	"pg_custom_stat_subscription_last_msg_send_time",
	"pg_custom_stat_subscription_last_msg_receipt_time",
	"pg_custom_publication_puballtables",
	"pg_custom_publication_pubinsert",
	"pg_custom_publication_pubupdate",
	"pg_custom_publication_pubdelete",
}

// TestRetiredNamespacesKeepTheirMappingRows holds the mapping for a query file
// that no longer exists. The migration document maps namespaces, so that side
// is checked per namespace. The breaking changes document lists one row per
// metric, so that side is checked per metric.
func TestRetiredNamespacesKeepTheirMappingRows(t *testing.T) {
	mapping, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("reading the migration mapping: %s", err)
	}
	breaking, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}
	for _, ns := range retiredNamespaces {
		if !strings.Contains(string(mapping), "`"+ns+"`") {
			t.Errorf("%s was retired and the migration mapping no longer mentions it. The file is gone, so this row is the only record of what replaced it", ns)
		}
	}

	rows := map[string]bool{}
	for _, m := range removalRow.FindAllStringSubmatch(string(breaking), -1) {
		rows[m[1]] = true
	}
	for _, name := range retiredMetrics {
		if !rows[name] {
			t.Errorf("%s was retired and the breaking changes have no removal row for it. The file is gone, so this row is the only record of where it went", name)
		}
	}

	if len(retiredNamespaces) == 0 || len(retiredMetrics) == 0 {
		t.Fatal("nothing retired was checked, so this test proves nothing")
	}
}

// retiredMRMetrics is every metric queries-mr.yaml published, recovered from
// the file at the commit before it was deleted.
//
// Three, and they do not behave like the hr ones. Two are names a collector
// publishes as well, so what the retirement removes is the duplicate copy and
// not the metric. The third is a name nothing else publishes, so it is a
// removal in the ordinary sense. The table has to say which is which, because
// "your metric is gone" and "your metric stopped arriving twice" need
// different things from the reader.
var retiredMRMetrics = []string{
	"pg_replication_lag",
	"pg_postmaster_start_time_seconds",
	"pg_database_size_bytes",
}

// mrRemovalRow matches a row of the queries-mr.yaml table.
//
// It has its own shape rather than reusing removalRow because these are not
// pg_custom_ names, and a regex loose enough to match them would also match
// any other table row that opens with a pg_ metric name. That would let the
// check pass on a document that had lost the table.
var mrRemovalRow = regexp.MustCompile("(?m)^\\| `(pg_[a-z0-9_]+)` \\| (?:removed|the duplicate copy goes[^|]*) \\|")

// TestTheRetiredMediumResolutionMetricsAreWrittenDown is the hr check's
// counterpart for queries-mr.yaml, which was removed on 2026-12-29.
func TestTheRetiredMediumResolutionMetricsAreWrittenDown(t *testing.T) {
	content, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}

	listed := map[string]bool{}
	for _, m := range mrRemovalRow.FindAllStringSubmatch(string(content), -1) {
		listed[m[1]] = true
	}
	if len(listed) == 0 {
		t.Fatal("the queries-mr.yaml table was not found in the breaking changes, so this test proves nothing")
	}

	for _, name := range retiredMRMetrics {
		if !listed[name] {
			t.Errorf("queries-mr.yaml published %s and the breaking changes have no row saying what happened to it. The file is gone, so this row is the only record", name)
		}
	}
}

// retiredLRMetrics is every metric queries-lr.yaml published, recovered from
// the file at the commit before it was deleted.
//
// Twenty-eight, and they split three ways. Nineteen are names a collector
// publishes too, so the retirement ends a double publication. Eight are the
// statio names the collector spells with blocks rather than blks, so those
// are renames. One is the last pg_custom_ name that shipped. The table has to
// say which is which.
//
// The list is written out rather than derived, because the file it would be
// derived from is the thing that is gone.
var retiredLRMetrics = []string{
	"pg_stat_user_tables_seq_scan",
	"pg_stat_user_tables_seq_tup_read",
	"pg_stat_user_tables_idx_scan",
	"pg_stat_user_tables_idx_tup_fetch",
	"pg_stat_user_tables_n_tup_ins",
	"pg_stat_user_tables_n_tup_upd",
	"pg_stat_user_tables_n_tup_del",
	"pg_stat_user_tables_n_tup_hot_upd",
	"pg_stat_user_tables_n_live_tup",
	"pg_stat_user_tables_n_dead_tup",
	"pg_stat_user_tables_n_mod_since_analyze",
	"pg_stat_user_tables_last_vacuum",
	"pg_stat_user_tables_last_autovacuum",
	"pg_stat_user_tables_last_analyze",
	"pg_stat_user_tables_last_autoanalyze",
	"pg_stat_user_tables_vacuum_count",
	"pg_stat_user_tables_autovacuum_count",
	"pg_stat_user_tables_analyze_count",
	"pg_stat_user_tables_autoanalyze_count",
	"pg_statio_user_tables_heap_blks_read",
	"pg_statio_user_tables_heap_blks_hit",
	"pg_statio_user_tables_idx_blks_read",
	"pg_statio_user_tables_idx_blks_hit",
	"pg_statio_user_tables_toast_blks_read",
	"pg_statio_user_tables_toast_blks_hit",
	"pg_statio_user_tables_tidx_blks_read",
	"pg_statio_user_tables_tidx_blks_hit",
	"pg_custom_database_size_custom_bytes",
}

// lrRemovalRow matches a row of the queries-lr.yaml table.
//
// Its own shape, for the reason mrRemovalRow has one. The three phrases are
// the three outcomes, so a row that says something else is not a row this
// check will accept and a table that lost its second column stops matching.
var lrRemovalRow = regexp.MustCompile("(?m)^\\| `(pg_[a-z0-9_]+)` \\| (?:the duplicate copy goes|renamed to|replaced by)[^|]*\\|")

// TestTheRetiredLowResolutionMetricsAreWrittenDown is the same check again
// for queries-lr.yaml, which was removed on 2026-12-31.
//
// It is the last of the three. queries-hr.yml, queries-mr.yaml and
// queries-lr.yaml are all gone, and what each published survives only in
// docs/breaking-changes.md, which is what these checks hold in place.
func TestTheRetiredLowResolutionMetricsAreWrittenDown(t *testing.T) {
	content, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}

	listed := map[string]bool{}
	for _, m := range lrRemovalRow.FindAllStringSubmatch(string(content), -1) {
		listed[m[1]] = true
	}
	if len(listed) == 0 {
		t.Fatal("the queries-lr.yaml table was not found in the breaking changes, so this test proves nothing")
	}

	for _, name := range retiredLRMetrics {
		if !listed[name] {
			t.Errorf("queries-lr.yaml published %s and the breaking changes have no row saying what happened to it. The file is gone, so this row is the only record", name)
		}
	}

	if len(retiredLRMetrics) != 28 {
		t.Fatalf("queries-lr.yaml published 28 metrics and this list has %d, so one of them is unaccounted for", len(retiredLRMetrics))
	}
}

// queryFileNamespace is as much of a namespace as this test needs.
type queryFileNamespace struct {
	Metrics []map[string]struct {
		Usage string `yaml:"usage"`
	} `yaml:"metrics"`
}

// TestMigrationMappingCoversEveryShippedNamespace is the drift check.
//
// Every namespace in a shipped query file needs a row saying what replaces it,
// including "nothing". A namespace with no row is one nobody has decided
// about, and the decision that matters is whether retiring the file loses it.
func TestMigrationMappingCoversEveryShippedNamespace(t *testing.T) {
	mapping, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("reading the migration mapping: %s", err)
	}
	text := string(mapping)

	var found int
	for _, path := range shippedQueryFiles {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %s", path, err)
		}
		doc := map[string]queryFileNamespace{}
		if err := yaml.Unmarshal(content, &doc); err != nil {
			t.Fatalf("parsing %s: %s", path, err)
		}
		if len(doc) == 0 {
			t.Errorf("%s defines no namespaces, so this test proves nothing about it", path)
		}

		names := make([]string, 0, len(doc))
		for ns := range doc {
			names = append(names, ns)
		}
		sort.Strings(names)

		for _, ns := range names {
			found++
			if !strings.Contains(text, "`"+ns+"`") {
				t.Errorf("%s defines %s, which the migration mapping does not mention. Say what replaces it, or that nothing does",
					path, ns)
			}
		}
	}
	if found == 0 {
		t.Fatal("no namespaces were read from the query files")
	}

	// The file it maps into has to exist too, or the mapping points nowhere.
	if _, err := os.Stat(catalogPath); err != nil {
		t.Errorf("the migration mapping refers to the catalogue, which is not there: %s", err)
	}
}

// TestRenamedMetricsStillExistOnBothSides pins the renames the mapping lists.
//
// Each pair is one measurement under two names, and the mapping tells somebody
// to move from the first to the second. If the second stops being published
// the advice sends them to a metric that does not exist, and if the first
// stops being published the row is describing a migration that is already
// over.
func TestRenamedMetricsStillExistOnBothSides(t *testing.T) {
	// A rename is complete when the file that published the old name is
	// gone. Both sides can no longer exist, so the check turns around: the
	// old name must be published by nothing, the new one must still be
	// published, and both documents must still carry the row. An upgrader
	// searching for the name their dashboard uses finds it in the documents
	// or finds nothing at all.
	//
	// There is no pending half left. It held these nine while
	// queries-mr.yaml and queries-lr.yaml still shipped, and both files are
	// gone, so every rename this exporter makes is complete.
	// queries-postgres-uptime.yml is the only query file still shipping and
	// no collector publishes its one metric under any name, so a retirement
	// cannot rename it. If a shipped file ever again publishes a metric a
	// collector publishes under a different name, the pending half belongs
	// back here, checking that both sides exist rather than that one of them
	// does not.
	completed := map[string]string{
		"pg_replication_lag": "pg_replication_lag_seconds",
	}

	defs, err := readMetricInventory(".")
	if err != nil {
		t.Fatal(err)
	}
	builtIn := map[string]bool{}
	for _, d := range defs {
		builtIn[d.Name] = true
	}

	produced := map[string]bool{}
	for _, path := range shippedQueryFiles {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %s", path, err)
		}
		doc := map[string]queryFileNamespace{}
		if err := yaml.Unmarshal(content, &doc); err != nil {
			t.Fatalf("parsing %s: %s", path, err)
		}
		for ns, body := range doc {
			for _, entry := range body.Metrics {
				for column, spec := range entry {
					if spec.Usage == "LABEL" || spec.Usage == "DISCARD" {
						continue
					}
					produced[ns+"_"+column] = true
				}
			}
		}
	}

	mapping, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("reading the migration mapping: %s", err)
	}
	breaking, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}
	for from, to := range completed {
		if produced[from] {
			t.Errorf("%s is listed as a completed rename and a shipped query file still produces it, so it is not complete", from)
		}
		// Both engines, not one. The comment above says the old name must be
		// published by nothing, and checking only the query files left the
		// collectors unchecked, so a collector that went on publishing the old
		// name would have read here as a finished rename.
		//
		// This also forces the cleanup when a rename is undone. Putting the
		// _blks_ names back on the collector makes builtIn[from] true, and the
		// pair then has to leave this map rather than sit here as an identity.
		if builtIn[from] {
			t.Errorf("%s is listed as a completed rename and a collector still publishes it. Either the rename did not happen or it was undone, and in both cases this pair does not belong here", from)
		}
		if !builtIn[to] {
			t.Errorf("%s was renamed to %s, which no collector publishes, so the rename went nowhere", from, to)
		}
		for name, doc := range map[string]string{"the migration mapping": string(mapping), "the breaking changes": string(breaking)} {
			if !strings.Contains(doc, "`"+from+"`") && !strings.Contains(doc, from+" ") {
				t.Errorf("%s no longer mentions %s, which nothing publishes now, so somebody looking for it has no way back", name, from)
			}
		}
	}

	if len(completed) == 0 {
		t.Fatal("no renames were checked, so this test proves nothing")
	}
}

const breakingChangesPath = "../docs/breaking-changes.md"

// removalRow matches a row of the removal table: a metric that goes, and
// either the metric that replaces it or a note that nothing does yet.
var removalRow = regexp.MustCompile("(?m)^\\| `(pg_custom_[a-z0-9_]+)` \\| (?:`(pg_[a-z0-9_]+)`|([^|]+)) \\|")

// TestBreakingChangesListEveryCustomMetric is what stops a metric
// disappearing without anyone being told.
//
// Pep decided on 2026-11-21 that every pg_custom_ metric goes. Each one is
// something a dashboard or an alert can be using, so each one needs a row
// saying what replaces it. A metric still produced by a shipped query file and
// missing from that table is a removal nobody has written down.
func TestBreakingChangesListEveryCustomMetric(t *testing.T) {
	content, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}

	listed := map[string]bool{}
	for _, m := range removalRow.FindAllStringSubmatch(string(content), -1) {
		listed[m[1]] = true
	}
	// Thirty names when this was written. That is more than the removal
	// table's own rows, because this pattern also matches pg_custom_ rows in
	// the other tables of the document, which is how it behaved before this
	// guard existed. The count is a floor rather than an equality so that
	// adding a row is not a failure, and a count rather than a presence check
	// because the table losing most of itself would otherwise read the same
	// as the table being intact.
	if len(listed) < 20 {
		t.Fatalf("the breaking changes list %d pg_custom_ removals, which is too few to be the table, so this test proves nothing", len(listed))
	}

	var produced int
	for _, path := range shippedQueryFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %s", path, err)
		}
		doc := map[string]queryFileNamespace{}
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parsing %s: %s", path, err)
		}
		for ns, body := range doc {
			if !strings.HasPrefix(ns, "pg_custom_") {
				continue
			}
			for _, entry := range body.Metrics {
				for column, spec := range entry {
					if spec.Usage == "LABEL" || spec.Usage == "DISCARD" {
						continue
					}
					name := ns + "_" + column
					produced++
					if !listed[name] {
						t.Errorf("%s produces %s, which the breaking changes do not list. Every pg_custom_ metric that goes needs a row saying what replaces it",
							path, name)
					}
				}
			}
		}
	}
	// None is now the right answer. queries-lr.yaml was the last shipped file
	// producing a pg_custom_ metric and it went on 2026-12-31, which
	// completes the decision of 2026-11-21 that every pg_custom_ name
	// disappears.
	//
	// The check turns around rather than going away, which is what the
	// earlier version of this guard invited. The table above is the only
	// record an upgrader has of where those metrics went, so it still has to
	// be there, and that is what the row count now holds. A shipped file that
	// brought a pg_custom_ namespace back would be a reversal of a decision
	// rather than an oversight, so it fails here rather than passing quietly
	// because its row happens to exist.
	if produced != 0 {
		t.Errorf("a shipped query file produces %d pg_custom_ metrics, and none should: every pg_custom_ name was retired", produced)
	}
}

// TestBreakingChangeReplacementsExist checks the other half: a row that names
// a replacement has to name one that is published.
//
// A table of renames pointing at metrics that do not exist is worse than no
// table, because someone follows it and finds nothing. A row may say the
// replacement is not written yet, which is a different and honest answer.
func TestBreakingChangeReplacementsExist(t *testing.T) {
	content, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}

	defs, err := readMetricInventory(".")
	if err != nil {
		t.Fatal(err)
	}
	published := map[string]bool{}
	for _, d := range defs {
		published[d.Name] = true
	}

	var named, pending int
	for _, m := range removalRow.FindAllStringSubmatch(string(content), -1) {
		removed, replacement, note := m[1], m[2], strings.TrimSpace(m[3])
		if replacement == "" {
			pending++
			if note == "" {
				t.Errorf("%s has an empty replacement cell: name a metric or say that none is written yet", removed)
			}
			continue
		}
		named++
		if !published[replacement] {
			t.Errorf("%s is listed as replaced by %s, which no collector publishes", removed, replacement)
		}
	}
	if named == 0 {
		t.Error("no replacements were named at all")
	}
	t.Logf("%d removals with a replacement, %d still to write", named, pending)
}

// headingLine matches a markdown heading and captures its text.
var headingLine = regexp.MustCompile(`(?m)^(#{2,4}) (.+?)\s*$`)

// TestTheMigrationDocumentsHaveNoRepeatedSections is here because the same
// section was written twice, twice.
//
// Both documents are appended to as each producer is retired, and an append
// that lands twice is invisible to every other check in this file: they all
// ask whether a row is present, and a duplicate is present. The review that
// caught it read the whole file by eye, which does not scale to the next
// retirement.
//
// A heading repeated inside one document is the signal. Two documents can
// share a heading, and two files retired for the same reason can share a
// sentence, so the check is per document and on headings alone.
func TestTheMigrationDocumentsHaveNoRepeatedSections(t *testing.T) {
	paths := []string{migrationPath, breakingChangesPath}

	checked := 0
	for _, path := range paths {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %s", path, err)
		}

		seen := map[string]int{}
		for _, m := range headingLine.FindAllStringSubmatch(string(content), -1) {
			heading := m[1] + " " + m[2]
			seen[heading]++
			checked++
		}

		for heading, count := range seen {
			if count > 1 {
				t.Errorf("%s carries %q %d times. A section written twice passes every row check in this file, because a duplicate row is still a row. Delete the copy", path, heading, count)
			}
		}
	}

	// Without this the test passes on two documents that have become empty,
	// or on a regexp that stopped matching headings at all.
	if checked < 20 {
		t.Fatalf("only %d headings were read across %d documents, which is too few to have read them, so this test proves nothing", checked, len(paths))
	}
}

// renameTarget pulls the new name out of a row of a removal table.
var renameTarget = regexp.MustCompile("(?:renamed to|replaced by) `(pg_[a-z0-9_]+)`")

// TestEveryRenameTargetIsPublished checks the other end of a rename row.
//
// Every check here had looked at the name being retired. None looked at the
// name it points to, so a row could send an upgrader to a metric that does
// not exist and pass. That is not hypothetical. On 2027-01-01 the eight
// pg_statio_user_tables _blocks_ names went back to the _blks_ spelling the
// columns use, and for as long as it took to notice, eight rows in the
// removal table named targets nothing published. The suite stayed green,
// because TestTheRetiredLowResolutionMetricsAreWrittenDown matches a row by
// the name at its start and never reads the rest.
//
// A row that names a target nothing publishes is worse than no row. Somebody
// searching for the metric their dashboard uses finds an answer, follows it,
// and gets nothing.
func TestEveryRenameTargetIsPublished(t *testing.T) {
	defs, err := readMetricInventory(".")
	if err != nil {
		t.Fatal(err)
	}
	builtIn := map[string]bool{}
	for _, d := range defs {
		builtIn[d.Name] = true
	}

	content, err := os.ReadFile(breakingChangesPath)
	if err != nil {
		t.Fatalf("reading the breaking changes: %s", err)
	}

	// Table rows only. A heading can say "renamed to" without naming
	// anything, and one does.
	rows := 0
	for _, line := range strings.Split(string(content), "\n") {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		if !strings.Contains(line, "renamed to") && !strings.Contains(line, "replaced by") {
			continue
		}
		rows++

		match := renameTarget.FindStringSubmatch(line)
		if match == nil {
			t.Errorf("this row says a metric was renamed or replaced and does not name what to, "+
				"so it tells a reader their metric is gone and nothing else: %s", strings.TrimSpace(line))
			continue
		}
		if !builtIn[match[1]] {
			t.Errorf("a removal row points at %s, which no collector publishes. Either the target "+
				"name is wrong or the rename was undone and this row was left behind: %s",
				match[1], strings.TrimSpace(line))
		}
	}

	if rows == 0 {
		t.Fatal("no row in the breaking changes says a metric was renamed or replaced, " +
			"so this test read nothing. Either the table format changed or every such row " +
			"went away, and the first is far more likely")
	}
}
