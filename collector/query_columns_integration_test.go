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

// These tests ask a running PostgreSQL server what a collector's query
// actually returns, which is the one thing a mocked connection cannot say.
// DATA_SOURCE_NAME must point at a server.
//go:build integration

package collector

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	_ "github.com/lib/pq"
)

// columnsOf asks the server for the output column names of a query, in order.
//
// The query runs, so the server's own parser decides the answer. The rows do
// not matter and an empty view is fine.
func columnsOf(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("running the query: %s\n%s", err, query)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("reading the column list: %s", err)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterating: %s", err)
	}
	return cols
}

// TestWalReceiverQueryMatchesScanOrder pins the order rows.Scan depends on
// against the order the server returns.
//
// rows.Scan binds by position and both columns here are integers, so a swapped
// pair produces no error at all. Each metric simply carries the other's value.
// That is what happened: flushed_lsn was selected one column earlier than it
// was scanned, so on every server that has the column, and every supported
// version does, pg_stat_wal_receiver_flushed_lsn reported a timeline number
// and pg_stat_wal_receiver_receive_start_tli reported a log position.
//
// The unit tests could not see it. They build their fixture columns in the
// order Update scans them, and sqlmock returns what it was given without
// parsing any SQL, so the fixture agreed with the code and both disagreed with
// the server. Only the server settles it.
func TestWalReceiverQueryMatchesScanOrder(t *testing.T) {
	db, err := sql.Open("postgres", os.Getenv("DATA_SOURCE_NAME"))
	if err != nil {
		t.Fatalf("opening a connection: %s", err)
	}
	defer db.Close()

	// The order Update binds, read off its rows.Scan call.
	wantScan := []string{
		"upstream_host", "slot_name", "status", "receive_start_lsn",
		"receive_start_tli", "flushed_lsn", "received_tli",
		"last_msg_send_time", "last_msg_receipt_time", "latest_end_lsn",
		"latest_end_time", "upstream_node", "replay_backlog_bytes",
	}

	got := columnsOf(t, db, pgStatWalReceiverQuery)
	if len(got) != len(wantScan) {
		t.Fatalf("the server returns %d columns, Scan binds %d\n got %v\nscan %v",
			len(got), len(wantScan), got, wantScan)
	}
	for i := range got {
		if got[i] != wantScan[i] {
			t.Errorf("column %d: the server returns %q, Scan binds it into %q",
				i+1, got[i], wantScan[i])
		}
	}
}

// TestWalReceiverViewHasFlushedLSN holds the premise that lets the query above
// ask for flushed_lsn without checking first. The collector used to spend an
// information_schema round trip per scrape establishing this, on versions that
// all answer yes. The cost belongs in a test that runs once per version, not
// in every scrape of every standby.
//
// This test fails on a version that drops the column, which is the case the
// probe existed for. The failure is loud and happens in the matrix, rather
// than the collector quietly publishing one metric fewer.
func TestWalReceiverViewHasFlushedLSN(t *testing.T) {
	db, err := sql.Open("postgres", os.Getenv("DATA_SOURCE_NAME"))
	if err != nil {
		t.Fatalf("opening a connection: %s", err)
	}
	defer db.Close()

	var name string
	switch err := db.QueryRow(`
		SELECT column_name
		FROM information_schema.columns
		WHERE table_name = 'pg_stat_wal_receiver'
		  AND column_name = 'flushed_lsn'`).Scan(&name); {
	case err == sql.ErrNoRows:
		t.Fatal("pg_stat_wal_receiver has no flushed_lsn column on this server, and the collector asks for it unconditionally")
	case err != nil:
		t.Fatalf("reading information_schema: %s", err)
	case name != "flushed_lsn":
		t.Fatalf("information_schema returned %q", name)
	}
}

// TestWalReceiverBacklogClampsRatherThanGoingNegative covers the clamp in the
// backlog expression against a real server.
//
// The two positions come from one row of one view and one function call, and
// the receiver updates its fields in shared memory without holding a lock
// against readers. A reader can therefore see the replay position past the
// flushed position by a few hundred bytes. Measured in
// notes/evidence/wal-receiver-rate-separation: written minus flushed reached
// -776 bytes on a healthy standby.
//
// A negative backlog is not a smaller backlog. Clamping is safe here only
// because the expression lives in the receiver's own row, so it is never
// evaluated against the stale positions a promoted server reports. That is
// measured in notes/evidence/backlog-expression-edge-cases.
func TestWalReceiverBacklogClampsRatherThanGoingNegative(t *testing.T) {
	db, err := sql.Open("postgres", os.Getenv("DATA_SOURCE_NAME"))
	if err != nil {
		t.Fatalf("opening a connection: %s", err)
	}
	defer db.Close()

	// The clamp has to be the one the collector ships. A test that spells its
	// own out passes while the query says something else.
	const clamp = "GREATEST(0, flushed_lsn - pg_last_wal_replay_lsn())"
	if !strings.Contains(pgStatWalReceiverQuery, clamp) {
		t.Fatalf("the query no longer contains %q, so this test is checking an expression nobody runs", clamp)
	}

	for _, tc := range []struct {
		name            string
		flushed, replay string
		want            float64
	}{
		{name: "replay behind flushed", flushed: "0/2000", replay: "0/1000", want: 4096},
		{name: "replay level with flushed", flushed: "0/2000", replay: "0/2000", want: 0},
		{name: "replay past flushed", flushed: "0/1000", replay: "0/2000", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := strings.Replace(clamp, "flushed_lsn", "'"+tc.flushed+"'::pg_lsn", 1)
			query = strings.Replace(query, "pg_last_wal_replay_lsn()", "'"+tc.replay+"'::pg_lsn", 1)

			var got float64
			if err := db.QueryRow("SELECT (" + query + ")::float8").Scan(&got); err != nil {
				t.Fatalf("evaluating the clamp: %s", err)
			}
			if got != tc.want {
				t.Errorf("the server returned %v, want %v", got, tc.want)
			}
		})
	}
}
