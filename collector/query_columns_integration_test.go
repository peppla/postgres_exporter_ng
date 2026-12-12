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
// and pg_stat_wal_receiver_receive_start_tli reported a log position. Both
// position metrics were removed on 2026-12-12, but the two timeline columns
// are still adjacent integers and still bound by position, so the same
// mistake is still available to make.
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
		"upstream_host", "slot_name", "status",
		"receive_start_tli", "received_tli",
		"last_msg_send_time", "last_msg_receipt_time",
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
// ask for flushed_lsn without checking first. The column is no longer
// published as a metric, but the backlog expression subtracts the replay
// position from it, so the query still depends on it existing. The collector used to spend an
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
		WHERE table_schema = 'pg_catalog'
		  AND table_name = 'pg_stat_wal_receiver'
		  AND column_name = 'flushed_lsn'`).Scan(&name); {
	case err == sql.ErrNoRows:
		t.Fatal("pg_stat_wal_receiver has no flushed_lsn column on this server, and the collector asks for it unconditionally")
	case err != nil:
		t.Fatalf("reading information_schema: %s", err)
	case name != "flushed_lsn":
		t.Fatalf("information_schema returned %q", name)
	}
}

// backlogExpression pulls the backlog expression out of the query the
// collector ships, so these tests cannot drift into checking an expression
// nobody runs. It returns the text from CASE to END with the two positions
// replaced by the literals given.
func backlogExpression(t *testing.T, flushed, replay string) string {
	t.Helper()

	start := strings.Index(pgStatWalReceiverQuery, "CASE")
	end := strings.Index(pgStatWalReceiverQuery, "END as replay_backlog_bytes")
	if start < 0 || end < 0 || end < start {
		t.Fatalf("the shipped query no longer contains a CASE ... END as replay_backlog_bytes, so these tests are checking nothing")
	}
	expr := pgStatWalReceiverQuery[start:end] + "END"

	// The replay position appears twice, in the guard and in the clamp.
	expr = strings.ReplaceAll(expr, "pg_last_wal_replay_lsn()", replay)
	expr = strings.ReplaceAll(expr, "flushed_lsn", flushed)
	return expr
}

// TestWalReceiverBacklogClampsRatherThanGoingNegative covers the clamp against
// a real server.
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

	for _, tc := range []struct {
		name            string
		flushed, replay string
		want            float64
	}{
		{name: "replay behind flushed", flushed: "'0/2000'::pg_lsn", replay: "'0/1000'::pg_lsn", want: 4096},
		{name: "replay level with flushed", flushed: "'0/2000'::pg_lsn", replay: "'0/2000'::pg_lsn", want: 0},
		{name: "replay past flushed", flushed: "'0/1000'::pg_lsn", replay: "'0/2000'::pg_lsn", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got sql.NullFloat64
			expr := backlogExpression(t, tc.flushed, tc.replay)
			if err := db.QueryRow("SELECT " + expr).Scan(&got); err != nil {
				t.Fatalf("evaluating the expression: %s", err)
			}
			if !got.Valid {
				t.Fatalf("the server returned NULL, want %v", tc.want)
			}
			if got.Float64 != tc.want {
				t.Errorf("the server returned %v, want %v", got.Float64, tc.want)
			}
		})
	}
}

// TestWalReceiverBacklogIsNullWhenReplayPositionIsNull is the case a clamp on
// its own gets wrong, and it has to be asked of a server rather than a mock.
//
// GREATEST ignores NULL arguments instead of returning NULL, so
// GREATEST(0, flushed_lsn - NULL) is 0. A receiver row whose replay position
// is unknown would publish a backlog of zero, which reads as a standby that is
// fully caught up. That is the false reading this collector exists to avoid,
// and the guard in front of the clamp is what prevents it.
//
// A mock cannot catch this. Handing the Go scanner a NULL tests what Go does
// with a NULL the server never sends.
func TestWalReceiverBacklogIsNullWhenReplayPositionIsNull(t *testing.T) {
	db, err := sql.Open("postgres", os.Getenv("DATA_SOURCE_NAME"))
	if err != nil {
		t.Fatalf("opening a connection: %s", err)
	}
	defer db.Close()

	var got sql.NullFloat64
	expr := backlogExpression(t, "'0/2000'::pg_lsn", "NULL::pg_lsn")
	if err := db.QueryRow("SELECT " + expr).Scan(&got); err != nil {
		t.Fatalf("evaluating the expression: %s", err)
	}
	if got.Valid {
		t.Errorf("the backlog is %v with an unknown replay position, want NULL", got.Float64)
	}

	// The clamp alone returns 0 here. If this ever stops being true the guard
	// is no longer needed, and this test says so rather than leaving a CASE
	// nobody can explain.
	var clampAlone sql.NullFloat64
	if err := db.QueryRow("SELECT GREATEST(0, '0/2000'::pg_lsn - NULL::pg_lsn)::float8").Scan(&clampAlone); err != nil {
		t.Fatalf("evaluating the clamp alone: %s", err)
	}
	if !clampAlone.Valid || clampAlone.Float64 != 0 {
		t.Errorf("GREATEST(0, lsn - NULL) returned %v, and this test's reason for existing assumes 0", clampAlone)
	}
}
