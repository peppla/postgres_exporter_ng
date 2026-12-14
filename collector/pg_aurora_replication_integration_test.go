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

//go:build integration

package collector

import (
	"database/sql"
	"os"
	"strings"
	"testing"
)

// The Aurora collector's SQL, run on a real server.
//
// There is no Aurora in CI and there is not going to be one. What CI does have
// is PostgreSQL, and the measurement the collector reads is an ordinary
// function call, aurora_replica_status(). Defining one with that name makes a
// stock server run the real query text, which catches a syntax error or an
// expression that does not do what it reads like. Without it the query fails
// with "function aurora_replica_status() does not exist", so the stand-in is
// load bearing rather than decorative.
//
// Three limits, stated because an earlier version of this comment overstated
// all three.
//
// Two of the three functions are defined here, aurora_replica_status() for
// the rows and aurora_db_instance_identifier() for which row is this
// instance's. Detection reads to_regproc('aurora_version'), which this helper
// does not create and no integration test exercises. Detection is covered by
// sqlmock only, and no test runs Update against a server.
//
// The column names are chosen here to match the SQL, so this catches a rename
// on one side only. It cannot catch the shipped SQL naming a column Aurora
// does not have, which is the failure that would actually matter.
//
// None of it establishes that Aurora behaves as assumed. It pins the SQL, not
// the cloud. Aurora's columns and semantics come from AWS documentation and
// from the query file this replaces, which shipped against real Aurora for
// years.
func withAuroraStandIn(t *testing.T, connectedTo, lagRows string, fn func(db *sql.DB)) {
	t.Helper()

	db, err := sql.Open("postgres", os.Getenv("DATA_SOURCE_NAME"))
	if err != nil {
		t.Fatalf("opening a connection: %s", err)
	}
	defer db.Close()

	// In public, not a schema of its own reached through search_path.
	// database/sql hands out pooled connections, so a SET on one connection
	// says nothing about the one the next query runs on. An earlier version of
	// this helper did that and was relying on luck.
	//
	// Refuse to run rather than drop a function this test did not create. The
	// fixture is usually a throwaway container, and sometimes it is a server
	// somebody is using. This used to drop it unconditionally.
	for _, name := range []string{"public.aurora_replica_status", "public.aurora_db_instance_identifier"} {
		var planted bool
		if err := db.QueryRow(`SELECT to_regproc($1) IS NOT NULL`, name).Scan(&planted); err != nil {
			t.Fatalf("looking for an existing stand-in: %s", err)
		}
		if planted {
			t.Fatalf("%s() already exists on this server. This test creates and drops that function, and it will not remove one it did not create. Drop it by hand if it is left over from an interrupted run", name)
		}
	}
	create := `CREATE FUNCTION public.aurora_replica_status()
		   RETURNS TABLE(server_id text, replica_lag_in_msec double precision)
		   LANGUAGE sql AS $$ ` + lagRows + ` $$`
	if _, err := db.Exec(create); err != nil {
		t.Fatalf("setting up the stand-in: %s\n%s", err, create)
	}
	identity := `CREATE FUNCTION public.aurora_db_instance_identifier()
		     RETURNS text LANGUAGE sql AS $$ SELECT ` + connectedTo + `::text $$`
	if _, err := db.Exec(identity); err != nil {
		t.Fatalf("setting up the identity stand-in: %s\n%s", err, identity)
	}
	// Registered after the close above, so it runs before it. This drops only
	// the function the lines above created.
	defer func() {
		for _, drop := range []string{
			`DROP FUNCTION IF EXISTS public.aurora_replica_status()`,
			`DROP FUNCTION IF EXISTS public.aurora_db_instance_identifier()`,
		} {
			if _, err := db.Exec(drop); err != nil {
				t.Errorf("removing the stand-in: %s", err)
			}
		}
	}()

	fn(db)
}

// TestAuroraReplicationQueryRunsOnAServer pins the query text itself.
func TestAuroraReplicationQueryRunsOnAServer(t *testing.T) {
	withAuroraStandIn(t, `'reader-1'`, `SELECT 'reader-1'::text, 1500.0::double precision`, func(db *sql.DB) {
		var lag sql.NullFloat64
		var isReplica int64
		if err := db.QueryRow(pgAuroraReplicationQuery).Scan(&lag, &isReplica); err != nil {
			t.Fatalf("the shipped query does not run: %s", err)
		}
		// The fixture is not in recovery, so the writer branch answers and the
		// stand-in's rows are not consulted.
		if !lag.Valid || lag.Float64 != 0 {
			t.Errorf("a server not in recovery reports lag %v, want a real 0", lag)
		}
		if isReplica != 0 {
			t.Errorf("is_replica is %d on a writer, want 0", isReplica)
		}
	})
}

// recoveryArm pulls the lag expression out of the query the collector ships.
//
// Written out by hand instead, this test would pass against a copy while the
// shipped query said something else. That has happened on this project before.
func recoveryArm(t *testing.T) string {
	t.Helper()

	const open, close = "ELSE ", "\n\tEND AS lag"
	i := strings.Index(pgAuroraReplicationQuery, open)
	j := strings.Index(pgAuroraReplicationQuery, close)
	if i < 0 || j < 0 || j <= i {
		t.Fatalf("the lag expression is no longer where this test looks for it:\n%s", pgAuroraReplicationQuery)
	}
	arm := strings.TrimSpace(pgAuroraReplicationQuery[i+len(open) : j])
	if !strings.Contains(arm, "aurora_replica_status") {
		t.Fatalf("the extracted expression does not read the cluster status: %q", arm)
	}
	if !strings.Contains(arm, "aurora_db_instance_identifier") {
		t.Fatalf("the extracted expression does not pick out this instance's row, so it is reporting something about the cluster: %q", arm)
	}
	return arm
}

// TestAuroraReplicationLagConvertsMillisecondsToSeconds exercises the branch
// the fixture cannot reach, by running the recovery arm on its own.
//
// pg_is_in_recovery() is false on any server CI can start, so the CASE always
// takes the writer branch. The arm that matters is the subquery, and it can be
// evaluated directly.
func TestAuroraReplicationLagConvertsMillisecondsToSeconds(t *testing.T) {
	const cluster = `SELECT * FROM (VALUES ('r1', 250.0), ('r2', 4000.0), ('r3', 75.0)) v(server_id, replica_lag_in_msec)`

	for _, tc := range []struct {
		name string
		me   string
		rows string
		want sql.NullFloat64
	}{
		{"one reader", `'r1'`, `SELECT 'r1'::text, 1500.0::double precision`,
			sql.NullFloat64{Float64: 1.5, Valid: true}},
		// The three cases that matter. Each reader reports its own lag, and
		// the worst in the cluster, 4 seconds, reaches only the reader it
		// belongs to. Taking MAX here would publish 4 on all three.
		{"a quiet reader beside a bad one", `'r1'`, cluster,
			sql.NullFloat64{Float64: 0.25, Valid: true}},
		{"the worst reader reports its own", `'r2'`, cluster,
			sql.NullFloat64{Float64: 4, Valid: true}},
		{"the quietest reader", `'r3'`, cluster,
			sql.NullFloat64{Float64: 0.075, Valid: true}},
		{"this instance is not in the status table", `'r9'`, cluster,
			sql.NullFloat64{Valid: false}},
		{"no readers at all", `'r1'`, `SELECT NULL::text, NULL::double precision WHERE false`,
			sql.NullFloat64{Valid: false}},
		{"a reader whose lag is unknown", `'r1'`, `SELECT 'r1'::text, NULL::double precision`,
			sql.NullFloat64{Valid: false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withAuroraStandIn(t, tc.me, tc.rows, func(db *sql.DB) {
				var got sql.NullFloat64
				err := db.QueryRow("SELECT " + recoveryArm(t)).Scan(&got)
				if err != nil {
					t.Fatalf("evaluating the recovery arm: %s", err)
				}
				if got.Valid != tc.want.Valid || got.Float64 != tc.want.Float64 {
					t.Errorf("got %v, want %v", got, tc.want)
				}
			})
		})
	}
}
