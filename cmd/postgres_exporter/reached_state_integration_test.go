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

// What a request keeps when it did reach the server.
//
// The other half of this is in unreached_state_test.go, which runs without a
// server and covers what a request keeps when it reached nothing. Neither
// half means much alone: a fix that takes back everything would pass one of
// them, and a fix that takes back nothing would pass the other.
//
// DATA_SOURCE_NAME must point at a server, as a URL, with a superuser.
package main

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/percona/postgres_exporter/internal/budget"
	"github.com/percona/postgres_exporter/internal/dbselect"
	"github.com/percona/postgres_exporter/internal/querycache"
	"github.com/percona/postgres_exporter/internal/slots"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

// liveDSN returns the server to work against, or skips.
func liveDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("DATA_SOURCE_NAME")
	if dsn == "" {
		t.Skip("DATA_SOURCE_NAME is not set")
	}
	return dsn
}

// metricsHandlerFor builds the collection endpoint over a given server.
func metricsHandlerFor(t *testing.T, dsn string, l slots.Limits) (http.Handler, Stores) {
	t.Helper()
	enableDefaultCollectors(t)
	limits := budget.Defaults()
	stores := NewStoresWithLimits(l, []string{dsn})
	h := Handler(log.NewNopLogger(), []string{dsn},
		semaphore.NewWeighted(limits.Connections), map[string]prometheus.Collector{},
		limits, NewCollectionGate(limits), querycache.New(), stores,
		dbselect.Absent(), dbselect.Absent())
	return h, stores
}

// TestAScrapeThatReachedTheServerKeepsItsProfile is the good path, which the
// fix must leave exactly as it was.
func TestAScrapeThatReachedTheServerKeepsItsProfile(t *testing.T) {
	h, stores := metricsHandlerFor(t, liveDSN(t), slots.Limits{})

	code, body := get(t, h, profileQuery("stat_user_tables"))
	if code != http.StatusOK {
		t.Fatalf("the scrape was answered %d: %s", code, body)
	}
	if !strings.Contains(body, `pg_scrape_collector_success{collector="stat_user_tables"`) {
		t.Fatal("the collector did not report at all, so this says nothing about a scrape that worked")
	}

	if held := stores.Slots.Held(slots.Profile); held != 1 {
		t.Errorf("%d profile slots held after a scrape that reached the server, want 1", held)
	}
	if kept := stores.Rotation.Len(); kept == 0 {
		t.Error("no schedule was kept after a scrape that reached the server")
	}
}

// TestAServerWeReachedKeepsItsStateWhenACollectorFails is the control.
//
// This is the case a fix drawn at "the request succeeded" would get wrong. A
// collector that fails on a server we reached is an ordinary failure, the
// scrape still walked that server's databases, and the next scrape has to
// carry on round the cycle rather than start it again. So the slot and the
// schedule stay.
//
// The failure is made rather than waited for: a role that may connect to the
// server and may not execute one of the functions a database-local collector
// reads, and a request for that collector. The connection works, the query
// does not, and the two together are what this is about.
//
// A database-local collector rather than a cluster-wide one, because a
// request that selected nothing database-local asks about no database and so
// holds no profile slot at all. There would be nothing to keep.
func TestAServerWeReachedKeepsItsStateWhenACollectorFails(t *testing.T) {
	dsn := liveDSN(t)
	narrow := roleThatCannotReadTableStats(t, dsn)

	h, stores := metricsHandlerFor(t, narrow, slots.Limits{})

	code, body := get(t, h, profileQuery("stat_user_tables"))
	if code != http.StatusOK {
		t.Fatalf("the scrape was answered %d: %s", code, body)
	}
	if !strings.Contains(body, `pg_scrape_collector_success{collector="stat_user_tables",datname="postgres"} 0`) {
		t.Fatalf("the collector did not fail, so this is not the case it means to cover: %s", body)
	}
	if !strings.Contains(body, `pg_collector_database_up{datname="postgres"`) {
		t.Fatal("the control database was not reported up, so the connection is not what this proves worked")
	}

	if held := stores.Slots.Held(slots.Profile); held != 1 {
		t.Errorf("%d profile slots held after a collector failed on a server we reached, want 1", held)
	}
	if kept := stores.Rotation.Len(); kept == 0 {
		t.Error("the schedule went when a collector failed on a server we reached")
	}
}

// TestAProbeOfAServerThatAnsweredKeepsItsSlot is the probe endpoint's good
// path.
func TestAProbeOfAServerThatAnsweredKeepsItsSlot(t *testing.T) {
	dsn := liveDSN(t)
	h, stores := probeHandler(t, slots.Limits{})

	if code := probe(t, h, dsn); code != http.StatusOK {
		t.Fatalf("the probe was answered %d, want 200", code)
	}

	if held := stores.Slots.Held(slots.Context); held != 1 {
		t.Errorf("%d connection slots held after a probe that reached the server, want 1", held)
	}
	if kept := stores.Rotation.Len(); kept == 0 {
		t.Error("no schedule was kept after a probe that reached the server")
	}
}

// roleThatCannotReadTableStats makes a role that may connect to the server
// and may not execute one of the statistics functions the table collector
// reads, and returns a DSN for it.
//
// The revoke is on the function rather than on the role, because the default
// grant is to PUBLIC and a role cannot be denied what everyone has. It is put
// back when the test ends.
//
// A table is created as well. The permission is checked when the function is
// called, and on a server with no user tables the collector's query has no
// row to call it for, so it would succeed and the case would not be the one
// this means to make.
func roleThatCannotReadTableStats(t *testing.T, dsn string) string {
	t.Helper()

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("opening %s: %s", loggableDSN(dsn), err)
	}
	t.Cleanup(func() { db.Close() })

	exec := func(statement string) {
		t.Helper()
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("running %q: %s", statement, err)
		}
	}
	// Names this run invents, and nothing is dropped to make room for them.
	// The suite runs against whatever DATA_SOURCE_NAME points at, which can
	// be a server somebody else is using, so a fixed name cleared before use
	// is a test deleting a role or a table it did not create.
	stamp := time.Now().UnixNano()
	role := fmt.Sprintf("exporter_narrow_%d", stamp)
	table := fmt.Sprintf("exporter_reached_control_%d", stamp)

	exec(`CREATE TABLE ` + table + ` (id int)`)
	exec(`CREATE ROLE ` + role + ` LOGIN PASSWORD 'narrow'`)
	exec(`REVOKE EXECUTE ON FUNCTION pg_catalog.pg_stat_get_numscans(oid) FROM PUBLIC`)
	t.Cleanup(func() {
		for _, statement := range []string{
			`GRANT EXECUTE ON FUNCTION pg_catalog.pg_stat_get_numscans(oid) TO PUBLIC`,
			`DROP ROLE IF EXISTS ` + role,
			`DROP TABLE IF EXISTS ` + table,
		} {
			if _, err := db.Exec(statement); err != nil {
				t.Errorf("putting the server back with %q: %s", statement, err)
			}
		}
	})

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("DATA_SOURCE_NAME is not a URL, which this case needs: %s", err)
	}
	u.User = url.UserPassword(role, "narrow")
	return u.String()
}
