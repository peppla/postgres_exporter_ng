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

// A database that exists and cannot be connected to.
//
// Stage 4 asks for an unavailable database to have an outcome of its own,
// distinct from one that failed and from one nothing was tried on. The case
// that showed it was deleted with the last-success metrics in PR #46, because
// the half it checked was the retained history that removal took away. The
// half that is still true had nothing behind it for a day, which is what
// rig/walkthrough-names.sh now catches.
//
// DATA_SOURCE_NAME must point at a server, and the role must be able to create
// a database and alter it.
//go:build integration

package collector

import (
	"context"
	"fmt"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/percona/postgres_exporter/internal/dbselect"
)

// TestADatabaseThatRefusesConnectionsLeavesTheSelectedSet is the acceptance
// case for an unavailable database.
//
// The database is read, so the exporter knows it is there. It is not selected,
// because nothing can connect to it. It is not failed and not deferred,
// because no attempt was made and none would have been right to make.
//
// The healthy read runs first and is asserted. Without it a test that never
// saw the database at all would report the same success as one that saw it and
// correctly left it out, which is the shape of check this repository keeps
// finding and removing.
func TestADatabaseThatRefusesConnectionsLeavesTheSelectedSet(t *testing.T) {
	dsn := liveDSN(t)
	inst := openLive(t, dsn)

	// A name this run invents, and nothing is dropped to make room for it.
	//
	// The integration suite runs against whatever DATA_SOURCE_NAME points at,
	// which can be a server somebody else is using. A fixed name cleared
	// before use means a test deleting a database it did not create, and
	// WITH (FORCE) means deleting it while someone is connected to it.
	// Creating a name nothing else would have takes that away: the fixture
	// either goes up on a free name or the case does not run.
	name := fmt.Sprintf("unavailable_review_%d", time.Now().UnixNano())
	db := inst.getDB()
	if _, err := db.Exec("CREATE DATABASE " + name); err != nil {
		t.Skipf("cannot create %s, so this server cannot stage the case: %s", name, err)
	}
	// Registered after the creation succeeded, so this only ever drops the
	// database this test made.
	t.Cleanup(func() {
		_, _ = db.Exec("ALTER DATABASE " + name + " WITH ALLOW_CONNECTIONS true")
		_, _ = db.Exec("DROP DATABASE " + name + " WITH (FORCE)")
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)

	// The control. A connectable database is selected, so the rest of this
	// test is about the change and not about the fixture.
	before, err := selectDatabases(ctx, inst, dbselect.List{}, dbselect.List{})
	if err != nil {
		t.Fatalf("reading the catalogue: %s", err)
	}
	if !selects(before, name) {
		t.Fatalf("%s was not selected while it was connectable, so this case proves nothing: %v", name, names(before))
	}
	discoveredBefore := before.discovered

	if _, err := db.Exec("ALTER DATABASE " + name + " WITH ALLOW_CONNECTIONS false"); err != nil {
		t.Skipf("cannot make %s unavailable: %s", name, err)
	}

	after, err := selectDatabases(ctx, inst, dbselect.List{}, dbselect.List{})
	if err != nil {
		t.Fatalf("reading the catalogue after the change: %s", err)
	}

	if selects(after, name) {
		t.Errorf("%s is still selected after it stopped allowing connections: %v", name, names(after))
	}
	if after.discovered != discoveredBefore-1 {
		t.Errorf("discovered is %d, want %d: the database that stopped allowing connections should leave the count of databases this scrape can cover",
			after.discovered, discoveredBefore-1)
	}

	// Not an exclusion and not a shortfall. The operator excluded nothing, the
	// include list was empty so nothing was left out by one, and the read
	// completed.
	for _, excluded := range after.excluded {
		if excluded == name {
			t.Errorf("%s was reported as excluded by configuration, which no list named", name)
		}
	}
	if after.notIncluded != 0 {
		t.Errorf("notIncluded is %d, want 0: no include list was given", after.notIncluded)
	}
	if !after.ok || !after.catalogRead {
		t.Errorf("the read is reported as incomplete (ok=%v catalogRead=%v): a database refusing connections is not a failed catalogue read",
			after.ok, after.catalogRead)
	}

	// And the server still has it. This is what separates a database that
	// cannot be connected to from one that was dropped, which the exporter
	// must not confuse: the first is still there and may come back.
	var present bool
	if err := db.QueryRowContext(ctx, "SELECT true FROM pg_database WHERE datname = $1", name).Scan(&present); err != nil {
		t.Fatalf("asking whether %s still exists: %s", name, err)
	}
	if !present {
		t.Errorf("%s is gone from pg_database, so the case staged something other than an unavailable database", name)
	}
}

// selects reports whether the selection would collect from this database.
func selects(sel dbSelection, datname string) bool {
	for _, target := range sel.targets {
		if target.datname == datname && !target.skipDatabaseLocal {
			return true
		}
	}
	return false
}

// names is what a failure message prints.
func names(sel dbSelection) []string {
	out := make([]string, 0, len(sel.targets))
	for _, target := range sel.targets {
		out = append(out, target.datname)
	}
	return out
}
