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

package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/percona/postgres_exporter/config"
	"github.com/percona/postgres_exporter/internal/budget"
	"github.com/percona/postgres_exporter/internal/rotation"
	"github.com/percona/postgres_exporter/internal/slots"
	"github.com/percona/postgres_exporter/internal/targetid"
	"golang.org/x/sync/semaphore"
)

// nothingListensHere is an address a connection attempt is refused on at once.
//
// The probe endpoint builds its schedules before it connects and keeps them
// whatever the connection came to, so these cases need a target the handler
// accepts and no server behind it.
const nothingListensHere = "127.0.0.1:1"

// storesAtAFixedTime builds the stores the exporter runs with, over a clock
// the test moves, so the sweep happens when the test says rather than when the
// machine gets round to it.
func storesAtAFixedTime(t *testing.T, idle time.Duration) (Stores, func(time.Duration)) {
	t.Helper()
	stores := NewStoresWithLimits(slots.Limits{Contexts: 4, Profiles: 4, Idle: idle})
	now := time.Now()
	stores.Slots.WithClock(func() time.Time { return now })
	return stores, func(d time.Duration) { now = now.Add(d) }
}

// connectionStringFor is what the probe endpoint makes of a target.
//
// The cases that put a probe and the configuration on one identity need the
// two connection strings to be the same string, and the endpoint's own
// conversion is the only thing that says what that is.
func connectionStringFor(t *testing.T, target string) string {
	t.Helper()
	dsn, err := config.AuthModule{}.ConfigureTarget(target)
	if err != nil {
		t.Fatalf("the probe endpoint would not accept %s: %v", target, err)
	}
	return dsn.GetConnectionString()
}

// seedSchedules puts in what the query engine keeps for a set of configured
// seeds: which seed goes first, and the database list behind each of them.
//
// The key shapes are the ones scheduleTarget and rotateTargets build, sorted
// and comma-joined as scheduleTarget sorts and joins them. Every seed identity
// is named in every key, which is why one probe identity matching one seed
// used to reach all of them. Matching does not depend on the order, so the
// sort is here to keep the shape honest rather than to make the case pass.
func seedSchedules(t *testing.T, stores Stores, seeds []string) {
	t.Helper()
	ids := make([]string, 0, len(seeds))
	for _, dsn := range seeds {
		id, _ := targetid.ID(dsn)
		ids = append(ids, id)
	}
	sorted := make([]string, len(ids))
	copy(sorted, ids)
	sort.Strings(sorted)
	all := strings.Join(sorted, ",")
	stores.Rotation.Next(rotation.Key{Engine: "query", Target: all, Profile: "exporter seeds"}, ids)
	for _, id := range ids {
		stores.Rotation.Next(rotation.Key{Engine: "query", Target: all + " " + id, Profile: "exporter"},
			[]string{"one", "two", "three"})
	}
}

// probe asks the real endpoint about a target once.
//
// The real handler rather than a hand-made slot and a hand-made key, because
// what is under test is which schedules a probe leaves behind, and only the
// handler says which ones it makes.
func probe(t *testing.T, stores Stores, target string) {
	t.Helper()
	limits := budget.Defaults()
	h := handleProbe(log.NewNopLogger(), nil,
		semaphore.NewWeighted(limits.Connections), limits, NewCollectionGate(limits), stores)

	q := url.Values{}
	q.Set("target", target)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/probe?"+q.Encode(), nil))
	if w.Code != http.StatusOK {
		t.Fatalf("the probe of %s answered %d: %s", target, w.Code, w.Body.String())
	}
}

// reachedEarlier says that something connected to this target before.
//
// A slot no request ever reached a server under goes back as soon as the last
// request holding it leaves, so a probe of an address with no server on it
// takes its own schedules with it there and then. These cases are about the
// other way those schedules go, which is the target being left alone for
// longer than the window. That needs a target something reached, and a unit
// test has no server to reach, so the earlier request's admission is taken
// from the store and released as one that got through.
func reachedEarlier(t *testing.T, stores Stores, target string) {
	t.Helper()
	id, _ := targetid.ID(connectionStringFor(t, target))
	release, _, ok := stores.Slots.Admit(slots.Key{Kind: slots.Context, Name: id})
	if !ok {
		t.Fatalf("the earlier request's admission for %s was refused", target)
	}
	release(slots.Reached)
}

// goQuiet moves the clock past the window and sweeps, which is what retires a
// slot nobody has asked about.
func goQuiet(t *testing.T, stores Stores, move func(time.Duration), idle time.Duration) {
	t.Helper()
	move(idle * 2)
	stores.Slots.Sweep()
}

// schedulesOf is every schedule the process is holding, whoever made it.
func schedulesOf(stores Stores) map[rotation.Key]struct{} {
	out := map[rotation.Key]struct{}{}
	for _, k := range stores.Rotation.Keys() {
		out[k] = struct{}{}
	}
	for _, k := range stores.ProbeRotation.Keys() {
		out[k] = struct{}{}
	}
	return out
}

// added is what appeared between two readings.
func added(before, after map[rotation.Key]struct{}) []rotation.Key {
	out := make([]rotation.Key, 0, len(after))
	for k := range after {
		if _, had := before[k]; !had {
			out = append(out, k)
		}
	}
	return out
}

// TestAProbeOfAConfiguredConnectionLeavesItsSchedules is one half of the
// lifetime rule.
//
// A probe may name a connection the exporter is already configured with. Then
// one identity carries two claims: the probe's, which expires when nobody asks
// about it, and the configuration's, which does not. What the probe holds is
// the slot and the schedules it made itself.
func TestAProbeOfAConfiguredConnectionLeavesItsSchedules(t *testing.T) {
	const idle = time.Hour
	seeds := []string{
		connectionStringFor(t, nothingListensHere),
		"host=10.0.0.2 port=5432 user=postgres dbname=postgres",
	}
	stores, move := storesAtAFixedTime(t, idle)
	seedSchedules(t, stores, seeds)

	configured := schedulesOf(stores)
	if len(configured) != 3 {
		t.Fatalf("the seeds start with %d schedules, want 3: %v", len(configured), configured)
	}

	reachedEarlier(t, stores, nothingListensHere)
	probe(t, stores, nothingListensHere)
	goQuiet(t, stores, move, idle)

	left := schedulesOf(stores)
	for k := range configured {
		if _, still := left[k]; !still {
			t.Errorf("a probe of a configured connection took the configuration's schedule %v", k)
		}
	}
}

// TestAProbeLosesItsOwnSchedulesWhenItStopsBeingProbed is the other half.
//
// The probe's own schedules are what the connection admission bounds. They
// have to go when the slot does, and that is true whether or not the target
// happens to be one this process is configured with: nothing in the
// configuration asks for them.
func TestAProbeLosesItsOwnSchedulesWhenItStopsBeingProbed(t *testing.T) {
	const idle = time.Hour
	seeds := []string{connectionStringFor(t, nothingListensHere)}
	stores, move := storesAtAFixedTime(t, idle)
	seedSchedules(t, stores, seeds)

	reachedEarlier(t, stores, nothingListensHere)
	before := schedulesOf(stores)
	probe(t, stores, nothingListensHere)
	own := added(before, schedulesOf(stores))
	if len(own) == 0 {
		t.Fatal("the probe left no schedule of its own, so this case checks nothing")
	}

	goQuiet(t, stores, move, idle)

	left := schedulesOf(stores)
	for _, k := range own {
		if _, still := left[k]; still {
			t.Errorf("the probe's own schedule %v survived the probe going quiet", k)
		}
	}
}

// TestAProbeOfAnythingElseStillLosesItsSchedules is the case the admission was
// built for.
//
// A probe target the operator never configured is the thing no catalogue read
// can bound, and its schedules go when it stops being probed.
func TestAProbeOfAnythingElseStillLosesItsSchedules(t *testing.T) {
	const idle = time.Hour
	stranger := "127.0.0.1:2"

	stores, move := storesAtAFixedTime(t, idle)
	seedSchedules(t, stores, []string{"host=10.0.0.1 port=5432 user=postgres dbname=postgres"})

	reachedEarlier(t, stores, stranger)
	before := schedulesOf(stores)
	probe(t, stores, stranger)
	own := added(before, schedulesOf(stores))
	if len(own) == 0 {
		t.Fatal("the probe left no schedule of its own, so this case checks nothing")
	}

	goQuiet(t, stores, move, idle)

	left := schedulesOf(stores)
	for _, k := range own {
		if _, still := left[k]; still {
			t.Errorf("%v survived a probe target that stopped being probed", k)
		}
	}
}

// TestAProbeOfAConfiguredConnectionStillGivesTheSlotBack says what the
// lifetime rule does not do.
//
// It keeps the configuration's schedules, not the slot. A slot that stayed
// held would be capacity lost for the life of the process, and probing every
// configured connection once would be enough to lose all of it.
func TestAProbeOfAConfiguredConnectionStillGivesTheSlotBack(t *testing.T) {
	const idle = time.Hour
	seeds := []string{connectionStringFor(t, nothingListensHere)}
	stores, move := storesAtAFixedTime(t, idle)
	seedSchedules(t, stores, seeds)

	reachedEarlier(t, stores, nothingListensHere)
	probe(t, stores, nothingListensHere)
	if held := stores.Slots.Held(slots.Context); held != 1 {
		t.Fatalf("%d probe connection slots before the window, so there is none here to give back", held)
	}

	goQuiet(t, stores, move, idle)

	if held := stores.Slots.Held(slots.Context); held != 0 {
		t.Errorf("%d probe connection slots still held after the probe went quiet", held)
	}
}
