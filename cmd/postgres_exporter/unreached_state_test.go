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
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/percona/postgres_exporter/config"
	"github.com/percona/postgres_exporter/internal/budget"
	"github.com/percona/postgres_exporter/internal/slots"
	"github.com/percona/postgres_exporter/internal/targetid"
	"golang.org/x/sync/semaphore"
)

// probeHandler builds the real probe endpoint over a store with the given
// limits.
func probeHandler(t *testing.T, l slots.Limits) (http.HandlerFunc, Stores) {
	t.Helper()
	enableDefaultCollectors(t)
	limits := budget.Defaults()
	stores := NewStoresWithLimits(l)
	h := handleProbe(log.NewNopLogger(), nil,
		semaphore.NewWeighted(limits.Connections), limits,
		semaphore.NewWeighted(limits.ConcurrentRequests), stores)
	return h, stores
}

// probeStatus sends one probe request and returns its status.
//
// Named apart from the probe helper the configured-schedule cases use, which
// builds its own handler and asserts the answer. These cases want the status
// back, because one of them is about the answer being 200 with the target
// down.
//
// The addresses are on the loopback interface at a port nothing listens on,
// so the connection is refused at once rather than waiting out a timeout.
// Refused and unroutable are the same thing here: no server was reached.
func probeStatus(t *testing.T, h http.HandlerFunc, target string) int {
	t.Helper()
	q := url.Values{}
	q.Set("target", target)
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/probe?"+q.Encode(), nil))
	return rec.Code
}

// unreachableTarget names an address nothing answers on.
func unreachableTarget(n int) string {
	return fmt.Sprintf("postgresql://u:p@127.0.0.1:%d/app?sslmode=disable", n)
}

// contextKeyOf names the slot the endpoint will take for a target.
//
// Built the way the handler builds it, from the configured connection string
// rather than from the target as written, because two spellings of one
// connection are one slot.
func contextKeyOf(t *testing.T, target string) slots.Key {
	t.Helper()
	var authModule config.AuthModule
	dsn, err := authModule.ConfigureTarget(target)
	if err != nil {
		t.Fatalf("configuring %q: %s", target, err)
	}
	id, _ := targetid.ID(dsn.GetConnectionString())
	return slots.Key{Kind: slots.Context, Name: id}
}

// TestProbesThatReachedNoServerKeepNothing is the defect this change fixes.
//
// The probe's target comes from the request, so anyone who can reach the
// endpoint decides how many distinct targets the process is asked about. Each
// one used to take a connection slot and mint a schedule before any SQL ran,
// and neither was given back when the connection failed. On a build with no
// limits configured, which is how this ships, nothing is ever swept either,
// so what twenty probes at addresses with no server on them left behind
// stayed for the life of the process.
//
// The response is still 200. A probe that ran and found the target down is a
// probe that worked, and that is what a probe endpoint reports. What changes
// is that nothing is remembered about a server nobody reached.
func TestProbesThatReachedNoServerKeepNothing(t *testing.T) {
	// No limits, which is the shipped default and the case where nothing
	// would ever have swept these.
	h, stores := probeHandler(t, slots.Limits{})

	const targets = 5
	for i := 1; i <= targets; i++ {
		if code := probeStatus(t, h, unreachableTarget(i)); code != http.StatusOK {
			t.Fatalf("the probe of target %d was answered %d, want 200", i, code)
		}
	}

	if held := stores.Slots.Held(slots.Context); held != 0 {
		t.Errorf("%d connection slots held after %d probes that reached no server", held, targets)
	}
	if kept := stores.ProbeRotation.Len(); kept != 0 {
		t.Errorf("%d schedules kept after %d probes that reached no server: %v",
			kept, targets, stores.ProbeRotation.Keys())
	}
}

// TestAProbeThatReachedNoServerStillAnswers keeps the fix out of the response.
//
// Taking back what a request reserved happens on the way out and must not
// change what the request said. A probe of a server that is down reports the
// target down, which is the answer a scraper needs.
func TestAProbeThatReachedNoServerStillAnswers(t *testing.T) {
	h, _ := probeHandler(t, slots.Limits{Contexts: 1, Idle: time.Hour})

	for i := 1; i <= 3; i++ {
		if code := probeStatus(t, h, unreachableTarget(i)); code != http.StatusOK {
			t.Errorf("the probe of target %d was answered %d, want 200", i, code)
		}
	}
}

// TestATargetThatAnsweredBeforeKeepsItsPlace is the limit of this change.
//
// A name some earlier request reached the server under is about a server
// somebody has spoken to, whatever this request found. One that answered an
// hour ago and cannot be reached now keeps its place in the rotation, and
// what releases it is the idle window, not a single request that could not
// get through.
func TestATargetThatAnsweredBeforeKeepsItsPlace(t *testing.T) {
	h, stores := probeHandler(t, slots.Limits{Contexts: 2, Idle: time.Hour})

	target := unreachableTarget(1)
	key := contextKeyOf(t, target)

	// An earlier request that reached this target, which is the admission it
	// would have left behind.
	established, _, ok := stores.Slots.Admit(key)
	if !ok {
		t.Fatal("the earlier request's admission was refused")
	}
	established(slots.Reached)

	if code := probeStatus(t, h, target); code != http.StatusOK {
		t.Fatalf("the probe was answered %d, want 200", code)
	}

	if !stores.Slots.Holds(key) {
		t.Error("a slot an earlier request reached the server under was taken back by one that did not")
	}
}

// TestAMetricsRequestThatReachedNoServerKeepsNoProfile is the same rule on
// the collection endpoint.
//
// A collection profile is whatever set of collectors a request asks for, so
// it is the other thing nothing but a limit bounds. A request that named a
// profile and reached no server leaves none of it behind.
//
// The configured connection's own schedule is a different matter and is left
// alone. There are as many of those as the operator configured seeds, so they
// are bounded by the configuration rather than by what a request can mint,
// and a server that flaps should not lose its place in the rotation.
func TestAMetricsRequestThatReachedNoServerKeepsNoProfile(t *testing.T) {
	h, stores := handlerWithSlots(t, slots.Limits{})

	for _, collectors := range [][]string{
		{"stat_user_tables"},
		{"stat_user_indexes"},
		{"stat_user_tables", "stat_user_indexes"},
	} {
		if code, body := get(t, h, profileQuery(collectors...)); code != http.StatusOK {
			t.Fatalf("%v was answered %d: %s", collectors, code, body)
		}
	}

	if held := stores.Slots.Held(slots.Profile); held != 0 {
		t.Errorf("%d profile slots held after three requests that reached no server", held)
	}

}

// TestTheConfiguredConnectionKeepsItsOwnSchedule is where this change stops.
//
// The query engine keeps a schedule per configured seed, and that one stays
// whether or not the seed answered. A request cannot mint more of these than
// the operator configured seeds, so they are not the thing nothing bounds,
// and a server that flaps should not lose its place in its own database list
// every time a scrape misses it.
//
// Said out loud here because the profile slot beside it does go, and a reader
// of the case above would otherwise have to guess whether that was meant.
func TestTheConfiguredConnectionKeepsItsOwnSchedule(t *testing.T) {
	h, stores := handlerWithSlots(t, slots.Limits{})

	// Both engines, so the query engine is built and keeps its seed schedule.
	// The profile slot is the collector engine's and is taken as well.
	if code, body := get(t, h, "collect[]=exporter&"+profileQuery("stat_user_tables")); code != http.StatusOK {
		t.Fatalf("the request was answered %d: %s", code, body)
	}

	if held := stores.Slots.Held(slots.Profile); held != 0 {
		t.Errorf("%d profile slots held after a request that reached no server", held)
	}
	if kept := stores.Rotation.Len(); kept != 1 {
		t.Errorf("%d schedules kept, want the one the configured seed has: %v", kept, stores.Rotation.Keys())
	}
}

// TestTwoProbesThatBothReachedNoServerLeaveNothing is the overlapping case.
//
// The probe's target comes from the request, so two scrapers can ask about
// the same unreachable target at once, and a rule that asks which request
// minted the name cannot answer for either of them: by the time either leaves
// it has been admitted twice. On a build with no limits the window never
// comes, so what they leave between them stays for the life of the process.
//
// The second request here is the store's own admission rather than a second
// goroutine, so the overlap is certain rather than likely. What it stands for
// is a request that is still running when the one below ends.
func TestTwoProbesThatBothReachedNoServerLeaveNothing(t *testing.T) {
	h, stores := probeHandler(t, slots.Limits{})

	target := unreachableTarget(1)
	key := contextKeyOf(t, target)

	peer, _, ok := stores.Slots.Admit(key)
	if !ok {
		t.Fatal("the overlapping request's admission was refused")
	}

	if code := probeStatus(t, h, target); code != http.StatusOK {
		t.Fatalf("the probe was answered %d, want 200", code)
	}
	if made := stores.ProbeRotation.Len(); made == 0 {
		t.Fatal("the probe left no schedule at all, so this case has nothing to take back")
	}
	if !stores.Slots.Holds(key) {
		t.Fatal("the slot went while the overlapping request was still holding it")
	}

	// And the overlapping one ends, having reached nothing either.
	peer(slots.Unreached)

	if stores.Slots.Holds(key) {
		t.Error("the connection slot is still held after both requests reached no server")
	}
	if kept := stores.ProbeRotation.Len(); kept != 0 {
		t.Errorf("%d schedules kept after both requests reached no server: %v", kept, stores.ProbeRotation.Keys())
	}
}

// TestAProbeThatReachedNothingLeavesAnOverlappingSuccessAlone is the other
// half of the same case.
//
// One request failing and one succeeding on the same target is what stops
// this from being a rule about how many requests are in flight. The failing
// one must leave the succeeding one's state where it is, whichever of them
// ends last.
func TestAProbeThatReachedNothingLeavesAnOverlappingSuccessAlone(t *testing.T) {
	h, stores := probeHandler(t, slots.Limits{})

	target := unreachableTarget(1)
	key := contextKeyOf(t, target)

	peer, _, ok := stores.Slots.Admit(key)
	if !ok {
		t.Fatal("the overlapping request's admission was refused")
	}

	if code := probeStatus(t, h, target); code != http.StatusOK {
		t.Fatalf("the probe was answered %d, want 200", code)
	}

	// The overlapping request reached the server, so what it is keeping about
	// this target stays.
	peer(slots.Reached)

	if !stores.Slots.Holds(key) {
		t.Error("the connection slot went even though an overlapping request reached the server")
	}
	if kept := stores.ProbeRotation.Len(); kept == 0 {
		t.Error("the schedules went even though an overlapping request reached the server")
	}
}
