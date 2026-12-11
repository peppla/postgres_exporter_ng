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
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/percona/postgres_exporter/internal/rotation"
	"github.com/percona/postgres_exporter/internal/slots"
	"github.com/percona/postgres_exporter/internal/targetid"
)

// storesAtAFixedTime builds the stores the exporter runs with, over a clock
// the test moves, so the sweep happens when the test says rather than when the
// machine gets round to it.
func storesAtAFixedTime(t *testing.T, configured []string, idle time.Duration) (Stores, func(time.Duration)) {
	t.Helper()
	stores := NewStoresWithLimits(slots.Limits{Contexts: 4, Profiles: 4, Idle: idle}, configured)
	now := time.Now()
	stores.Slots.WithClock(func() time.Time { return now })
	return stores, func(d time.Duration) { now = now.Add(d) }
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

// probeAndGoQuiet admits a probe of one connection, lets go of it, and moves
// the clock past the window so the sweep retires it.
func probeAndGoQuiet(t *testing.T, stores Stores, dsn string, move func(time.Duration), idle time.Duration) {
	t.Helper()
	id, _ := targetid.ID(dsn)
	held, refused, admitted := stores.Slots.Admit(slots.Key{Kind: slots.Context, Name: id})
	if !admitted {
		t.Fatalf("the probe connection was refused: %s", refused.Name)
	}
	held()
	move(idle * 2)
	stores.Slots.Sweep()
}

// TestAProbeOfAConfiguredConnectionLeavesItsSchedules is the point of the
// guard.
//
// A probe may name a connection the exporter is already configured with. Then
// one identity carries two claims: the probe's, which expires when nobody asks
// about it, and the configuration's, which does not. What the probe holds is
// the slot. The schedules behind that identity belong to the configuration.
func TestAProbeOfAConfiguredConnectionLeavesItsSchedules(t *testing.T) {
	const idle = time.Hour
	seeds := []string{
		"host=10.0.0.1 port=5432 user=postgres dbname=postgres",
		"host=10.0.0.2 port=5432 user=postgres dbname=postgres",
	}
	stores, move := storesAtAFixedTime(t, seeds, idle)
	seedSchedules(t, stores, seeds)

	before := stores.Rotation.Len()
	if before != 3 {
		t.Fatalf("the seeds start with %d schedules, want 3: %v", before, stores.Rotation.Keys())
	}

	probeAndGoQuiet(t, stores, seeds[0], move, idle)

	if after := stores.Rotation.Len(); after != before {
		t.Errorf("the configured seeds lost %d of their %d schedules to a probe of one of them: %v",
			before-after, before, stores.Rotation.Keys())
	}
}

// TestAProbeOfAnythingElseStillLosesItsSchedules is the other side of it.
//
// The guard covers the connections the configuration names and nothing more. A
// probe target the operator never configured is the thing the admission exists
// to bound, and its schedule goes when it stops being probed.
func TestAProbeOfAnythingElseStillLosesItsSchedules(t *testing.T) {
	const idle = time.Hour
	seeds := []string{"host=10.0.0.1 port=5432 user=postgres dbname=postgres"}
	stranger := "host=203.0.113.9 port=5432 user=postgres dbname=postgres"

	stores, move := storesAtAFixedTime(t, seeds, idle)
	id, _ := targetid.ID(stranger)
	stores.Rotation.Next(rotation.Key{Engine: "collector", Target: id, Profile: "stat_user_tables"},
		[]string{"one", "two"})

	if stores.Rotation.Len() != 1 {
		t.Fatalf("the probe target starts with %d schedules, want 1", stores.Rotation.Len())
	}

	probeAndGoQuiet(t, stores, stranger, move, idle)

	if left := stores.Rotation.Len(); left != 0 {
		t.Errorf("%d schedules survived a probe target that stopped being probed: %v",
			left, stores.Rotation.Keys())
	}
}

// TestAProbeOfAConfiguredConnectionStillGivesTheSlotBack says what the guard
// does not do.
//
// It keeps the schedules, not the slot. A slot that stayed held would be
// capacity lost for the life of the process, and probing every configured
// connection once would be enough to lose all of it.
func TestAProbeOfAConfiguredConnectionStillGivesTheSlotBack(t *testing.T) {
	const idle = time.Hour
	seeds := []string{"host=10.0.0.1 port=5432 user=postgres dbname=postgres"}
	stores, move := storesAtAFixedTime(t, seeds, idle)
	seedSchedules(t, stores, seeds)

	probeAndGoQuiet(t, stores, seeds[0], move, idle)

	if held := stores.Slots.Held(slots.Context); held != 0 {
		t.Errorf("%d probe connection slots still held after the probe went quiet", held)
	}
}
