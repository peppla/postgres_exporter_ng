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
	"context"
	"errors"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

// fixedCollector returns whatever it is told to, without touching the
// database, so a unit outcome can be set up without a server.
type fixedCollector struct{ err error }

func (c fixedCollector) Update(ctx context.Context, inst *instance, ch chan<- prometheus.Metric) error {
	return c.err
}

// TestAnUnsupportedCollectorIsNeitherSuccessNorFailure is the defect this
// change exists for.
//
// Three collectors return before running any SQL, because the server's version
// or distribution does not have what they read. execute treated that as
// success, so PostgreSQL 15 with stat_io selected reported a collector that
// had just worked, on every scrape, for a collector that has never run.
func TestAnUnsupportedCollectorIsNeitherSuccessNorFailure(t *testing.T) {
	published := publishedUnits(func(ch chan<- prometheus.Metric) unitOutcome {
		o, _ := execute(context.Background(), "stat_fixture", fixedCollector{err: Unsupported(UnsupportedVersion)},
			&instance{}, ch, log.NewNopLogger(), "app")
		return o
	})

	if _, found := published["pg_scrape_collector_success"]; found {
		t.Errorf("an unsupported collector reported whether it succeeded: %v", published)
	}
	got, found := published["pg_scrape_collector_unsupported"]
	if !found {
		t.Fatalf("an unsupported collector published nothing to say so: %v", published)
	}
	if got.value != 1 {
		t.Errorf("the unsupported series is %v, want 1", got.value)
	}
	if got.labels["reason"] != UnsupportedVersion {
		t.Errorf("the reason is %q, want %q", got.labels["reason"], UnsupportedVersion)
	}
	if got.labels["datname"] != "app" {
		t.Errorf("the database is %q, want app", got.labels["datname"])
	}
}

// TestASupportedCollectorWithNothingToReportIsStillASuccess is the case this
// must not catch. A collector that ran and found no rows worked.
func TestASupportedCollectorWithNothingToReportIsStillASuccess(t *testing.T) {
	published := publishedUnits(func(ch chan<- prometheus.Metric) unitOutcome {
		o, _ := execute(context.Background(), "stat_fixture", fixedCollector{err: nil},
			&instance{}, ch, log.NewNopLogger(), "app")
		return o
	})

	got, found := published["pg_scrape_collector_success"]
	if !found {
		t.Fatalf("a collector that ran did not report whether it succeeded: %v", published)
	}
	if got.value != 1 {
		t.Errorf("success is %v, want 1", got.value)
	}
	if _, found := published["pg_scrape_collector_unsupported"]; found {
		t.Error("a supported collector with no rows was reported as unsupported")
	}
}

// TestAFailingCollectorIsStillAFailure is the other control. An unsupported
// result arrives as an error, so the check for it sits in front of the error
// paths and could swallow real errors.
func TestAFailingCollectorIsStillAFailure(t *testing.T) {
	published := publishedUnits(func(ch chan<- prometheus.Metric) unitOutcome {
		o, _ := execute(context.Background(), "stat_fixture", fixedCollector{err: errors.New("relation does not exist")},
			&instance{}, ch, log.NewNopLogger(), "app")
		return o
	})

	got, found := published["pg_scrape_collector_success"]
	if !found {
		t.Fatalf("a collector that failed did not report it: %v", published)
	}
	if got.value != 0 {
		t.Errorf("success is %v, want 0", got.value)
	}
	if _, found := published["pg_scrape_collector_unsupported"]; found {
		t.Error("a collector that failed was reported as unsupported")
	}
}

// TestTheUnitOutcomesStayApart is the trap ChatGPT named in round 319.
//
// runLocalCollectors switches on the unit outcome and its default branch
// counts anything it does not recognise as a deferral. A fourth value added
// without a case of its own would be reported as a database nothing was tried
// on, which is a different claim and a false one.
func TestTheUnitOutcomesStayApart(t *testing.T) {
	local := map[string]Collector{
		"ran":         fixedCollector{err: nil},
		"failed":      fixedCollector{err: errors.New("query failed")},
		"unsupported": fixedCollector{err: Unsupported(UnsupportedDistribution)},
	}

	ch := make(chan prometheus.Metric, 256)
	got := runLocalCollectors(context.Background(), local, &instance{}, ch, log.NewNopLogger(), "app")
	close(ch)

	want := localOutcome{ran: 1, failed: 1, deferred: 0, unsupported: 1}
	if got.ran != want.ran || got.failed != want.failed || got.deferred != want.deferred || got.unsupported != want.unsupported {
		t.Errorf("three collectors came to %+v, want %+v", got, want)
	}
}

// TestTheDatabaseCategoryFollowsThePrecedenceRule covers the four mixes
// ChatGPT listed in rounds 335 and 338.
//
// The categories are exclusive, because the coverage counts partition the
// attempted databases and a database counted twice breaks the invariant.
func TestTheDatabaseCategoryFollowsThePrecedenceRule(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome localOutcome
		want    databaseOutcome
		why     string
	}{
		{
			name:    "unsupported alone",
			outcome: localOutcome{ran: 1, unsupported: 1},
			want:    outcomeUnsupported,
			why:     "nothing is wrong, and the selection asked for what this server cannot give",
		},
		{
			name:    "unsupported with a real failure",
			outcome: localOutcome{ran: 1, failed: 1, unsupported: 1},
			want:    outcomeFailed,
			why:     "a fault must not be hidden behind an absent feature",
		},
		{
			name:    "unsupported with a deferral",
			outcome: localOutcome{ran: 1, deferred: 1, unsupported: 1, reason: "scrape_deadline"},
			want:    outcomeUnsupported,
			why:     "a deferral might be covered next scrape; unsupported never will be",
		},
		{
			name:    "deferred only",
			outcome: localOutcome{ran: 1, deferred: 1, reason: "scrape_deadline"},
			want:    outcomeFailed,
			why:     "the rule that was already here: the connection worked and the work did not finish",
		},
		{
			name:    "failed only",
			outcome: localOutcome{ran: 1, failed: 1},
			want:    outcomeFailed,
			why:     "unchanged",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := databaseResult(tc.outcome); got != tc.want {
				t.Errorf("%+v came to %v, want %v: %s", tc.outcome, got, tc.want, tc.why)
			}
		})
	}
}

// TestTheCoverageCountsPartitionTheAttemptedDatabases is the invariant, with
// the new term in it.
//
// Both halves have to hold together. A fourth category that is published but
// not subtracted from scraped would count a database twice, which is the
// failure this guards.
func TestTheCoverageCountsPartitionTheAttemptedDatabases(t *testing.T) {
	for _, tc := range []struct {
		name                                    string
		selected, failed, deferred, unsupported int
	}{
		{"nothing wrong", 5, 0, 0, 0},
		{"one unsupported", 5, 0, 0, 1},
		{"every database unsupported", 5, 0, 0, 5},
		{"a mix", 9, 2, 3, 1},
		{"all deferred", 4, 0, 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := PostgresCollector{}
			ch := make(chan prometheus.Metric, 64)
			p.reportOutcome(ch, "h:5432", tc.selected, tc.failed, tc.deferred, tc.unsupported)
			close(ch)

			got := map[string]float64{}
			for m := range ch {
				got[familyName(m)] = readMetric(m).value
			}

			selected := float64(tc.selected)
			attempted := got["pg_collector_databases_attempted"]
			if attempted+got["pg_collector_databases_deferred"] != selected {
				t.Errorf("attempted %v + deferred %v != selected %v",
					attempted, got["pg_collector_databases_deferred"], selected)
			}
			sum := got["pg_collector_databases_scraped"] + got["pg_collector_databases_failed"] + got["pg_collector_databases_unsupported"]
			if sum != attempted {
				t.Errorf("scraped %v + failed %v + unsupported %v = %v, want attempted %v",
					got["pg_collector_databases_scraped"], got["pg_collector_databases_failed"],
					got["pg_collector_databases_unsupported"], sum, attempted)
			}
			if got["pg_collector_databases_scraped"] < 0 {
				t.Errorf("scraped is negative: %v", got["pg_collector_databases_scraped"])
			}
		})
	}
}

// publishedUnits runs one collector's turn and indexes what it published by
// family, which is enough when the turn is one collector on one database.
func publishedUnits(emit func(ch chan<- prometheus.Metric) unitOutcome) map[string]MetricResult {
	ch := make(chan prometheus.Metric, 256)
	emit(ch)
	close(ch)
	out := map[string]MetricResult{}
	for m := range ch {
		out[familyName(m)] = readMetric(m)
	}
	return out
}
