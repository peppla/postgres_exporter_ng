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
	"sort"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// auroraReplicationRow runs the collector against one row, on a server that
// says it is Aurora, and returns what it published keyed by metric name.
//
// By name, not by position. These assertions used to index the slice, so
// nothing checked which descriptor carried which value. Publishing the lag
// under pg_replication_is_replica and the replica flag under
// pg_replication_lag_seconds left the whole suite green, and so did emitting
// the lag descriptor twice so that pg_replication_is_replica was never
// published at all.
func auroraReplicationRow(t *testing.T, name string, lag interface{}, isReplica int64) map[string]MetricResult {
	t.Helper()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("opening a stub connection: %s", err)
	}
	defer db.Close()

	mock.ExpectQuery("aurora_version").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	mock.ExpectQuery(sanitizeQuery(pgAuroraReplicationQuery)).
		WillReturnRows(sqlmock.NewRows([]string{"lag", "is_replica"}).AddRow(lag, isReplica))

	ch := make(chan prometheus.Metric, 8)
	collector := PGAuroraReplicationCollector{}
	inst := &instance{db: db, dsn: unseenHost("aurora-replication-" + name)}
	if err := collector.Update(context.Background(), inst, ch); err != nil {
		t.Fatalf("Update: %s", err)
	}
	close(ch)

	got := map[string]MetricResult{}
	for m := range ch {
		name := descName(m)
		if _, repeated := got[name]; repeated {
			t.Errorf("%s was published twice in one scrape", name)
		}
		got[name] = readMetric(m)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
	return got
}

// The two names this collector publishes, both declared in pg_replication.go.
const (
	auroraLagMetric       = "pg_replication_lag_seconds"
	auroraIsReplicaMetric = "pg_replication_is_replica"
)

// TestAuroraReplicationPublishesTheReaderLag is the ordinary case: a reader
// with a lag the cluster reports for it. The name said cluster lag until the
// query stopped taking a maximum across the cluster.
func TestAuroraReplicationPublishesTheReaderLag(t *testing.T) {
	got := auroraReplicationRow(t, "reader", 1.25, 1)

	if len(got) != 2 {
		t.Fatalf("published %d metrics, want 2: %v", len(got), got)
	}
	lag, ok := got[auroraLagMetric]
	if !ok {
		t.Fatalf("%s was not published. got %v", auroraLagMetric, got)
	}
	if lag.value != 1.25 || lag.metricType != dto.MetricType_GAUGE {
		t.Errorf("%s is %v as a %v, want 1.25 as a gauge", auroraLagMetric, lag.value, lag.metricType)
	}
	isReplica, ok := got[auroraIsReplicaMetric]
	if !ok {
		t.Fatalf("%s was not published. got %v", auroraIsReplicaMetric, got)
	}
	if isReplica.value != 1 || isReplica.metricType != dto.MetricType_GAUGE {
		t.Errorf("%s is %v as a %v, want 1 as a gauge", auroraIsReplicaMetric, isReplica.value, isReplica.metricType)
	}
}

// TestAuroraReplicationLagIsAbsentRatherThanZero is the reason this collector
// does not reuse the expression in queries-mr.yaml.
//
// That file wrapped the lag in COALESCE(..., 0), so a reader whose lag the
// cluster did not report was published as fully caught up. Zero is a claim.
// Absence is the honest answer and a dashboard can tell the two apart.
func TestAuroraReplicationLagIsAbsentRatherThanZero(t *testing.T) {
	got := auroraReplicationRow(t, "unknown-lag", nil, 1)

	if _, ok := got[auroraLagMetric]; ok {
		t.Errorf("%s was published as %v. A lag the cluster does not report must be left out, not published as zero", auroraLagMetric, got[auroraLagMetric].value)
	}
	// is_replica still goes out, because the server answered that part.
	isReplica, ok := got[auroraIsReplicaMetric]
	if !ok {
		t.Fatalf("%s was not published either, so an unknown lag took the whole row with it. got %v", auroraIsReplicaMetric, got)
	}
	if isReplica.value != 1 {
		t.Errorf("%s is %v, want 1", auroraIsReplicaMetric, isReplica.value)
	}
}

// TestAuroraReplicationWriterReportsRealZero separates "no lag because this is
// the writer" from "no lag reported". The first is a measurement.
func TestAuroraReplicationWriterReportsRealZero(t *testing.T) {
	got := auroraReplicationRow(t, "writer", 0.0, 0)

	lag, ok := got[auroraLagMetric]
	if !ok {
		t.Fatalf("%s was not published. The writer's zero is a measurement and belongs in the output. got %v", auroraLagMetric, got)
	}
	if lag.value != 0 {
		t.Errorf("%s is %v on the writer, want 0", auroraLagMetric, lag.value)
	}
	isReplica, ok := got[auroraIsReplicaMetric]
	if !ok {
		t.Fatalf("%s was not published. got %v", auroraIsReplicaMetric, got)
	}
	if isReplica.value != 0 {
		t.Errorf("%s is %v on the writer, want 0", auroraIsReplicaMetric, isReplica.value)
	}
}

// TestAConfirmedNonAuroraReportsUnsupported is the mirror of
// TestAConfirmedAuroraReportsUnsupported. This collector is the only one whose
// guard runs this way round, so without this the guard could be inverted and
// the suite would still pass.
func TestAConfirmedNonAuroraReportsUnsupported(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("opening a stub connection: %s", err)
	}
	defer db.Close()

	mock.ExpectQuery("aurora_version").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	// Collected rather than drained. pg_scrape_collector_unsupported's help
	// says a collector reporting unsupported publishes no measurement series
	// either, and a collector that published some and then returned
	// Unsupported would pass a test that threw them away.
	ch := make(chan prometheus.Metric, 256)
	drained := make(chan struct{})
	var published []string
	go func() {
		defer close(drained)
		for m := range ch {
			published = append(published, descName(m))
		}
	}()

	inst := &instance{db: db, dsn: unseenHost("plain-postgres-for-aurora-collector")}
	collector := PGAuroraReplicationCollector{}
	err = collector.Update(context.Background(), inst, ch)
	close(ch)
	<-drained

	if len(published) != 0 {
		t.Errorf("the collector reported unsupported and published %v, want no measurement series", published)
	}

	reason, ok := unsupportedReason(err)
	if !ok {
		t.Fatalf("a plain PostgreSQL server came to %v, want an unsupported result", err)
	}
	if reason != UnsupportedDistribution {
		t.Errorf("the reason is %q, want %q", reason, UnsupportedDistribution)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("%s", err)
	}
}

// TestLabelFreeCollectorsAreClusterScoped pins the scope of every collector
// that publishes a series with no labels.
//
// A database-scoped collector runs once per selected database. A collector
// with no labels emits the same name and the same empty label set each time,
// and prometheus.Registry.Gather rejects the second as "collected before with
// the same name and label values". On /metrics the handler continues on error
// and the duplicate is dropped, so the family is short of the samples it
// should have. On /probe it is a 500 for the whole target.
//
// Nothing else checks this. Changing aurora_replication to scopeDatabase left
// the whole suite green, which is how this test came to be written. It was
// then written with a hand-kept list of three collectors, which covered three
// of the five that qualify, so setting the wal collector to scopeDatabase
// also left the suite green. The list is derived now.
func TestLabelFreeCollectorsAreClusterScoped(t *testing.T) {
	labelFree, err := labelFreeCollectors(".")
	if err != nil {
		t.Fatal(err)
	}
	// Reachable: the derivation returns an error when the package declares no
	// label-free descriptor at all, so an empty map here means it declares one
	// and no file names it. That is a dead descriptor rather than a scope
	// problem, and this test has nothing to say about it.
	if len(labelFree) == 0 {
		t.Fatal("no label-free collectors were found, so this test proves nothing")
	}

	names := make([]string, 0, len(labelFree))
	for name := range labelFree {
		names = append(names, name)
	}
	sort.Strings(names)

	// A collector disabled by default is still checked. Scope is read
	// directly rather than through ClusterScopedCollectors, which leaves out
	// the disabled ones for a reason that has nothing to do with scope.
	for _, name := range names {
		scope, ok := collectorScopes[name]
		if !ok {
			t.Errorf("%s uses the label-free descriptors %v and is not registered, so this test is pinning a collector that no longer exists", name, labelFree[name])
			continue
		}
		if scope != scopeCluster {
			t.Errorf("%s uses the label-free descriptors %v and is %s-scoped. Run once per database it emits duplicate name and label pairs, which Gather rejects: samples go missing from /metrics and /probe returns 500",
				name, labelFree[name], scope)
		}
	}

	// The collector this test was written for has to be among them, or the
	// derivation has stopped seeing emitters that declare no descriptors.
	if _, ok := labelFree[auroraReplicationCollectorName]; !ok {
		t.Errorf("%s uses two label-free descriptors from another file and the derivation did not find it", auroraReplicationCollectorName)
	}
}
