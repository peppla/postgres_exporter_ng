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
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// auroraReplicationRow runs the collector against one row, on a server that
// says it is Aurora.
func auroraReplicationRow(t *testing.T, name string, lag interface{}, isReplica int64) []MetricResult {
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

	var got []MetricResult
	for m := range ch {
		got = append(got, readMetric(m))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %s", err)
	}
	return got
}

// TestAuroraReplicationPublishesTheClusterLag is the ordinary case: a reader
// with a lag the cluster reports.
func TestAuroraReplicationPublishesTheClusterLag(t *testing.T) {
	got := auroraReplicationRow(t, "reader", 1.25, 1)

	if len(got) != 2 {
		t.Fatalf("published %d metrics, want 2: %v", len(got), got)
	}
	if got[0].value != 1.25 || got[0].metricType != dto.MetricType_GAUGE {
		t.Errorf("the lag is %v as a %v, want 1.25 as a gauge", got[0].value, got[0].metricType)
	}
	if got[1].value != 1 {
		t.Errorf("is_replica is %v, want 1", got[1].value)
	}
}

// TestAuroraReplicationLagIsAbsentRatherThanZero is the reason this collector
// does not reuse the retired query file's expression.
//
// That file wrapped the lag in COALESCE(..., 0), so a reader whose lag the
// cluster did not report was published as fully caught up. Zero is a claim.
// Absence is the honest answer and a dashboard can tell the two apart.
func TestAuroraReplicationLagIsAbsentRatherThanZero(t *testing.T) {
	got := auroraReplicationRow(t, "unknown-lag", nil, 1)

	if len(got) != 1 {
		t.Fatalf("published %d metrics, want 1: a lag the cluster does not report must be left out, not published as zero. got %v", len(got), got)
	}
	// What survives is is_replica, which the server answered.
	if got[0].value != 1 {
		t.Errorf("the surviving metric is %v, want is_replica at 1", got[0])
	}
}

// TestAuroraReplicationWriterReportsRealZero separates "no lag because this is
// the writer" from "no lag reported". The first is a measurement.
func TestAuroraReplicationWriterReportsRealZero(t *testing.T) {
	got := auroraReplicationRow(t, "writer", 0.0, 0)

	if len(got) != 2 {
		t.Fatalf("published %d metrics, want 2: the writer's zero is a measurement and belongs in the output. got %v", len(got), got)
	}
	if got[0].value != 0 {
		t.Errorf("the writer's lag is %v, want 0", got[0].value)
	}
	if got[1].value != 0 {
		t.Errorf("is_replica is %v, want 0 on the writer", got[1].value)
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

	ch, wait := drainMetrics()
	inst := &instance{db: db, dsn: unseenHost("plain-postgres-for-aurora-collector")}
	collector := PGAuroraReplicationCollector{}
	err = collector.Update(context.Background(), inst, ch)
	wait()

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
// and the samples simply vanish; on /probe it is a 500 for the whole target.
//
// Nothing else checks this. Changing aurora_replication to scopeDatabase left
// the whole suite green, which is how this test came to be written.
func TestLabelFreeCollectorsAreClusterScoped(t *testing.T) {
	labelFree := []string{
		"replication",
		auroraReplicationCollectorName,
		"postmaster",
	}

	cluster := map[string]bool{}
	for _, name := range ClusterScopedCollectors() {
		cluster[name] = true
	}
	// A collector disabled by default would be absent from that list for a
	// reason that has nothing to do with scope, so read the scope directly.
	for _, name := range labelFree {
		scope, ok := collectorScopes[name]
		if !ok {
			t.Errorf("%s is not registered, so this test is pinning a collector that no longer exists", name)
			continue
		}
		if scope != scopeCluster {
			t.Errorf("%s publishes label-free series and is %s-scoped. Run once per database it emits duplicate name and label pairs, which Gather rejects: samples disappear from /metrics and /probe returns 500",
				name, scope)
		}
	}
	if len(labelFree) == 0 {
		t.Fatal("no collectors were checked, so this test proves nothing")
	}
}
