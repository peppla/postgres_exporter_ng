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
	"database/sql"

	"github.com/percona/postgres_exporter/distribution"
	"github.com/prometheus/client_golang/prometheus"
)

// Replication lag on Aurora, which measures it somewhere else entirely.
//
// Aurora has no WAL receiver and no replay timestamp, so the replication
// collector returns Unsupported there and publishes nothing. The cluster
// reports each reader's lag through aurora_replica_status() instead.
//
// This is a separate collector rather than a branch inside the replication
// collector because it reads a different source with different semantics. A
// reader's lag here is what the cluster says it is, not a distance this server
// can compute about itself. Keeping them apart means each one has a single
// query, and the one that cannot run on this server says so rather than
// carrying a branch that never executes.
//
// The two are mutually exclusive by distribution and publish the same metric
// names, so a dashboard asks one question and gets an answer on both. That
// matches what the retired query file did: it published pg_replication_lag on
// both, choosing between a standard query and an Aurora one.
const auroraReplicationCollectorName = "aurora_replication"

func init() {
	registerCollector(auroraReplicationCollectorName, defaultEnabled, scopeCluster, NewPGAuroraReplicationCollector)
}

type PGAuroraReplicationCollector struct{}

func NewPGAuroraReplicationCollector(collectorConfig) (Collector, error) {
	return &PGAuroraReplicationCollector{}, nil
}

// This collector declares no descriptors. It emits the replication
// collector's, pgReplicationLag and pgReplicationIsReplica.
//
// An earlier version declared its own pair with the same names. Nothing
// caught it, and that is the point: metric_catalog_test.go keys what a
// collector emits by metric name, so of two descriptors sharing a name only
// one is ever examined, and the drift checks on value type and help text
// silently stopped covering this file. Publishing is_replica as Untyped, or
// writing a help string that said the opposite of the truth, passed every
// test. One name, one descriptor, and those checks work again.
var (
	// MAX runs only on a reader. The writer takes the zero arm, because a
	// server that is not in recovery is not behind anything.
	//
	// What the MAX is taken over is now settled, and it is wider than the
	// metric name suggests. AWS documents aurora_replica_status() as
	// reporting "metrics for all DB instances in your Aurora DB cluster", and
	// its example output is one row per instance: a writer and two readers.
	// So every reader in a cluster publishes the same number here, the worst
	// lag anywhere, rather than its own. An alert on this metric fires on
	// healthy readers and names the wrong instance. On a cluster with one
	// reader the MAX is that reader's own lag, so the common small case is
	// right.
	//
	// The writer's row carries a NULL lag in the documented example, and SQL
	// MAX ignores NULLs, so the writer does not pull this to NULL. The writer
	// never reaches this arm anyway.
	//
	// Corrected 2026-12-14. This comment used to say that narrowing the MAX to
	// this instance would mean guessing at an Aurora function that could not
	// be confirmed to exist. That was wrong.
	// aurora_db_instance_identifier() is documented, it is available from
	// Aurora PostgreSQL 10.21, 11.16, 12.11 and 13.7 onwards, which covers
	// every version this exporter supports, and AWS's own example joins it
	// against aurora_replica_status() on server_id to pick out the connected
	// instance's row:
	//
	//	SELECT * FROM aurora_replica_status() rt, aurora_db_instance_identifier() di
	//	WHERE rt.server_id = di;
	//
	// The reason for keeping the cluster-wide MAX is not that the narrowing
	// cannot be written. It is that this is the behaviour of the query file it
	// replaces, which ran against real Aurora for years, that nothing here can
	// test Aurora, and that narrowing changes what the metric means on every
	// Aurora reader, which is a decision about the product rather than a fix.
	//
	// One more thing the metric name does not say: AWS defines
	// replica_lag_in_msec as the time the page cache of a reader is behind
	// that of the writer, not the age of the last replayed transaction. It is
	// close enough to answer the same operational question and it is not the
	// same measurement. docs/metric-catalog.md carries all of this.
	//
	// The retired query file wrapped this in COALESCE(..., 0), which reported
	// a reader as fully caught up whenever the cluster had nothing to say. No
	// clamp and no COALESCE here: a lag the cluster does not report is absent,
	// and absent is not zero. The writer branch is a real zero, because a
	// server that is not in recovery is not behind anything.
	pgAuroraReplicationQuery = `SELECT
	CASE
		WHEN NOT pg_is_in_recovery() THEN 0
		ELSE (SELECT MAX(replica_lag_in_msec) / 1000.0 FROM aurora_replica_status())
	END AS lag,
	CASE
		WHEN pg_is_in_recovery() THEN 1
		ELSE 0
	END as is_replica`
)

func (c *PGAuroraReplicationCollector) Update(ctx context.Context, instance *instance, ch chan<- prometheus.Metric) error {
	db := instance.getDB()

	// The mirror of the replication collector. A detection that failed is not
	// an answer either way, so it is a collector error rather than a guess.
	aurora, err := distribution.IsAurora(ctx, instance.dsn, db)
	if err != nil {
		return err
	}
	if !aurora {
		return Unsupported(UnsupportedDistribution)
	}

	var lag sql.NullFloat64
	var isReplica int64
	if err := db.QueryRowContext(ctx, pgAuroraReplicationQuery).Scan(&lag, &isReplica); err != nil {
		return err
	}

	if lag.Valid {
		ch <- prometheus.MustNewConstMetric(pgReplicationLag, prometheus.GaugeValue, lag.Float64)
	}
	ch <- prometheus.MustNewConstMetric(pgReplicationIsReplica, prometheus.GaugeValue, float64(isReplica))
	return nil
}
