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
// names, so a dashboard asks one question and gets an answer on both. That is
// the shape queries-mr.yaml had, choosing between a standard query and an
// Aurora one under a single name. That file was removed on 2026-12-29 and
// these two collectors are what replaced it.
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
	// The status lookup runs only on a reader. The writer takes the zero arm,
	// because a server that is not in recovery is not behind anything.
	//
	// The lag is this instance's own, not the cluster's worst.
	//
	// aurora_replica_status() reports every instance in the cluster. AWS
	// documents it as "metrics for all DB instances in your Aurora DB
	// cluster" and its example output is one row per instance, a writer and
	// two readers. Taking MAX over that publishes the worst lag anywhere on
	// every reader, so an alert fires on healthy readers and names the wrong
	// instance. On a one-reader cluster the two agree, which is why the
	// inherited expression looked right for years.
	//
	// aurora_db_instance_identifier() names the instance this session is
	// connected to. AWS's own example joins it against server_id for exactly
	// this purpose. It is available from Aurora PostgreSQL 10.21, 11.16,
	// 12.11 and 13.7 onwards, which covers every version this exporter
	// supports, so it is not guarded: a cluster old enough to lack it fails
	// the collector loudly rather than quietly reporting a different number.
	//
	// Changed 2026-12-14. queries-mr.yaml took the MAX, and this collector
	// copied it. Two reviews and the AWS documentation agreed the connected
	// instance is the right row, and the exporter target is one instance, so
	// a metric published against that target should describe it.
	//
	// A scalar subquery that matches no row is NULL, so an instance missing
	// from the status table leaves the lag absent rather than zero, which is
	// the same answer a NULL lag on a matched row gives.
	//
	// What the number measures is still AWS's definition rather than
	// PostgreSQL's: replica_lag_in_msec is how far the reader's page cache
	// trails the writer's, not the age of the last replayed transaction.
	// docs/metric-catalog.md carries that.
	//
	// queries-mr.yaml wraps this in COALESCE(..., 0), which reports
	// a reader as fully caught up whenever the cluster had nothing to say. No
	// clamp and no COALESCE here: a lag the cluster does not report is absent,
	// and absent is not zero. The writer branch is a real zero, because a
	// server that is not in recovery is not behind anything.
	pgAuroraReplicationQuery = `SELECT
	CASE
		WHEN NOT pg_is_in_recovery() THEN 0
		ELSE (
			SELECT replica_lag_in_msec / 1000.0
			FROM aurora_replica_status()
			WHERE server_id = aurora_db_instance_identifier()
		)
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
