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

// The descriptors are the replication collector's. Same subsystem, same names,
// same meaning to a reader. Only the source differs.
var (
	pgAuroraReplicationLag = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, replicationSubsystem, "lag_seconds"),
		"Replication lag behind master in seconds",
		[]string{}, nil,
	)
	pgAuroraReplicationIsReplica = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, replicationSubsystem, "is_replica"),
		"Indicates if the server is a replica",
		[]string{}, nil,
	)

	// MAX over the readers, because a writer sees a row per reader and the
	// worst one is what a lag alert is about.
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
		ch <- prometheus.MustNewConstMetric(pgAuroraReplicationLag, prometheus.GaugeValue, lag.Float64)
	}
	ch <- prometheus.MustNewConstMetric(pgAuroraReplicationIsReplica, prometheus.GaugeValue, float64(isReplica))
	return nil
}
