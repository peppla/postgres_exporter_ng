// Copyright 2023 The Prometheus Authors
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

package collector

import (
	"context"
	"database/sql"

	"github.com/percona/postgres_exporter/distribution"
	"github.com/prometheus/client_golang/prometheus"
)

const replicationSubsystem = "replication"

func init() {
	registerCollector(replicationSubsystem, defaultEnabled, scopeCluster, NewPGReplicationCollector)
}

type PGReplicationCollector struct {
}

func NewPGReplicationCollector(collectorConfig) (Collector, error) {
	return &PGReplicationCollector{}, nil
}

var (
	pgReplicationLag = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSubsystem,
			"lag_seconds",
		),
		"Replication lag behind master in seconds",
		[]string{}, nil,
	)
	pgReplicationIsReplica = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSubsystem,
			"is_replica",
		),
		"Indicates if the server is a replica",
		[]string{}, nil,
	)

	// A lag this server cannot measure is left out rather than published as
	// zero. pg_last_xact_replay_timestamp() is NULL on a standby that has
	// replayed no transaction yet, and GREATEST ignores a NULL argument
	// instead of returning one, so GREATEST(0, now() - NULL) was 0 and a
	// standby that had replayed nothing read as fully caught up.
	//
	// The arms are ordered so that the two cases where zero is a measurement
	// are taken first. A server not in recovery has no upstream to be behind.
	// A standby whose received and replayed positions are equal has replayed
	// everything it has, which is zero lag whether or not any transaction has
	// been replayed yet.
	//
	// Each function is read once, in the subquery, because all four are
	// volatile. Repeating a call across two arms would compare two reads of a
	// moving server.
	pgReplicationQuery = `SELECT
	CASE
		WHEN NOT in_recovery THEN 0
		WHEN receive_lsn = replay_lsn THEN 0
		WHEN replay_ts IS NULL THEN NULL
		ELSE GREATEST (0, EXTRACT(EPOCH FROM (now() - replay_ts)))
	END AS lag,
	CASE
		WHEN in_recovery THEN 1
		ELSE 0
	END AS is_replica
FROM (
	SELECT
		pg_is_in_recovery() AS in_recovery,
		pg_last_wal_receive_lsn() AS receive_lsn,
		pg_last_wal_replay_lsn() AS replay_lsn,
		pg_last_xact_replay_timestamp() AS replay_ts
) AS server`
)

func (c *PGReplicationCollector) Update(ctx context.Context, instance *instance, ch chan<- prometheus.Metric) error {
	db := instance.getDB()
	// Aurora does not have pg_last_wal_receive_lsn. A detection that
	// failed is not an answer either way, and reporting it as a collector
	// error is the only honest reading: nothing establishes that this server
	// cannot run the collector.
	aurora, err := distribution.IsAurora(ctx, instance.dsn, db)
	if err != nil {
		return err
	}
	if aurora {
		return Unsupported(UnsupportedDistribution)
	}

	row := db.QueryRowContext(ctx,
		pgReplicationQuery,
	)

	var lag sql.NullFloat64
	var isReplica int64
	err = row.Scan(&lag, &isReplica)
	if err != nil {
		return err
	}
	// Left out when the query returned NULL, which is the case the query
	// comment describes. is_replica is always published, because it is
	// answered by pg_is_in_recovery() alone and that always has an answer.
	if lag.Valid {
		ch <- prometheus.MustNewConstMetric(
			pgReplicationLag,
			prometheus.GaugeValue, lag.Float64,
		)
	}
	ch <- prometheus.MustNewConstMetric(
		pgReplicationIsReplica,
		prometheus.GaugeValue, float64(isReplica),
	)
	return nil
}
