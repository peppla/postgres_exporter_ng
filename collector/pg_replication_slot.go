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

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
)

const replicationSlotSubsystem = "replication_slot"

func init() {
	registerCollector(replicationSlotSubsystem, defaultEnabled, scopeCluster, NewPGReplicationSlotCollector)
}

type PGReplicationSlotCollector struct {
	log log.Logger
}

func NewPGReplicationSlotCollector(config collectorConfig) (Collector, error) {
	return &PGReplicationSlotCollector{log: config.logger}, nil
}

var (
	pgReplicationSlotCurrentWalDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"slot_current_wal_lsn",
		),
		"current wal lsn value",
		[]string{"slot_name", "plugin", "slot_type"}, nil,
	)
	pgReplicationSlotCurrentFlushDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"slot_confirmed_flush_lsn",
		),
		"last lsn confirmed flushed to the replication slot",
		[]string{"slot_name", "plugin", "slot_type"}, nil,
	)
	pgReplicationSlotIsActiveDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"slot_is_active",
		),
		"whether the replication slot is active or not",
		[]string{"slot_name", "plugin", "slot_type"}, nil,
	)

	pgReplicationSlotRestartLsnDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"slot_restart_lsn",
		),
		"The oldest write-ahead log position this slot still needs, as a byte offset from the start of the log. The distance from the server's current position is how much log the slot is holding on disk.",
		[]string{"slot_name", "plugin", "slot_type"}, nil,
	)

	pgReplicationSlotQuery = `SELECT
		slot_name,
		plugin,
		slot_type,
		CASE WHEN pg_is_in_recovery() THEN
		    pg_last_wal_receive_lsn() - '0/0'
		ELSE
		    pg_current_wal_lsn() - '0/0'
		END AS current_wal_lsn,
		confirmed_flush_lsn - '0/0' AS confirmed_flush_lsn,
		restart_lsn - '0/0' AS restart_lsn,
		active
	FROM pg_replication_slots;`
)

func (PGReplicationSlotCollector) Update(ctx context.Context, instance *instance, ch chan<- prometheus.Metric) error {
	db := instance.getDB()
	rows, err := db.QueryContext(ctx,
		pgReplicationSlotQuery)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var slotName sql.NullString
		var plugin sql.NullString
		var slotType sql.NullString
		var walLSN sql.NullFloat64
		var flushLSN sql.NullFloat64
		var restartLSN sql.NullFloat64
		var isActive sql.NullBool
		if err := rows.Scan(&slotName, &plugin, &slotType, &walLSN, &flushLSN, &restartLSN, &isActive); err != nil {
			return err
		}

		slotNameLabel := "unknown"
		if slotName.Valid {
			slotNameLabel = slotName.String
		}
		pluginLabel := "unknown"
		if plugin.Valid {
			pluginLabel = plugin.String
		}
		slotTypeLabel := "unknown"
		if slotType.Valid {
			slotTypeLabel = slotType.String
		}

		// Omitted where the server has no current position to report. On a
		// standby in archive recovery pg_last_wal_receive_lsn() is NULL,
		// because nothing is being received. A zero was published there, and
		// since the operator reads this metric by subtracting the slot's
		// restart position from it, the answer came out hugely negative
		// rather than missing.
		if walLSN.Valid {
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotCurrentWalDesc,
				prometheus.GaugeValue, walLSN.Float64, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}

		// Published whether or not the slot is active. An inactive slot is
		// exactly the case where this matters, because it is still holding log
		// that nothing will confirm, and this is the position that log is held
		// from.
		if restartLSN.Valid {
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotRestartLsnDesc,
				prometheus.GaugeValue, restartLSN.Float64, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}
		// Published whether or not the slot is active. It used to be published
		// only for an active slot, which left out the case an operator cares
		// about: an inactive slot whose consumer has gone away is the one
		// holding write-ahead log that nothing will confirm, and the distance
		// between this and the server's current position is how much.
		//
		// Omitted where there is no such position. A physical slot has no
		// confirmed flush position at all, and a logical slot nothing has
		// consumed from yet has none either. The query used to COALESCE that
		// NULL to zero and the collector published it, so a physical slot
		// reported a consumer that had confirmed nothing, measured on a live
		// server as slot_confirmed_flush_lsn 0 with slot_type physical. The
		// NULL reaches the scan now and the series is left out, which is what
		// a measurement that does not apply looks like everywhere else here.
		if flushLSN.Valid {
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotCurrentFlushDesc,
				prometheus.GaugeValue, flushLSN.Float64, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}
		// Omitted where the server did not say. pg_replication_slots.active
		// is documented as always having a value, so this is the case that
		// should not arise rather than one seen on a server. It is written
		// this way because the alternative, a zero, is indistinguishable from
		// the server reporting an inactive slot, and an inactive slot is the
		// state an operator acts on.
		if isActive.Valid {
			isActiveValue := 0.0
			if isActive.Bool {
				isActiveValue = 1.0
			}
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotIsActiveDesc,
				prometheus.GaugeValue, isActiveValue, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}
	}
	return rows.Err()
}
