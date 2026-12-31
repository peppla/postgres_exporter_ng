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

const replicationSlotSubsystem = "replication_slots"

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
	// Distances, not positions. Pep, 2026-12-12: the exporter does not keep
	// absolute log positions to derive rates, it publishes the byte distance,
	// computed in SQL. PR #59 applied that to the WAL receiver and removed
	// three absolute positions there. This collector was not touched and kept
	// three of its own, which is what this change puts right.
	//
	// The reason is not tidiness. An absolute log position is a byte offset
	// from the start of the log, and once a server has written 2^53 bytes of
	// it, float64 cannot represent every byte. Subtracting two such positions
	// to get a distance then loses bytes, measured on 19 as a true 255 byte
	// gap reading 256 at 8 PB of lifetime log and 0 at 2 EB. PostgreSQL
	// subtracts pg_lsn values in exact arithmetic and the small result
	// converts to float64 without loss, so computing the distance in SQL has
	// no such limit at any log position.
	pgReplicationSlotRetainedWalDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"retained_wal_bytes",
		),
		"Write-ahead log this slot is holding, the distance from the server's current position back to the oldest position the slot still needs. This is the number that grows without limit when a slot is forgotten",
		[]string{"datname", "slot_name", "plugin", "slot_type"}, nil,
	)
	pgReplicationSlotFlushBacklogDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"flush_backlog_bytes",
		),
		"Write-ahead log the consumer has not confirmed flushing, the distance from the server's current position back to the last position it confirmed. Absent for a slot that has confirmed nothing, which is every physical slot",
		[]string{"datname", "slot_name", "plugin", "slot_type"}, nil,
	)
	pgReplicationSlotIsActiveDesc = prometheus.NewDesc(
		prometheus.BuildFQName(
			namespace,
			replicationSlotSubsystem,
			"active",
		),
		"Whether a consumer is connected to the slot right now. An inactive slot still holds write-ahead log, which is the case to act on",
		[]string{"datname", "slot_name", "plugin", "slot_type"}, nil,
	)

	// The reference position is the server's own: what it has written on a
	// primary, what it has received on a standby. A standby in archive
	// recovery receives nothing, so pg_last_wal_receive_lsn() is NULL there
	// and both distances come out NULL and are left out, rather than being
	// published as a zero that would read as a slot holding nothing.
	pgReplicationSlotQuery = `SELECT
		database,
		slot_name,
		plugin,
		slot_type,
		CASE WHEN pg_is_in_recovery() THEN
		    pg_last_wal_receive_lsn()
		ELSE
		    pg_current_wal_lsn()
		END - restart_lsn AS retained_wal_bytes,
		CASE WHEN pg_is_in_recovery() THEN
		    pg_last_wal_receive_lsn()
		ELSE
		    pg_current_wal_lsn()
		END - confirmed_flush_lsn AS flush_backlog_bytes,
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
		var database sql.NullString
		var slotName sql.NullString
		var plugin sql.NullString
		var slotType sql.NullString
		var retainedWal sql.NullFloat64
		var flushBacklog sql.NullFloat64
		var isActive sql.NullBool
		if err := rows.Scan(&database, &slotName, &plugin, &slotType, &retainedWal, &flushBacklog, &isActive); err != nil {
			return err
		}

		slotNameLabel := "unknown"
		if slotName.Valid {
			slotNameLabel = slotName.String
		}
		slotTypeLabel := "unknown"
		if slotType.Valid {
			slotTypeLabel = slotType.String
		}

		// Empty rather than "unknown" on both of these, because a physical
		// slot has no output plugin and belongs to no database, and that is
		// known rather than unknown. Prometheus treats an empty label value
		// as the label being absent, which is what "this does not apply"
		// should look like. "unknown" told an operator the exporter had
		// failed to read something when there was nothing there to read.
		//
		// This also puts the plugin label back to the value the retired
		// query file published. docs/breaking-changes.md recorded the move to
		// "unknown" as a series identity change on every physical slot on
		// every cluster, so this undoes that rather than making a new one.
		//
		// slot_name and slot_type keep "unknown" above. Neither column is
		// nullable, so neither substitution can fire, and they are left as
		// they are rather than churned.
		pluginLabel := ""
		if plugin.Valid {
			pluginLabel = plugin.String
		}
		datnameLabel := ""
		if database.Valid {
			datnameLabel = database.String
		}

		// Published whether or not the slot is active. An inactive slot is
		// exactly the case where this matters: its consumer has gone away and
		// it is still holding log that nothing will ever confirm, so this is
		// the number that grows without limit until somebody drops the slot.
		//
		// Omitted where the server has no reference position. On a standby in
		// archive recovery pg_last_wal_receive_lsn() is NULL, because nothing
		// is being received, so the distance is unknown rather than zero.
		if retainedWal.Valid {
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotRetainedWalDesc,
				prometheus.GaugeValue, retainedWal.Float64, datnameLabel, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}

		// Omitted where there is nothing to measure from. A physical slot has
		// no confirmed flush position at all, and a logical slot nothing has
		// consumed from yet has none either, so the subtraction is NULL and
		// the series is left out. The query used to COALESCE that NULL to
		// zero, which reported a consumer that had confirmed nothing as one
		// that had confirmed everything.
		if flushBacklog.Valid {
			ch <- prometheus.MustNewConstMetric(
				pgReplicationSlotFlushBacklogDesc,
				prometheus.GaugeValue, flushBacklog.Float64, datnameLabel, slotNameLabel, pluginLabel, slotTypeLabel,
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
				prometheus.GaugeValue, isActiveValue, datnameLabel, slotNameLabel, pluginLabel, slotTypeLabel,
			)
		}
	}
	return rows.Err()
}
