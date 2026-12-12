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
	"github.com/percona/postgres_exporter/distribution"
	"github.com/prometheus/client_golang/prometheus"
)

func init() {
	registerCollector(statWalReceiverSubsystem, defaultEnabled, scopeCluster, NewPGStatWalReceiverCollector)
}

type PGStatWalReceiverCollector struct {
	log log.Logger
}

const statWalReceiverSubsystem = "stat_wal_receiver"

func NewPGStatWalReceiverCollector(config collectorConfig) (Collector, error) {
	return &PGStatWalReceiverCollector{log: config.logger}, nil
}

var (
	labelCats                      = []string{"upstream_host", "slot_name", "status"}
	statWalReceiverReceiveStartLsn = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "receive_start_lsn"),
		"First write-ahead log location used when WAL receiver is started represented as a decimal",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverReceiveStartTli = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "receive_start_tli"),
		"First timeline number used when WAL receiver is started",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverFlushedLSN = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "flushed_lsn"),
		"Last write-ahead log location already received and flushed to disk, the initial value of this field being the first log location used when WAL receiver is started represented as a decimal",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverReceivedTli = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "received_tli"),
		"Timeline number of last write-ahead log location received and flushed to disk",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverLastMsgSendTime = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "last_msg_send_time"),
		"Send time of last message received from origin WAL sender",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverLastMsgReceiptTime = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "last_msg_receipt_time"),
		"Send time of last message received from origin WAL sender",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverLatestEndLsn = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "latest_end_lsn"),
		"Last write-ahead log location reported to origin WAL sender as integer",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverLatestEndTime = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "latest_end_time"),
		"Time of last write-ahead log location reported to origin WAL sender",
		labelCats,
		prometheus.Labels{},
	)
	statWalReceiverUpstreamNode = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "upstream_node"),
		"Node ID of the upstream node",
		labelCats,
		prometheus.Labels{},
	)
	// The distance the standby still has to replay, computed by the server
	// from two positions it holds at one instant, rather than left to a
	// subtraction across two scrapes of two exporters.
	//
	// It is absent, not zero, whenever pg_stat_wal_receiver has no row. That
	// covers a primary, a promoted standby, and a standby recovering from
	// archives with no streaming connection. Measured in
	// notes/evidence/backlog-expression-edge-cases: a promoted server freezes
	// pg_last_wal_receive_lsn and pg_last_wal_replay_lsn at the values they
	// held when recovery ended, and archive recovery returns NULL from the
	// first while still reporting that it is in recovery. Publishing a zero
	// in either case would report a healthy standby that is not there.
	//
	// The CASE around the clamp is load bearing for the same reason, and the
	// clamp alone was not. GREATEST ignores NULL arguments rather than
	// returning NULL, so GREATEST(0, flushed_lsn - NULL) is 0, not NULL. A
	// receiver row whose replay position is unknown would have published a
	// backlog of zero, which is the exact false reading the rest of this
	// collector avoids. TestWalReceiverBacklogIsNullWhenReplayPositionIsNull
	// evaluates the shipped expression against a server to hold that.
	statWalReceiverReplayBacklog = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, statWalReceiverSubsystem, "replay_backlog_bytes"),
		"Write-ahead log this standby has received and flushed to disk and not yet replayed, in bytes. Absent when there is no active WAL receiver.",
		labelCats,
		prometheus.Labels{},
	)

	// flushed_lsn sits between receive_start_tli and received_tli, matching
	// where rows.Scan binds it in Update. It used to sit one column earlier,
	// so flushed_lsn was scanned into receive_start_tli and receive_start_tli
	// into flushed_lsn. Each metric carried the other's value: a timeline
	// number reported as a log position and a log position reported as a
	// timeline.
	//
	// The unit tests could not see it. They build their fixture columns in the
	// order Update scans, and sqlmock hands those back as given without
	// parsing the SQL, so the fixture agreed with the code and both differed
	// from the server. TestWalReceiverQueryMatchesScanOrder asks a real server
	// for the column order instead.
	//
	// The column is selected unconditionally. An information_schema probe used
	// to run before this query on every scrape to decide whether to ask for
	// it. Every version this exporter supports has the column, so the probe
	// spent a round trip per scrape to return the same answer every time, and
	// the branch it fed had one reachable side.
	// TestWalReceiverViewHasFlushedLSN holds that premise against a real
	// server, so a version that ever drops the column fails a test rather than
	// silently losing the metric.
	pgStatWalReceiverQuery = `
	SELECT
		trim(both '''' from substring(conninfo from 'host=([^ ]*)')) as upstream_host,
		slot_name,
		status,
		(receive_start_lsn- '0/0') % (2^52)::bigint as receive_start_lsn,
		receive_start_tli,
		(flushed_lsn - '0/0') % (2^52)::bigint as flushed_lsn,
		received_tli,
		extract(epoch from last_msg_send_time) as last_msg_send_time,
		extract(epoch from last_msg_receipt_time) as last_msg_receipt_time,
		(latest_end_lsn - '0/0') % (2^52)::bigint as latest_end_lsn,
		extract(epoch from latest_end_time) as latest_end_time,
		substring(slot_name from 'repmgr_slot_([0-9]*)') as upstream_node,
		CASE
			WHEN pg_last_wal_replay_lsn() IS NULL THEN NULL
			ELSE GREATEST(0, flushed_lsn - pg_last_wal_replay_lsn())::float8
		END as replay_backlog_bytes
	FROM pg_catalog.pg_stat_wal_receiver
	`
)

func (c *PGStatWalReceiverCollector) Update(ctx context.Context, instance *instance, ch chan<- prometheus.Metric) error {
	db := instance.getDB()
	// Aurora does not have pg_stat_get_wal_receiver. A detection that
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

	rows, err := db.QueryContext(ctx, pgStatWalReceiverQuery)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var upstreamHost, slotName, status sql.NullString
		var receiveStartLsn, receiveStartTli, flushedLsn, receivedTli, latestEndLsn, upstreamNode sql.NullInt64
		var lastMsgSendTime, lastMsgReceiptTime, latestEndTime, replayBacklog sql.NullFloat64

		if err := rows.Scan(&upstreamHost, &slotName, &status, &receiveStartLsn, &receiveStartTli, &flushedLsn, &receivedTli, &lastMsgSendTime, &lastMsgReceiptTime, &latestEndLsn, &latestEndTime, &upstreamNode, &replayBacklog); err != nil {
			return err
		}
		// A label the server did not report is published empty, which
		// Prometheus reads as absent. It used to skip the row: an ordinary
		// standby streaming without a replication slot reports slot_name
		// NULL, and the collector published nothing at all for it. There is
		// at most one receiver per standby, so an empty label cannot collide
		// with another row.
		labels := []string{upstreamHost.String, slotName.String, status.String}

		// Each measurement is published when the server reported it and
		// omitted when it did not, rather than one NULL column costing all of
		// them. upstream_node is the clearest case: it is parsed out of the
		// slot name with a repmgr pattern, so every slot name that is not
		// repmgr_slot_<n>, and every standby with no slot, left it NULL and
		// lost the receiver's positions, timelines and message times with it.
		// One shape, with the descriptor and its value type at the call, so
		// that the catalogue's extractor can still see what each descriptor is
		// emitted as. Closures it does not know about leave a descriptor with
		// no value type, which drops it out of every check that reads the
		// inventory.
		emit := func(desc *prometheus.Desc, vtype prometheus.ValueType, value float64, present bool) {
			if present {
				ch <- prometheus.MustNewConstMetric(desc, vtype, value, labels...)
			}
		}

		emit(statWalReceiverReceiveStartLsn, prometheus.CounterValue,
			float64(receiveStartLsn.Int64), receiveStartLsn.Valid)
		emit(statWalReceiverReceiveStartTli, prometheus.GaugeValue,
			float64(receiveStartTli.Int64), receiveStartTli.Valid)
		emit(statWalReceiverFlushedLSN, prometheus.CounterValue,
			float64(flushedLsn.Int64), flushedLsn.Valid)
		emit(statWalReceiverReceivedTli, prometheus.GaugeValue,
			float64(receivedTli.Int64), receivedTli.Valid)
		emit(statWalReceiverLastMsgSendTime, prometheus.CounterValue,
			lastMsgSendTime.Float64, lastMsgSendTime.Valid)
		emit(statWalReceiverLastMsgReceiptTime, prometheus.CounterValue,
			lastMsgReceiptTime.Float64, lastMsgReceiptTime.Valid)
		emit(statWalReceiverLatestEndLsn, prometheus.CounterValue,
			float64(latestEndLsn.Int64), latestEndLsn.Valid)
		emit(statWalReceiverLatestEndTime, prometheus.CounterValue,
			latestEndTime.Float64, latestEndTime.Valid)
		emit(statWalReceiverUpstreamNode, prometheus.GaugeValue,
			float64(upstreamNode.Int64), upstreamNode.Valid)
		emit(statWalReceiverReplayBacklog, prometheus.GaugeValue,
			replayBacklog.Float64, replayBacklog.Valid)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return nil
}
