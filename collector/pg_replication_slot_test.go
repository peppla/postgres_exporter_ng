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
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/smartystreets/goconvey/convey"
)

func TestPgReplicationSlotCollectorActive(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}
	defer db.Close()

	inst := &instance{db: db}

	columns := []string{"database", "slot_name", "plugin", "slot_type", "retained_wal_bytes", "flush_backlog_bytes", "active"}
	rows := sqlmock.NewRows(columns).
		AddRow("testdb", "test_slot", "test_decoding", "logical", 100, 40, true)
	mock.ExpectQuery(sanitizeQuery(pgReplicationSlotQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationSlotCollector{}

		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGPostmasterCollector.Update: %s", err)
		}
	}()

	// Three, in emission order: the log the slot is holding, the log its
	// consumer has not confirmed, and whether anything is connected.
	expected := []MetricResult{
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 100, metricType: dto.MetricType_GAUGE},
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 40, metricType: dto.MetricType_GAUGE},
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 1, metricType: dto.MetricType_GAUGE},
	}

	convey.Convey("Metrics comparison", t, func() {
		for _, expect := range expected {
			m := readMetric(<-ch)
			convey.So(expect, convey.ShouldResemble, m)
		}
	})
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}
}

func TestPgReplicationSlotCollectorInActive(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}
	defer db.Close()

	inst := &instance{db: db}

	columns := []string{"database", "slot_name", "plugin", "slot_type", "retained_wal_bytes", "flush_backlog_bytes", "active"}
	rows := sqlmock.NewRows(columns).
		AddRow("testdb", "test_slot", "test_decoding", "logical", 200, 80, false)
	mock.ExpectQuery(sanitizeQuery(pgReplicationSlotQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationSlotCollector{}

		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGReplicationSlotCollector.Update: %s", err)
		}
	}()

	expected := []MetricResult{
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 200, metricType: dto.MetricType_GAUGE},
		// Published for an inactive slot too. That is the slot holding log
		// nothing will confirm, which is the case worth seeing.
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 80, metricType: dto.MetricType_GAUGE},
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 0, metricType: dto.MetricType_GAUGE},
	}

	convey.Convey("Metrics comparison", t, func() {
		for _, expect := range expected {
			m := readMetric(<-ch)
			convey.So(expect, convey.ShouldResemble, m)
		}
	})
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}

}

func TestPgReplicationSlotCollectorActiveNil(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}
	defer db.Close()

	inst := &instance{db: db}

	columns := []string{"database", "slot_name", "plugin", "slot_type", "retained_wal_bytes", "flush_backlog_bytes", "active"}
	rows := sqlmock.NewRows(columns).
		AddRow("testdb", "test_slot", "test_decoding", "logical", 200, 80, nil)
	mock.ExpectQuery(sanitizeQuery(pgReplicationSlotQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationSlotCollector{}

		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGReplicationSlotCollector.Update: %s", err)
		}
	}()

	// Two, not three. A NULL active used to be published as 0, which is the
	// value the server sends for a slot it knows to be inactive, so the two
	// answers were the same series with the same number. The sample is left
	// out instead.
	expected := []MetricResult{
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 200, metricType: dto.MetricType_GAUGE},
		{labels: labelMap{"datname": "testdb", "slot_name": "test_slot", "plugin": "test_decoding", "slot_type": "logical"}, value: 80, metricType: dto.MetricType_GAUGE},
	}

	convey.Convey("Metrics comparison", t, func() {
		for _, expect := range expected {
			m := readMetric(<-ch)
			convey.So(expect, convey.ShouldResemble, m)
		}
	})
	if extra, open := <-ch; open {
		t.Errorf("a NULL active published %s, want the sample left out", extra.Desc())
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}
}

func TestPgReplicationSlotCollectorTestNilValues(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}
	defer db.Close()

	inst := &instance{db: db}

	columns := []string{"database", "slot_name", "plugin", "slot_type", "retained_wal_bytes", "flush_backlog_bytes", "active"}
	rows := sqlmock.NewRows(columns).
		AddRow(nil, nil, nil, nil, nil, nil, true)
	mock.ExpectQuery(sanitizeQuery(pgReplicationSlotQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationSlotCollector{}

		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGReplicationSlotCollector.Update: %s", err)
		}
	}()

	// One, not three. Both distances are NULL in this row, and a distance
	// that does not exist is left out rather than published as zero, because
	// zero is a real distance and means the slot is holding nothing. A NULL
	// here is what a standby in archive recovery produces, having received
	// nothing to measure from. What remains is whether the slot is active,
	// which the server did answer.
	expected := []MetricResult{
		{labels: labelMap{"datname": "", "slot_name": "unknown", "plugin": "", "slot_type": "unknown"}, value: 1, metricType: dto.MetricType_GAUGE},
	}

	convey.Convey("Metrics comparison", t, func() {
		for _, expect := range expected {
			m := readMetric(<-ch)
			convey.So(expect, convey.ShouldResemble, m)
		}
	})
	if extra, open := <-ch; open {
		t.Errorf("a row of NULLs published a further metric: %s", extra.Desc())
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}
}

// TestReplicationSlotConfirmedFlushAppliesOnlyWhereItExists covers the four
// slot shapes an operator actually has.
//
// A physical slot has no confirmed flush position: the column is NULL whether
// the slot is active or not. A logical slot has one once something has
// consumed from it, and an inactive logical slot keeps the last one it
// confirmed, which is the case an operator watching retention cares about.
//
// The query used to COALESCE that NULL to zero, so a physical slot reported a
// consumer that had confirmed nothing. Zero is a real position, the start of
// the log, so there was nothing in the output to tell the two apart.
func TestReplicationSlotFlushBacklogAppliesOnlyWhereItExists(t *testing.T) {
	const flushMetric = "pg_replication_slots_flush_backlog_bytes"
	const retainedMetric = "pg_replication_slots_retained_wal_bytes"

	for _, tc := range []struct {
		name          string
		slotType      string
		database      interface{}
		plugin        interface{}
		active        bool
		backlog       interface{}
		retained      interface{}
		wantConfirmed bool
	}{
		{"an active physical slot", "physical", nil, nil, true, nil, int64(5000), false},
		{"an inactive physical slot", "physical", nil, nil, false, nil, int64(5000), false},
		{"an active logical slot", "logical", "testdb", "pgoutput", true, int64(6000), int64(5000), true},
		{"an inactive logical slot", "logical", "testdb", "pgoutput", false, int64(6000), int64(5000), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("opening a stub connection: %s", err)
			}
			defer db.Close()

			columns := []string{"database", "slot_name", "plugin", "slot_type", "retained_wal_bytes", "flush_backlog_bytes", "active"}
			mock.ExpectQuery(sanitizeQuery(pgReplicationSlotQuery)).WillReturnRows(
				sqlmock.NewRows(columns).AddRow(
					tc.database, "a_slot", tc.plugin, tc.slotType, tc.retained, tc.backlog, tc.active))

			ch := make(chan prometheus.Metric, 16)
			c := PGReplicationSlotCollector{}
			if err := c.Update(context.Background(), &instance{db: db}, ch); err != nil {
				t.Fatalf("the collector failed: %s", err)
			}
			close(ch)

			published := map[string]MetricResult{}
			for m := range ch {
				published[descName(m)] = readMetric(m)
			}

			got, ok := published[flushMetric]
			if ok != tc.wantConfirmed {
				t.Errorf("flush backlog published=%v, want %v", ok, tc.wantConfirmed)
			}
			if ok && tc.wantConfirmed && got.value != 6000 {
				t.Errorf("flush backlog is %v, want 6000", got.value)
			}
			// The retained figure is published for every shape, because it is
			// what the slot holds and it exists for all of them.
			wantDatname, wantPlugin := "", ""
			if tc.slotType == "logical" {
				wantDatname, wantPlugin = "testdb", "pgoutput"
			}
			for name, m := range published {
				if got := m.labels["datname"]; got != wantDatname {
					t.Errorf("%s has datname %q, want %q. A physical slot belongs to no database, and empty is how Prometheus says a label does not apply", name, got, wantDatname)
				}
				if got := m.labels["plugin"]; got != wantPlugin {
					t.Errorf("%s has plugin %q, want %q. A physical slot runs no output plugin, and unknown would claim the exporter failed to read one", name, got, wantPlugin)
				}
			}

			retained, ok := published[retainedMetric]
			if !ok {
				t.Fatalf("%s is missing", retainedMetric)
			}
			if retained.value != 5000 {
				t.Errorf("retained log is %v, want 5000", retained.value)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("there were unfulfilled expectations: %s", err)
			}
		})
	}
}
