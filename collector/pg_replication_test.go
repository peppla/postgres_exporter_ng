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

func TestPgReplicationCollector(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}

	// A standard server, stubbed because this collector asks before it
	// measures. An unseen host so the answer is not served from the cache
	// another test filled in.
	mock.ExpectQuery("aurora_version").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	defer db.Close()

	inst := &instance{db: db, dsn: unseenHost("replication")}

	columns := []string{"lag", "is_replica"}
	rows := sqlmock.NewRows(columns).
		AddRow(1000, 1)
	mock.ExpectQuery(sanitizeQuery(pgReplicationQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationCollector{}

		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGReplicationCollector.Update: %s", err)
		}
	}()

	expected := []MetricResult{
		{labels: labelMap{}, value: 1000, metricType: dto.MetricType_GAUGE},
		{labels: labelMap{}, value: 1, metricType: dto.MetricType_GAUGE},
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

// A standby that has replayed no transaction has no lag to report. The
// collector published zero there, which reads as fully caught up, because
// GREATEST(0, now() - NULL) is 0 rather than NULL. The query answers NULL now
// and the sample is left out, while is_replica still says what the server is.
func TestAStandbyWithNoReplayTimeLeavesTheLagOut(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("Error opening a stub db connection: %s", err)
	}
	defer db.Close()

	mock.ExpectQuery("aurora_version").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	inst := &instance{db: db, dsn: unseenHost("replication-absent-lag")}

	mock.ExpectQuery(sanitizeQuery(pgReplicationQuery)).
		WillReturnRows(sqlmock.NewRows([]string{"lag", "is_replica"}).AddRow(nil, 1))

	ch := make(chan prometheus.Metric)
	go func() {
		defer close(ch)
		c := PGReplicationCollector{}
		if err := c.Update(context.Background(), inst, ch); err != nil {
			t.Errorf("Error calling PGReplicationCollector.Update: %s", err)
		}
	}()

	var published []string
	var isReplica float64
	for m := range ch {
		published = append(published, descName(m))
		isReplica = readMetric(m).value
	}

	if len(published) != 1 || published[0] != "pg_replication_is_replica" {
		t.Errorf("a NULL lag published %v, want pg_replication_is_replica alone", published)
	}
	if isReplica != 1 {
		t.Errorf("is_replica is %v, want 1", isReplica)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}
}
