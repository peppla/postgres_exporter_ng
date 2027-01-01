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

// This collector had no test of any kind. pg_stat_subscription is empty
// unless the cluster has a subscription, and nothing in the suite created
// one, so the row loop, the labels and all five descriptors had never run.
//
// A stub row is what separates the two positions. On a real server
// received_lsn and latest_end_lsn are equal whenever the apply worker keeps
// up, so the integration test cannot tell them apart; here every value is
// distinct and a swap between any pair fails.

package collector

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

var statSubscriptionColumns = []string{
	"subid", "subname", "pid",
	"received_lsn_bytes", "latest_end_lsn_bytes",
	"last_msg_send_time_seconds", "last_msg_receipt_time_seconds", "latest_end_time_seconds",
}

// collectSubscription runs the collector over one row and returns what it
// emitted, by metric name.
func collectSubscription(t *testing.T, row []driver.Value) map[string]*dto.Metric {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("opening a stub connection: %s", err)
	}
	defer db.Close()

	mock.ExpectQuery(sanitizeQuery(statSubscriptionQuery)).WillReturnRows(
		sqlmock.NewRows(statSubscriptionColumns).AddRow(row...))

	ch := make(chan prometheus.Metric, 32)
	c := PGStatSubscriptionCollector{}
	if err := c.Update(context.Background(), &instance{db: db}, ch); err != nil {
		t.Fatalf("Update: %s", err)
	}
	close(ch)

	out := map[string]*dto.Metric{}
	for m := range ch {
		pb := &dto.Metric{}
		if err := m.Write(pb); err != nil {
			t.Fatalf("writing a metric: %s", err)
		}
		out[descName(m)] = pb
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled expectations: %s", err)
	}
	return out
}

// TestStatSubscriptionPublishesEveryColumnUnderItsOwnName pins each value to
// the descriptor it belongs to. Every number in the row differs from every
// other, so two columns read in the wrong order cannot both still match.
func TestStatSubscriptionPublishesEveryColumnUnderItsOwnName(t *testing.T) {
	got := collectSubscription(t, []driver.Value{
		int64(16417), "orders_sub", int64(226),
		int64(5000), int64(4000),
		1.5e9, 1.5e9 + 1, 1.5e9 + 2,
	})

	want := map[string]float64{
		"pg_stat_subscription_received_lsn_bytes":            5000,
		"pg_stat_subscription_latest_end_lsn_bytes":          4000,
		"pg_stat_subscription_last_msg_send_time_seconds":    1.5e9,
		"pg_stat_subscription_last_msg_receipt_time_seconds": 1.5e9 + 1,
		"pg_stat_subscription_latest_end_time_seconds":       1.5e9 + 2,
	}
	for name, v := range want {
		m, present := got[name]
		if !present {
			t.Errorf("%s was not published", name)
			continue
		}
		if m.GetGauge().GetValue() != v {
			t.Errorf("%s = %v, want %v", name, m.GetGauge().GetValue(), v)
		}
	}

	// Counted from the row above rather than written down, so a descriptor
	// added to the collector without a value here is a failure and not a
	// number that quietly went stale.
	if len(got) != len(want) {
		t.Errorf("the collector published %d metrics for one subscription, want %d: %v",
			len(got), len(want), publishedNames(got))
	}

	m, present := got["pg_stat_subscription_received_lsn_bytes"]
	if !present {
		t.Fatal("nothing was published, so there are no labels to check")
	}
	labels := map[string]string{}
	for _, l := range m.GetLabel() {
		labels[l.GetName()] = l.GetValue()
	}
	for name, want := range map[string]string{
		"subid": "16417", "subname": "orders_sub", "pid": "226",
	} {
		if labels[name] != want {
			t.Errorf("label %s = %q, want %q", name, labels[name], want)
		}
	}
}

// TestStatSubscriptionOmitsEverythingForAStoppedWorker covers a subscription
// that has been disabled.
//
// The row stays in the view with the pid, both positions and all three times
// NULL. Zero there would read as a subscription sitting at the start of the
// log having received nothing, which is a measurement, and a worker that is
// not running has not made one.
func TestStatSubscriptionOmitsEverythingForAStoppedWorker(t *testing.T) {
	got := collectSubscription(t, []driver.Value{
		int64(16417), "orders_sub", nil,
		nil, nil,
		nil, nil, nil,
	})

	if len(got) != 0 {
		t.Errorf("a disabled subscription published %d metrics, want none: %v", len(got), publishedNames(got))
	}
}

func publishedNames(got map[string]*dto.Metric) []string {
	out := make([]string, 0, len(got))
	for n := range got {
		out = append(out, n)
	}
	return out
}
