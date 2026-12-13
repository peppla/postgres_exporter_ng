// Copyright 2026 The Prometheus Authors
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
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// TestAFailedDistributionReadIsReportedNotSkipped covers the two collectors
// that skip Aurora.
//
// Skipping is a claim about the server: this one does not have what the
// collector reads. A detection that failed establishes nothing, so a collector
// that skips on it reports a clean scrape for a server it never asked about,
// and one that runs anyway sends Aurora a query it does not have. Reporting
// the failure is the only answer that matches what is known.
func TestAFailedDistributionReadIsReportedNotSkipped(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func() Collector
	}{
		{"replication", factory(NewPGReplicationCollector)},
		{"walreceiver", factory(NewPGStatWalReceiverCollector)},
		// Its guard runs the other way round, skipping everything that is
		// not Aurora, and a failed read is still not an answer either way.
		{"aurora_replication", factory(NewPGAuroraReplicationCollector)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("opening a stub connection: %s", err)
			}
			defer db.Close()

			detectionFailed := errors.New("permission denied for function to_regproc")
			mock.ExpectQuery("aurora_version").WillReturnError(detectionFailed)

			ch, wait := drainMetrics()
			inst := &instance{db: db, dsn: unseenHost("guard-" + tc.name)}
			err = tc.build().Update(context.Background(), inst, ch)
			wait()

			if err == nil {
				t.Fatal("a collector that could not read the distribution reported a clean scrape")
			}
			if !errors.Is(err, detectionFailed) {
				t.Errorf("the reported error does not carry what went wrong: %v", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("the collector did not ask: %s", err)
			}
		})
	}
}

// TestAConfirmedAuroraReportsUnsupported is the control. Without it, a
// collector that reported a plain error on every distribution read would pass
// the case above while losing the distinction the guards exist for.
//
// Confirmed Aurora is not a failure and not a success. It is a server that
// does not have what this collector reads, which is what it now says.
func TestAConfirmedAuroraReportsUnsupported(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func() Collector
	}{
		{"replication", factory(NewPGReplicationCollector)},
		{"walreceiver", factory(NewPGStatWalReceiverCollector)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("opening a stub connection: %s", err)
			}
			defer db.Close()

			mock.ExpectQuery("aurora_version").
				WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

			ch, wait := drainMetrics()
			inst := &instance{db: db, dsn: unseenHost("aurora-" + tc.name)}
			err = tc.build().Update(context.Background(), inst, ch)
			wait()

			reason, ok := unsupportedReason(err)
			if !ok {
				t.Fatalf("a confirmed Aurora server came to %v, want an unsupported result", err)
			}
			if reason != UnsupportedDistribution {
				t.Errorf("the reason is %q, want %q", reason, UnsupportedDistribution)
			}
			// No further expectation: a collector that ran its own queries
			// anyway would fail here on a query with nothing standing ready.
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("%s", err)
			}
		})
	}
}
