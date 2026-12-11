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
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

// unreachable is an address on the loopback interface at a port nothing
// listens on, so a connection to it is refused at once.
const unreachable = "postgresql://u:p@127.0.0.1:1/app?sslmode=disable"

// TestTheProbeCollectorHasNotReachedAServerItCannotConnectTo is what the
// probe endpoint asks before deciding whether the request left anything worth
// keeping.
//
// A probe of a server that is down is still a probe that worked, so the
// response says nothing about this. The flag is the only thing that does.
func TestTheProbeCollectorHasNotReachedAServerItCannotConnectTo(t *testing.T) {
	registry := prometheus.NewRegistry()
	pc, err := NewProbeCollector(context.Background(), log.NewNopLogger(), nil, registry,
		unreachable, semaphore.NewWeighted(2))
	if err != nil {
		t.Fatalf("building the probe collector: %s", err)
	}
	defer pc.Close()

	if pc.ReachedServer() {
		t.Error("a probe collector that has not run yet reports it reached a server")
	}

	ch := make(chan prometheus.Metric, 64)
	go func() {
		pc.Collect(ch)
		close(ch)
	}()
	for range ch {
	}

	if pc.ReachedServer() {
		t.Error("the probe collector reports it reached a server at an address nothing answers on")
	}
}

// TestTheCollectorEngineHasNotReachedAServerItCannotConnectTo is the same for
// the engine that owns the profile slot on the collection endpoint.
func TestTheCollectorEngineHasNotReachedAServerItCannotConnectTo(t *testing.T) {
	pe, err := NewPostgresCollector(log.NewNopLogger(), nil, unreachable, nil,
		WithContext(context.Background()),
		WithConnectionsSemaphore(semaphore.NewWeighted(2), 2),
	)
	if err != nil {
		t.Fatalf("building the collector engine: %s", err)
	}

	if pe.ReachedServer() {
		t.Error("an engine that has not run yet reports it reached a server")
	}

	ch := make(chan prometheus.Metric, 256)
	go func() {
		pe.Collect(ch)
		close(ch)
	}()
	for range ch {
	}

	if pe.ReachedServer() {
		t.Error("the engine reports it reached a server at an address nothing answers on")
	}
}
