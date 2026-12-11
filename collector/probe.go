// Copyright 2022 The Prometheus Authors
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
	"sync"
	"sync/atomic"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

type ProbeCollector struct {
	registry   *prometheus.Registry
	collectors map[string]Collector
	logger     log.Logger
	instance   *instance
	connSema   *semaphore.Weighted
	ctx        context.Context

	// reached records that a connection to the probed server was opened. One
	// of these is built per request, so it answers for the request.
	//
	// Not a pointer, unlike the collector engine's. This struct is only ever
	// used through the pointer its constructor returns, so there is no copy
	// of it for an atomic to be unsafe in.
	reached atomic.Bool
}

// ReachedServer says whether this collector opened a connection to the server
// it was asked to probe.
//
// A probe of a server that does not answer is still a successful probe and
// still reports the target as down, so the response says nothing about this.
// What it decides is whether the request learned anything worth remembering
// about the target it named.
func (pc *ProbeCollector) ReachedServer() bool {
	return pc.reached.Load()
}

// NewProbeCollector builds the collector behind the probe endpoint.
//
// connectionString is taken rather than a config.DSN because the caller has
// already applied the connection limits to it. Rebuilding the string here
// from the DSN threw those away, so the probe's own connection had no bound
// on how long it could spend being established while the rest of the request
// was budgeted.
func NewProbeCollector(ctx context.Context, logger log.Logger, excludeDatabases []string, registry *prometheus.Registry, connectionString string, connSema *semaphore.Weighted) (*ProbeCollector, error) {
	collectors := make(map[string]Collector)
	initiatedCollectorsMtx.Lock()
	defer initiatedCollectorsMtx.Unlock()
	for key, enabled := range collectorState {
		// TODO: Handle filters
		// if !*enabled || (len(f) > 0 && !f[key]) {
		// 	continue
		// }
		if !*enabled {
			continue
		}
		if collector, ok := initiatedCollectors[key]; ok {
			collectors[key] = collector
		} else {
			collector, err := factories[key](
				collectorConfig{
					logger:           log.With(logger, "collector", key),
					excludeDatabases: excludeDatabases,
				})
			if err != nil {
				return nil, err
			}
			collectors[key] = collector
			initiatedCollectors[key] = collector
		}
	}

	instance, err := newInstance(connectionString)
	if err != nil {
		return nil, err
	}

	return &ProbeCollector{
		registry:   registry,
		collectors: collectors,
		logger:     logger,
		instance:   instance,
		connSema:   connSema,
		ctx:        ctx,
	}, nil
}

func (pc *ProbeCollector) Describe(ch chan<- *prometheus.Desc) {
}

func (pc *ProbeCollector) Collect(ch chan<- prometheus.Metric) {
	if err := pc.connSema.Acquire(pc.ctx, 1); err != nil {
		level.Warn(pc.logger).Log("msg", "Failed to acquire semaphore", "err", err)
		return
	}
	defer pc.connSema.Release(1)

	// Set up the database connection for the collector.
	err := pc.instance.setup(pc.ctx)
	if err != nil {
		level.Error(pc.logger).Log("msg", "Error opening connection to database", "err", err)
		return
	}
	// The server answered. A collector that fails after this is an ordinary
	// failure on a server we reached, which is not the case this records.
	pc.reached.Store(true)
	defer pc.instance.Close()

	wg := sync.WaitGroup{}
	wg.Add(len(pc.collectors))
	for name, c := range pc.collectors {
		go func(name string, c Collector) {
			execute(pc.ctx, name, c, pc.instance, ch, pc.logger, "")
			wg.Done()
		}(name, c)
	}
	wg.Wait()
}

func (pc *ProbeCollector) Close() error {
	return pc.instance.Close()
}
