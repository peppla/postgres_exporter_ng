// Copyright (C) 2023 Percona LLC
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

package distribution

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	"github.com/lib/pq"
)

const (
	Standard = "standard"
	Aurora   = "aurora"
)

// cache stores detection results keyed by host:port. If a host:port is not found in
// the cache, we query the database to determine if it is an Aurora instance.
var (
	cache = make(map[string]string)
	mtx   sync.Mutex
)

// Get reports which PostgreSQL distribution a server is, caching the answer
// per host and port.
//
// ctx bounds the detection query. It runs inside a scrape's budget, before any
// collector does its work, so without one a slow server held the whole request
// open past its deadline at a phase nothing was watching.
// Get says which distribution this server is, or why it could not be found
// out.
//
// One package-wide lock is held across the query, so a cold lookup on one
// server delays a cold lookup on every other one, whatever their own deadlines
// say. That predates the error handling below and is assessed separately.
//
// A failed detection is an error and is not an answer. It used to fall through
// to Standard and be cached, so one read that failed classified the server for
// the life of the process: an Aurora server stayed standard, the guards that
// skip it never fired, and the collectors went on running queries it does not
// have. Nothing is cached unless the server answered.
func Get(ctx context.Context, dsn string, db *sql.DB) (string, error) {
	fingerprint, err := parseFingerprint(dsn)
	if err != nil {
		fingerprint = dsn
	}

	mtx.Lock()
	defer mtx.Unlock()

	if cached, ok := cache[fingerprint]; ok {
		return cached, nil
	}

	// Detect Aurora by checking if aurora_version function exists.
	row := db.QueryRowContext(ctx, "SELECT to_regproc('aurora_version') IS NOT NULL;")
	var detected bool
	if err := row.Scan(&detected); err != nil {
		return "", fmt.Errorf("reading which distribution %s is: %w", fingerprint, err)
	}

	found := Standard
	if detected {
		found = Aurora
	}
	cache[fingerprint] = found
	return found, nil
}

// IsAurora says whether this server is Aurora, and whether that is known.
//
// A caller that cannot find out must not treat the answer as either one. A
// collector skipping Aurora has to report the failed detection rather than
// skip, and a caller choosing a query variant has to report it rather than
// quietly take the standard one.
func IsAurora(ctx context.Context, dsn string, db *sql.DB) (bool, error) {
	found, err := Get(ctx, dsn, db)
	if err != nil {
		return false, err
	}
	return found == Aurora, nil
}

func parseFingerprint(dsn string) (string, error) {
	cfg, err := pq.NewConfig(dsn)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%s:%d", cfg.Host, cfg.Port), nil
}
