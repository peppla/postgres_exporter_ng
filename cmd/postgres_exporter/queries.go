// Copyright 2021 The Prometheus Authors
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

package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/blang/semver/v4"
	"github.com/go-kit/log/level"
	"gopkg.in/yaml.v2"

	"github.com/percona/postgres_exporter/distribution"
)

const (
	// '!' is a reserved character indicating that the query is not supported on Aurora and should be skipped for Aurora instances.
	notSupportedByAurora = "!"
)

// UserQuery represents a user defined query, including support for Aurora, if needed
type UserQuery struct {
	Query        string            `yaml:"query"`         // Standard query
	QueryAurora  string            `yaml:"query_aurora"`  // Aurora specific query
	Metrics      []Mapping         `yaml:"metrics"`       // Metrics to be collected
	Master       bool              `yaml:"master"`        // Querying only for master database
	Databases    queryDatabaseList `yaml:"databases"`     // Databases to run against; omitted means all
	CacheSeconds uint64            `yaml:"cache_seconds"` // Number of seconds to cache the namespace result metrics for.
	RunOnServer  string            `yaml:"runonserver"`   // Querying to run on which server version
}

// UserQueries represents a set of UserQuery objects
type UserQueries map[string]UserQuery

// OverrideQuery 's are run in-place of simple namespace look ups, and provide
// advanced functionality. But they have a tendency to postgres version specific.
// There aren't too many versions, so we simply store customized versions using
// the semver matching we do for columns.
type OverrideQuery struct {
	versionRange semver.Range
	query        string
}

// Overriding queries for namespaces above.
// TODO: validate this is a closed set in tests, and there are no overlaps
var queryOverrides = map[string][]OverrideQuery{
	"pg_lock_conflicts": {
		{
			semver.MustParseRange(">0.0.0"),
			`SELECT blockinga.pid AS blocking_pid, count(*) as count
			FROM pg_catalog.pg_locks blockedl
			JOIN pg_stat_activity blockeda ON blockedl.pid = blockeda.pid
			JOIN pg_catalog.pg_locks blockingl ON(blockingl.transactionid=blockedl.transactionid
			  AND blockedl.pid != blockingl.pid)
			JOIN pg_stat_activity blockinga ON blockingl.pid = blockinga.pid
			WHERE NOT blockedl.granted
			group by blocking_pid`,
		},
	},
	"pg_stat_replication": {
		{
			semver.MustParseRange(">=10.0.0"),
			`
			SELECT *,
				(case pg_is_in_recovery() when 't' then null else pg_current_wal_lsn() end) AS pg_current_wal_lsn,
				(case pg_is_in_recovery() when 't' then null else pg_wal_lsn_diff(pg_current_wal_lsn(), pg_lsn('0/0'))::float end) AS pg_current_wal_lsn_bytes,
				(case pg_is_in_recovery() when 't' then null else pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::float end) AS pg_wal_lsn_diff
			FROM pg_stat_replication
			`,
		},
		{
			semver.MustParseRange(">=9.2.0 <10.0.0"),
			`
			SELECT *,
				(case pg_is_in_recovery() when 't' then null else pg_current_xlog_location() end) AS pg_current_xlog_location,
				(case pg_is_in_recovery() when 't' then null else pg_xlog_location_diff(pg_current_xlog_location(), replay_location)::float end) AS pg_xlog_location_diff
			FROM pg_stat_replication
			`,
		},
		{
			semver.MustParseRange("<9.2.0"),
			`
			SELECT *,
				(case pg_is_in_recovery() when 't' then null else pg_current_xlog_location() end) AS pg_current_xlog_location
			FROM pg_stat_replication
			`,
		},
	},

	"pg_replication_slots": {
		{
			semver.MustParseRange(">=9.4.0 <10.0.0"),
			`
			SELECT slot_name, database, active, pg_xlog_location_diff(pg_current_xlog_location(), restart_lsn)
			FROM pg_replication_slots
                        WHERE pg_is_in_recovery() = False
			`,
		},
		{
			semver.MustParseRange(">=10.0.0"),
			`
			SELECT slot_name, database, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)
			FROM pg_replication_slots
                        WHERE pg_is_in_recovery() = False
			`,
		},
	},

	"pg_stat_archiver": {
		{
			semver.MustParseRange(">=9.4.0"),
			`
			SELECT *,
				extract(epoch from now() - last_archived_time) AS last_archive_age
			FROM pg_stat_archiver
			`,
		},
	},

	"pg_stat_activity": {
		// This query only works
		{
			semver.MustParseRange(">=9.2.0"),
			`
			SELECT
				pg_database.datname,
				tmp.state,
				tmp2.usename,
				tmp2.application_name,
				COALESCE(count,0) as count,
				COALESCE(max_tx_duration,0) as max_tx_duration,
				COALESCE(max_state_duration, 0) AS max_state_duration
			FROM
				(
				  VALUES ('active'),
				  		 ('idle'),
				  		 ('idle in transaction'),
				  		 ('idle in transaction (aborted)'),
				  		 ('fastpath function call'),
				  		 ('disabled')
				) AS tmp(state) CROSS JOIN pg_database
			LEFT JOIN
			(
				SELECT
					datname,
					state,
					usename,
					application_name,
					count(*) AS count,
					MAX(EXTRACT(EPOCH FROM now() - xact_start))::float AS max_tx_duration,
					MAX(EXTRACT(EPOCH FROM now() - state_change))::float AS max_state_duration
				FROM pg_stat_activity WHERE query not like 'autovacuum:%' GROUP BY datname,state,usename,application_name) AS tmp2
				ON tmp.state = tmp2.state AND pg_database.datname = tmp2.datname
			`,
		},
		{
			semver.MustParseRange("<9.2.0"),
			`
			SELECT
				datname,
				'unknown' AS state,
				usename,
				application_name,
				COALESCE(count(*),0) AS count,
				COALESCE(MAX(EXTRACT(EPOCH FROM now() - xact_start))::float,0) AS max_tx_duration,
				COALESCE(MAX(EXTRACT(EPOCH FROM now() - state_change))::float,0) AS max_state_duration
			FROM pg_stat_activity GROUP BY datname,usename,application_name
			`,
		},
	},
}

// Convert the query override file to the version-specific query override file
// for the exporter.
func makeQueryOverrideMap(pgVersion semver.Version, queryOverrides map[string][]OverrideQuery) map[string]string {
	resultMap := make(map[string]string)
	for name, overrideDef := range queryOverrides {
		// Find a matching semver. We make it an error to have overlapping
		// ranges at test-time, so only 1 should ever match.
		matched := false
		for _, queryDef := range overrideDef {
			if queryDef.versionRange(pgVersion) {
				resultMap[name] = queryDef.query
				matched = true
				break
			}
		}
		if !matched {
			level.Warn(logger).Log("msg", "No query matched override, disabling metric space", "name", name)
			resultMap[name] = ""
		}
	}

	return resultMap
}

func parseUserQueries(content []byte, dist string) (map[string]intermediateMetricMap, map[string]string, error) {
	var userQueries UserQueries

	err := yaml.Unmarshal(content, &userQueries)
	if err != nil {
		return nil, nil, err
	}
	if err := rejectNullDatabases(content); err != nil {
		return nil, nil, err
	}

	// Stores the loaded map representation
	metricMaps := make(map[string]intermediateMetricMap)
	newQueryOverrides := make(map[string]string)

	for metric, specs := range userQueries {
		level.Debug(logger).Log("msg", "New user metric namespace from YAML metric", "metric", metric, "cache_seconds", specs.CacheSeconds)

		// Query selection logic:
		// For Aurora: use query_aurora if defined and not empty, otherwise use query if defined and not empty.
		// If query_aurora is set to '!', skip this query for Aurora (not supported).
		// For standard (non-Aurora): always use query.
		switch dist {
		case distribution.Aurora:
			if specs.QueryAurora != "" {
				if specs.QueryAurora == notSupportedByAurora {
					continue
				}
				newQueryOverrides[metric] = specs.QueryAurora
			} else {
				newQueryOverrides[metric] = specs.Query
			}
		default:
			newQueryOverrides[metric] = specs.Query
		}

		metricMap, ok := metricMaps[metric]
		if !ok {
			// Namespace for metric not found - add it.
			newMetricMap := make(map[string]ColumnMapping)
			runOnServer, err := parseRunOnServer(specs.RunOnServer)
			if err != nil {
				return nil, nil, fmt.Errorf("query %q: %w", metric, err)
			}
			metricMap = intermediateMetricMap{
				columnMappings: newMetricMap,
				master:         specs.Master,
				databases:      specs.Databases,
				runOnServer:    runOnServer,
				runOnServerRaw: specs.RunOnServer,
				cacheSeconds:   specs.CacheSeconds,
			}
			metricMaps[metric] = metricMap
		}
		for _, metric := range specs.Metrics {
			for name, mappingOption := range metric {
				var columnMapping ColumnMapping
				tmpUsage, _ := stringToColumnUsage(mappingOption.Usage)
				columnMapping.usage = tmpUsage
				columnMapping.description = mappingOption.Description

				// TODO: we should support cu
				columnMapping.mapping = nil
				// Should we support this for users?
				columnMapping.supportedVersions = nil

				metricMap.columnMappings[name] = columnMapping
			}
		}
	}
	return metricMaps, newQueryOverrides, nil
}

// Add queries to the builtinMetricMaps and queryOverrides maps. Added queries do not
// respect version requirements, because it is assumed that the user knows
// what they are doing with their version of postgres.
//
// This function modifies metricMap and queryOverrideMap to contain the new
// queries.
// TODO: test code for all cu.
// TODO: the YAML this supports is "non-standard" - we should move away from it.
func addQueries(ctx context.Context, content []byte, pgVersion semver.Version, server *Server) error {
	dist, err := server.distributionOf(ctx)
	if err != nil {
		return err
	}
	metricMaps, newQueryOverrides, err := parseUserQueries(content, dist)
	if err != nil {
		return err
	}
	// Convert the loaded metric map into exporter representation
	partialExporterMap := makeDescMap(pgVersion, server.labels, metricMaps)

	// Merge the two maps (which are now quite flatteend)
	for k, v := range partialExporterMap {
		_, found := server.metricMap[k]
		if found {
			level.Debug(logger).Log("msg", "Overriding metric from user YAML file", "metric", k)
		} else {
			level.Debug(logger).Log("msg", "Adding new metric from user YAML file", "metric", k)
		}
		server.metricMap[k] = v
	}

	// Merge the query override map
	for k, v := range newQueryOverrides {
		_, found := server.queryOverrides[k]
		if found {
			level.Debug(logger).Log("msg", "Overriding query override from user YAML file", "query_override", k)
		} else {
			level.Debug(logger).Log("msg", "Adding new query override from user YAML file", "query_override", k)
		}
		server.queryOverrides[k] = v
	}
	return nil
}

// catalogDatabase is one row of the connectable-database catalog.
//
// current marks the database this connection is attached to. The query used to
// exclude it with datname != current_database(), which cost the caller the one
// name it could not get anywhere else: the configured database's own. Callers
// that need the set without it filter in Go, and callers that need to count or
// label the whole server no longer have to add one back and hope the addition
// matches what the server would have said.
type catalogDatabase struct {
	name    string
	current bool
	// eligible is whether this database is one the exporter may collect from:
	// it accepts connections, is not a template, and this role may connect.
	//
	// A column rather than a filter, so one read answers two questions. The
	// eligible set is what coverage has always counted, and the rows as a whole
	// are what the server contains, which is the only thing that can say a
	// database is gone rather than merely out of reach. Losing CONNECT looks
	// exactly like being dropped to a query that filters on it.
	eligible bool
}

// queryDatabases returns every database on the server that this role may
// connect to, templates excluded, including the one the connection is on.
//
// "Connectable" here is a catalog property, as the monitoring contract
// requires: datallowconn, not a template, and the role holding CONNECT. A
// database that fails to answer later is still part of this set, and is
// reported as a failure rather than removed from it.
func queryDatabases(ctx context.Context, server *Server) ([]catalogDatabase, error) {
	rows, err := server.db.QueryContext(ctx, "SELECT datname, datname = current_database() AS is_current, datallowconn AND NOT datistemplate AND has_database_privilege(current_user, datname, 'connect') AS eligible FROM pg_database")
	if err != nil {
		return nil, fmt.Errorf("Error retrieving databases: %v", err)
	}
	defer rows.Close() // nolint: errcheck

	var db catalogDatabase
	result := make([]catalogDatabase, 0)
	for rows.Next() {
		err = rows.Scan(&db.name, &db.current, &db.eligible)
		if err != nil {
			return nil, errors.New(fmt.Sprintln("Error retrieving rows:", err))
		}
		result = append(result, db)
	}
	// Next stops on failure exactly as it stops at the end of the rows, so
	// without this a partial catalog read returns a short database list and
	// the scrape treats the databases it never saw as absent rather than
	// unread. Wrapped, so a caller can tell a truncated read from a refused
	// query.
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error retrieving databases: %w", err)
	}

	return result, nil
}

// names returns the database names, dropping the one the connection is on.
// Discovery builds a DSN per database and already holds one for that database,
// so adding it again would either duplicate the seed or replace it with a
// re-serialised form of itself.
func otherThanCurrent(dbs []catalogDatabase) []string {
	out := make([]string, 0, len(dbs))
	for _, db := range dbs {
		if !db.current && db.eligible {
			out = append(out, db.name)
		}
	}
	return out
}

// eligible returns the databases the exporter may collect from, which is the
// set the predicate used to select in the query itself.
func eligible(dbs []catalogDatabase) []catalogDatabase {
	out := make([]catalogDatabase, 0, len(dbs))
	for _, db := range dbs {
		if db.eligible {
			out = append(out, db)
		}
	}
	return out
}

// inventory returns every database the server reported, eligible or not.
//
// This is what can authorise forgetting a database: a name absent from a
// complete read of pg_database is a database the server does not have. A name
// absent from the eligible set may simply have lost CONNECT, and treating the
// two alike would erase the history of a database that is still there.
//
// Nothing calls it yet. The read returns the rows it needs, so the bounded
// cleanup that will use it does not have to change the query or take a second
// snapshot of a server that has moved on in between.
//
//nolint:unused // the cleanup component this exists for is not written yet
func inventory(dbs []catalogDatabase) []string {
	out := make([]string, 0, len(dbs))
	for _, db := range dbs {
		out = append(out, db.name)
	}
	return out
}

// currentName returns the name of the database the connection is on, and
// whether the catalog reported one. It is absent only if the current database
// stopped being connectable while this connection was open, which is possible
// and must not be guessed at.
func currentName(dbs []catalogDatabase) (string, bool) {
	for _, db := range dbs {
		if db.current && db.eligible {
			return db.name, true
		}
	}
	return "", false
}

// parseRunOnServer turns a query's runonserver field into a version range.
//
// It is parsed once, when the file loads, so an unparseable range stops the
// file rather than producing a query that silently never matches. The field
// was previously parsed at execution with the error discarded, and the value
// it was compared against was never assigned, so the restriction did nothing
// at all.
func parseRunOnServer(raw string) (semver.Range, error) {
	if raw == "" {
		return nil, nil
	}
	r, err := semver.ParseRange(raw)
	if err != nil {
		return nil, fmt.Errorf("runonserver %q is not a version range: %w", raw, err)
	}
	return r, nil
}
