## [Unreleased]

* [CHANGE] `queries-mr.yaml` no longer ships. It published three metrics.
  `pg_postmaster_start_time_seconds` and `pg_database_size_bytes` are
  published by the `postmaster` and `database` collectors under the same
  names, so what goes is the second copy, which was the one carrying a
  `server` label. `pg_replication_lag` is removed, and the measurement is
  `pg_replication_lag_seconds` from the `replication` collector off Aurora
  and the `aurora_replication` collector on it. That is a different number as
  well as a different name: the file reported the age of the last replayed
  transaction, which grows on an idle primary with nothing behind, and the
  collector reports zero when the standby has replayed everything it has
  received. An alert on "lag above a few seconds" stops firing on idle
  standbys that were never behind. The bookkeeping series labelled
  `collector="custom_query.mr"` go with the file. `docs/breaking-changes.md`
  carries the table and the measurement behind it.

* [FEATURE] An `aurora_replication` collector publishes
  `pg_replication_lag_seconds` and `pg_replication_is_replica` on Amazon
  Aurora. The lag comes from `aurora_replica_status()` and the replica flag
  from `pg_is_in_recovery()`. The `replication` collector cannot run there, so
  an Aurora server published no replication lag at all once the shipped query
  files went. `pg_replication_is_replica` is new on Aurora, where the query
  file published only the lag. The two collectors are mutually exclusive by
  distribution and use the same metric names, so a dashboard asks one question
  on either. The measurement underneath differs and `docs/metric-catalog.md`
  says how. The lag is the connected instance's own, selected by joining
  `aurora_db_instance_identifier()` against `server_id`. `queries-mr.yaml`
  took the maximum across the cluster, which published the worst lag anywhere
  on every reader. On a single-reader cluster the two agree. On a larger one
  anybody alerting on Aurora reader lag was being told about a different
  instance, and will now see each reader report itself.
* [CHANGE] Because `aurora_replication` is enabled by default and reports
  unsupported off Aurora, every non-Aurora server now publishes
  `pg_scrape_collector_unsupported{collector="aurora_replication",reason="distribution"}`
  on every scrape, and the `pg_scrape_collector_duration_seconds` that every
  collector reports, so two series in all. Nothing breaks. A dashboard built
  on `pg_scrape_collector_unsupported` sees one permanent hit it did not see
  before, and `--no-collector.aurora_replication` removes it.
* [CHANGE] Seven metrics are renamed to match the view and the column they
  read. The four slot metrics become `pg_replication_slots_active`,
  `pg_replication_slots_current_wal_lsn_bytes`,
  `pg_replication_slots_confirmed_flush_lsn_bytes` and
  `pg_replication_slots_restart_lsn_bytes`. The published name used to say
  `slot` twice, singularise a plural view, rename the column `active`, and
  stay silent about three values being distances in bytes while every other
  byte-of-WAL metric says so. The three WAL receiver timestamps gain the
  `_seconds` suffix that `pg_stat_subscription` already uses for the same two
  columns. Six of the seven are published by the exporter this one replaces,
  so this breaks dashboards reading them, and one PMM panel is affected.
  `docs/breaking-changes.md` carries the table and names the panel.
* [CHANGE] `--[no-]collector.replication_slot` is now
  `--[no-]collector.replication_slots`, because one constant named both the
  collector and its metrics. The old spelling is an unknown flag and stops
  the exporter at startup rather than being ignored. A `collect[]` parameter
  asking for `replication_slot` has to ask for `replication_slots`.
* [BUGFIX] `pg_stat_wal_receiver_last_msg_receipt_time_seconds` describes
  itself correctly. Its help text read "Send time of last message received
  from origin WAL sender", which belongs to the metric declared above it, so
  anyone reading `/metrics` was told the receipt time was a send time. The
  value was always right. A test now fails when two metrics in one file share
  a help string, with the `pg_stat_bgwriter` pairs as the one exception,
  because those publish a single measurement under two names on purpose.
* [CHANGE] The replication slot collector publishes byte distances instead of
  absolute log positions. `pg_replication_slots_current_wal_lsn_bytes`,
  `pg_replication_slots_confirmed_flush_lsn_bytes` and
  `pg_replication_slots_restart_lsn_bytes` are removed.
  `pg_replication_slots_retained_wal_bytes` is the log the slot is holding and
  `pg_replication_slots_flush_backlog_bytes` is the log its consumer has not
  confirmed, both computed in PostgreSQL. This applies a decision of
  2026-12-12 that this collector never received, and it is not only a matter
  of consistency: above 2^53 bytes of lifetime log, float64 cannot represent
  every byte, so a distance worked out by subtracting two published positions
  loses bytes. Measured on 19, a true 255 byte gap reads 256 at 8 PB and 0 at
  2 EB. PostgreSQL subtracts `pg_lsn` values exactly, and the small result
  converts without loss. `docs/breaking-changes.md` shows how to rewrite a
  query.
* [CHANGE] The server's current write-ahead log position is no longer
  published by the slot collector, and no other collector publishes it. The
  query engine still does, as `pg_stat_replication_pg_current_wal_lsn_bytes`,
  so nothing breaks today. Removing it from the slot collector is right, since
  it describes the server rather than a slot and was repeated on every slot
  row. The consequence lands later. Retiring the `pg_stat_replication`
  namespace takes that position with it, and a standby's byte lag then cannot
  be computed on a primary, because the `stat_replication` collector publishes
  each standby's position and the distance needs the primary's to subtract
  from. Converting that collector to distances removes the need for it, and is
  recorded against `pg_stat_replication` in `docs/metric-migration.md`.
* [BUGFIX] A server with at least one replication slot could not be scraped
  cleanly. The slot collector was renamed to publish
  `pg_replication_slots_active`, and the query engine's built-in
  `pg_replication_slots` namespace had been publishing that exact name all
  along, with different labels and different help. Prometheus refuses to
  gather two descriptors that share a name and disagree, so every scrape
  returned a gather error and dropped one of the two series, varying between
  scrapes. `pg_exporter_last_scrape_error` stayed at 0 throughout, so only a
  log line showed it.
* [CHANGE] The `pg_replication_slots` namespace is removed from the query
  engine, which is the standing decision that the query engine collects no
  built-in metric. `pg_replication_slots_pg_wal_lsn_diff` is renamed to
  `pg_replication_slots_retained_wal_bytes`, which the collector computes the
  same way, in PostgreSQL, and publishes on standbys too. The `server` label
  those copies carried goes.
* [CHANGE] The slot metrics gain a `datname` label, the database a logical
  slot belongs to. The removed query engine copy called it `database`. The
  collector calls it `datname`, which is the name every other collector uses
  for the database a sample describes, so slot series join onto
  `pg_stat_database_*` without a `label_replace`.
* [BUGFIX] `plugin` is empty again on a physical replication slot, which is
  what the retired query file published. It became `unknown` on 2026-12-15. A
  physical slot runs no output plugin, and `unknown` reported a failure to
  read one rather than there being none. `datname` is empty on physical slots
  for the same reason.
* [CHANGE] The help text for `pg_replication_slots_active` says what the
  metric means. It read "whether the replication slot is active or not". It
  now says a consumer is connected right now, and that an inactive slot still
  holds write-ahead log, which is the state to act on.
* [CHANGE] The `statio_user_indexes` collector publishes
  `pg_statio_user_indexes_idx_blks_read` and
  `pg_statio_user_indexes_idx_blks_hit`. Both carried a `_total` suffix
  before, which arrived from upstream along with the collector. A metric here
  is named for the view and the column it reads, and these two read
  `idx_blks_read` and `idx_blks_hit` from `pg_statio_user_indexes`. The same
  two columns on `pg_statio_user_tables` were already published without the
  suffix, so one spelling now covers both views. The old names are absent
  from a stock deployment, because the collector is off by default here and
  was off by default in the exporter this one replaces. That is not the same
  as nothing reading them. The old exporter carries the collector behind
  `--collector.statio_user_indexes` and publishes
  `pg_statio_user_indexes_idx_blks_read_total` and
  `pg_statio_user_indexes_idx_blks_hit_total` when it is turned on, so anyone
  who turned it on has queries to migrate, as does a dashboard carried over
  from prometheus-community's postgres_exporter, which is where both the
  collector and the names came from. `docs/breaking-changes.md` carries the
  entry and `docs/metric-catalog.md` has the current names.
* [CHANGE] `queries-lr.yaml` no longer ships, which was the last of the three
  query files the exporter carried. It published 28 metrics. Nineteen were
  already published by the `stat_user_tables` collector under the same name,
  so what ends for those is a double publication. A query that pinned
  `server` to the file's value stops matching, and a `sum` over such a family
  halves, because it was double before. Eight were the `pg_statio_user_tables`
  `_blks_` names, which the collector spells `_blocks_`. One was
  `pg_custom_database_size_custom_bytes`, replaced by `pg_database_size_bytes`
  from the `database` collector. `docs/breaking-changes.md` carries a row for
  each of the 28.
* [CHANGE] Nothing the exporter ships publishes a metric beginning
  `pg_custom_` any more. `queries-lr.yaml` held the last one, so the decision
  that every `pg_custom_` name disappears is carried out in full. The removal
  table in `docs/breaking-changes.md` stays, because it is the only record of
  where those metrics went.
* [BUGFIX] The last producer of a vacuum timestamp of zero is gone.
  `queries-lr.yaml` selected `COALESCE(last_vacuum, '1970-01-01Z')` over four
  columns, so a table that had never been vacuumed was published as the Unix
  epoch. The collector stopped doing that on 2026-12-29 and the file carried
  on, so both answers sat on one `/metrics` page under one name. An alert
  guarding with `> 0` keeps working and now guards against nothing.
* [BUGFIX] `pg_stat_wal_receiver_replay_backlog_bytes` no longer reports a
  standby as fully caught up when it cannot read the flushed position.
  `GREATEST` ignores a NULL argument rather than returning NULL, so the clamp
  turned an unknown distance into zero. The guard in front of it covered the
  replay position only. `flushed_lsn` is NULL for a role with neither
  `pg_read_all_stats` nor `pg_monitor`, because `pg_stat_get_wal_receiver`
  reports only `pid` to such a role and nulls every other column, so a
  restricted monitoring role reached this on an ordinary standby. Both
  operands are guarded now and the metric is absent when either is unknown.
* [CHANGE] The `upstream_host` label on the `stat_wal_receiver` metrics now
  comes from the `sender_host` column instead of a regex over `conninfo`
  looking for `host=`. The regex answered a different question and often
  answered it wrong. Measured on PostgreSQL 19: a `primary_conninfo` using
  `hostaddr` or a service name has no `host=` in it and produced an empty
  label, and a multi-host `primary_conninfo` produced the whole list,
  `db1,db2`, as one label value. Anything selecting on `upstream_host` on
  such a standby matched nothing before and matches the host now, which
  changes series identity for those samples.
* [CHANGE] The three `state` values have defaults now: 64 collection profiles,
  256 probe connections, and an idle window of 24 hours. The section had none
  before, so an exporter without one refused nothing and released nothing, and
  the state behind collection profiles and probe targets grew for as long as
  the process ran. What an operator writes still wins, a key at a time, so
  setting one number keeps the defaults for the other two. A capacity written
  on its own is no longer refused for having no window, because there is one.
  The values hold the retained schedules to about 1.35 MB over 100 databases
  and refuse nothing a PMM-managed exporter asks for, which is one profile
  slot per process and no probe connections. A deployment that scrapes more
  than 64 distinct `collect[]` selections, or probes more than 256 distinct
  connection strings within a window, is answered 503 on the ones past the
  capacity and should write larger numbers in `state`.
* [BUGFIX] A request that reaches no server no longer leaves a profile slot or
  a probe connection slot behind, and the schedules behind that slot go with
  it. The `/probe` endpoint takes its slot from whatever target the request
  names, before any SQL runs, and minted a schedule before anything connected,
  and neither was given back when the connection failed. Twenty probes at
  addresses with no server on them left twenty slots and twenty schedules. With
  no `state` section configured nothing was ever released either, so what those
  requests reserved stayed for the life of the process.
  A connection that never opened is handled differently from a collector that
  failed. A collector failing on a server the exporter reached is an ordinary
  failure, and that scrape keeps its place in the rotation. A slot goes back
  when the last request holding it leaves and no request has ever opened a
  connection under it, so two scrapes failing on one new target at the same
  time still leave nothing between them, while a server that answered earlier
  and is unreachable now keeps its place and is released by `idle` as before.
  The probe still answers 200 with the target down, which is unchanged.
* [BUGFIX] A probe of a connection the exporter is also configured with no
  longer takes that connection's database schedules when the probe stops being
  asked for. The query engine names every configured seed in each of its
  schedule keys, so one probe identity matching one seed reached every
  query-engine schedule the process had and removed the lot, and the next
  scrape started its database rotation again from the head of the cycle. The
  probe endpoint now keeps its schedules in a store of its own, which is also
  what retires them, so a probe target that stops being probed takes its own
  schedules and reaches nothing the configuration is keeping. The probe's slot
  still goes back when it goes quiet, so the capacity `state.probe_connections`
  sets is unaffected. Only reachable where `state.idle` has a value, which the
  default window now gives every deployment.
* [CHANGE] A collector the server cannot run now says so instead of reporting
  success. Three collectors return before running any SQL, because the
  PostgreSQL version or the distribution does not have what they read:
  `stat_io` below PostgreSQL 16, and `replication` and `stat_wal_receiver` on
  Aurora. Each used to return no error, which `pg_scrape_collector_success 1`
  then reported as a collector that had just worked. They now publish
  `pg_scrape_collector_unsupported` with `reason="version"` or
  `reason="distribution"`, with no `pg_scrape_collector_success` beside it and
  no measurement series of their own, because there is no measurement. Other
  selected collectors still publish theirs for the same database. Two of the
  three are enabled by default, so every Aurora server was reporting a success
  for a collector that has never run. A database with one of these is counted
  in the new `pg_collector_databases_unsupported` rather than in
  `pg_collector_databases_scraped`: the selection asked for something this
  server cannot provide, so the database is not covered. The collector engine's
  coverage counts are now `scraped + failed + unsupported == attempted`. A
  database where a collector also failed is still counted as failed, so a fault
  is never hidden behind an absent feature. Cluster-wide collectors report
  their own status and do not enter the database counts. The custom-query
  engine is unchanged: its queries carry no version or distribution guards.
* [BUGFIX] A failed distribution-detection query is reported as an error
  rather than answered as a standard PostgreSQL server. The detection reads
  `aurora_version()` once per host and port and cached whatever it got,
  including a read that failed, so one failed query made the exporter treat
  that server as standard for the life of the process and run the two
  Aurora-guarded collectors against it. A failed read is now returned to the
  caller, which reports the collector as failed, and nothing is cached, so the
  next scrape asks again.
* [CHANGE] Removed `pg_collector_last_success_timestamp_seconds`,
  `pg_collector_database_last_success_timestamp_seconds` and
  `pg_exporter_database_last_success_timestamp_seconds`, with the retained
  state that served them. A scrape already reports what happened to every
  database and every collector in it, and a timestamp from an earlier scrape
  answers a question Prometheus answers from the series it already has.
  Scheduling never depended on them. Per-scrape outcomes and both engines'
  coverage counts are unaffected.
* [CHANGE] A collector the scrape never started on a database it did reach is
  reported as a deferral rather than as a collector that failed. It publishes
  `pg_scrape_collector_deferred` with `reason="scrape_deadline"` or
  `reason="scrape_cancelled"` and no `pg_scrape_collector_success` beside it,
  where it used to run its query against an ended context and publish
  `pg_scrape_collector_success 0`. A query cancelled while it was already in
  flight still reports a failure, because it ran. The database keeps
  `database_up` 1 and is still counted once in `databases_failed`, since work
  did start on it, and `pg_collector_database_error` now carries the budget
  reason for the part that never ran. A database where one collector failed and
  another never started carries both reasons, so the real failure is not
  replaced by the budget one. The check reads the scrape's context on the
  connection the database already holds and asks for no second connection
  permit, so `no_connection_permit` cannot appear on a collector.
* [ENHANCEMENT] The per-database fan-out runs a fixed number of workers instead
  of one goroutine per selected database. Both engines used to start a goroutine
  for every database and let it queue on the connection limiter, so the limit
  bounded open connections and not the work waiting behind them. With the only
  permit held and a thousand databases selected, the process stood at 1007
  goroutines against a baseline of 3. The number of workers is the configured
  connection limit, because a worker's first act is to ask for a permit. It is
  not a limit on how many databases a scrape covers: each worker takes the next
  database as it finishes the last, and what stops a scrape short is its
  deadline.
* [CHANGE] A database the scrape ran out of time to reach now reports
  `reason="scrape_deadline"` where it used to report
  `reason="no_connection_permit"`. With a goroutine per database every database
  asked the limiter at once, so a scrape that ran out of time while the limiter
  was busy named the permit for all of them. With a bounded fan-out only the
  databases a worker reached ask for a permit, and the ones reached after the
  time had gone never ask. Each reason now describes what that database met. A
  saturated connection limit still shows as `no_connection_permit`, on the
  databases that asked, so the two causes remain distinguishable within one
  scrape.
* [ENHANCEMENT] Add PostgreSQL 18 support:
  * Add parallel worker activity metrics
  * Add vacuum/analyze timing metrics
  * Add enhanced checkpointer metrics
  * Add `pg_stat_io` collector with byte statistics and WAL I/O activity tracking
* [ENHANCEMENT] Update CI tested PostgreSQL versions to include PostgreSQL 18
* [CHANGE] Database-local collectors run against every selected database
  instead of only the one the exporter connects to. `pg_stat_user_tables`,
  `pg_statio_user_tables`, `pg_stat_user_indexes`, `pg_statio_user_indexes` and
  `pg_extensions` described the connection's own database and said nothing
  about the rest of the server. Every series from them now carries `datname`,
  so a query that aggregated across them without that label returns a sum over
  more databases than before.
* [CHANGE] A scrape is bounded in time and in concurrency. Each request gets a
  deadline, with time reserved for writing the response; every connection
  carries a connect timeout; every query runs under the request's deadline and
  is cancelled when it passes; and a request beyond the concurrency limit is
  refused with HTTP 503 before any SQL runs. Previously a scrape ran until it
  finished, however long that took. Bounded admission of each piece of
  per-database work, a bounded worker pool and fairness between repeated
  attempts are not implemented yet.
* [CHANGE] Every connection the exporter opens carries a `statement_timeout`,
  a `lock_timeout` and a `connect_timeout`. They are applied downwards only, so
  a stricter setting on the role or the server is never raised, and a scrape can
  no longer wait indefinitely on a server that accepts a connection and then
  stops answering.
* [CHANGE] `cache_seconds` in a custom query file now suppresses the query for
  as long as it says. It had no effect at all before, because the cache lived
  on an object the exporter rebuilt for every request, so the query ran on
  every scrape. Samples served from the cache carry the collection time on the
  wire instead of being presented as fresh, so a reader can tell a value
  measured a moment ago from one measured a minute ago. What a backend then
  stores depends on its own ingestion settings, which this exporter does not
  control.
* [CHANGE] `collect[]` selects collectors individually and by scope:
  `postgres.cluster` for the collectors that describe a whole server,
  `postgres.database` for the per-database ones, and
  `postgres.collector.<name>` for one by name. A request naming an individual
  collector that does not exist or that ships disabled is refused with HTTP 400
  instead of producing an empty but successful scrape. A group that expands to
  nothing is not refused, because an empty group is a configuration an operator
  can reasonably ask for.
* [FEATURE] Report what a scrape meant to cover and what it did. The
  custom-query engine publishes `pg_exporter_databases_discovered`,
  `_selected`, `_attempted`, `_scraped`, `_failed`, `_deferred` and
  `_excluded`, and per database `pg_exporter_database_selected`,
  `_scrape_success`, `_scrape_error`, `_deferred` and `_excluded`. The
  namespaced collectors publish their own set:
  `pg_collector_databases_discovered`, `_selected`, `_attempted`, `_scraped`,
  `_failed`, `_deferred` and `_excluded`,
  `pg_collector_database_discovery_success`, and per database
  `pg_collector_database_up`, `_error` and `_deferred`. On that engine a
  database counts as covered only when every database-local collector selected
  for it ran without error, which is stricter than the custom-query engine's
  count of the same name: that one reports a scrape that returned no error and
  knows nothing about the collectors inside it. A collector that fails on an
  open connection is now reported as `pg_collector_database_error` with
  `reason="scrape"`, beside a `pg_collector_database_up` that stays 1, because
  the connection is not what went wrong.

  Read these rather than `pg_up` to tell whether a scrape covered what it
  intended. `pg_up` reports whether connections worked, not whether collection
  succeeded: it goes to zero only when every database fails to connect, so
  nine of ten unreachable databases read as a healthy server and a database
  whose queries all failed does not move it at all.
* [FEATURE] A custom query may name the databases it runs on, with `databases:`
  in the query file, and `master: true` keeps a query on the configured
  connection database alone. An omitted list means every database the engine
  reaches, and an explicit empty list means none.
* [FEATURE] A `limits` section in the configuration file bounds what the
  exporter may spend. Two kinds of limit: process-wide caps on database
  connections and on requests collecting at once, and per-request time budgets
  made of the request timeout, its ceiling, the reserve kept for writing the
  response, and the statement, lock and connect timeouts each connection
  carries. `--max-connections` sets the same number as `limits.connections` and
  is deprecated; setting both is refused at startup.
* [FEATURE] Table and index catalog metrics from `pg_class`: `relpages`,
  `reltuples`, `relallvisible`, version-gated `relallfrozen`, and
  `n_ins_since_vacuum` and version-gated `n_tup_newpage_upd` from
  `pg_stat_user_tables`.
* [BUGFIX] A query that failed partway through its rows reported success. Six
  iterators across both engines now check for the error that ends a row scan,
  so a database that was half collected is no longer reported as covered.
* [BUGFIX] `pg_stat_wal_receiver` reported a timeline number as a log position
  and a log position as a timeline, because two columns were scanned in the
  wrong order.
* [BUGFIX] A version restriction in a query file is evaluated against the
  server version the exporter detected. It was compared against a field nothing
  assigned, which left every restriction reading the zero version, so a query
  restricted to newer servers never ran and one restricted to older servers ran
  everywhere.
* [ENHANCEMENT] Table metrics share one label set across each row rather than
  building one per metric. On the recorded 5000-table benchmark this cut
  allocation from 127 to 81 MiB per scrape. Other schemas and collection
  profiles will differ.
* [CHANGE] A database the exporter had no room to collect from is reported as
  deferred rather than as a failure of that database. `databases_failed` no
  longer counts work that never started, and `databases_attempted` and
  `databases_deferred` say how much did and did not. An alert on failures no
  longer fires because the exporter was busy.
* [BUGFIX] A database the exporter did not start work on says which of three
  things stopped it, where it used to say `reason="no_connection_permit"` for
  all of them. The connection limiter reports an expired deadline, a
  cancellation and a genuine wait for capacity with the same error, and the
  exporter read that error as the limit being full, so a scrape that ran out of
  time or was cancelled named a connection limit that may have been entirely
  free. Whether a permit was available is now observed rather than read back
  out of that error. The reasons are `no_connection_permit` for work no permit
  was available to, `scrape_deadline` for work whose time ran out before it was
  admitted, and `scrape_cancelled` for work the scrape was cancelled before
  starting. A permit granted
  at the same moment the scrape ends is given back rather than held through
  work that cannot run.
* [CHANGE] Database selection written in both the configuration file and a
  deprecated flag is refused at startup instead of being resolved at scrape
  time. The exporter exits rather than starting and serving a response with no
  metrics in it, which is what it used to do.
* [CHANGE] A custom query that names a label column its SQL does not select now
  fails that namespace, and the exporter reports an error for it. Before this,
  the label took the value of the query's first selected column: a file naming
  `tenant_id` while selecting only `value` published `tenant_id="42"`. A query
  file in that state has to name the column in its SELECT or drop it from its
  metrics, and until it does, that namespace publishes nothing.
* [CHANGE] The built-in `pg_stat_replication` metrics no longer carry a
  `slot_name` label. `pg_stat_replication` has no column of that name on any
  supported PostgreSQL version, so the label carried the view's first column,
  which is the backend process id. Affected series are
  `pg_stat_replication_pg_current_wal_lsn_bytes`,
  `pg_stat_replication_pg_wal_lsn_diff` and any untyped series this namespace
  publishes for columns the mapping does not name. A query or dashboard that
  selects on `slot_name` for these metrics matches nothing after the upgrade,
  and what it matched before was a process id. Those metrics carry `pid` now,
  which is that process id under its own name, so a consumer that was using
  `slot_name` to tell one standby from another should use `pid`. The slot name
  itself is in `pg_replication_slots`, which is a different namespace, and is
  correlated through `active_pid`.

## 0.15.0 / 2023-10-27

* [ENHANCEMENT] Add 1kB and 2kB units #915
* [BUGFIX] Add error log when probe collector creation fails #918
* [BUGFIX] Fix test build failures on 32-bit arch #919
* [BUGFIX] Adjust collector to use separate connection per scrape #936

## 0.14.0 / 2023-09-11

* [CHANGE] Add `state` label to pg_process_idle_seconds #862
* [CHANGE] Change database connections to one per scrape #882 #902
* [ENHANCEMENT] Add wal collector #858
* [ENHANCEMENT] Add database_wraparound collector #834
* [ENHANCEMENT] Add stat_activity_autovacuum collector #840
* [ENHANCEMENT] Add stat_wal_receiver collector #844
* [ENHANCEMENT] Add xlog_location collector #849
* [ENHANCEMENT] Add statio_user_indexes collector #845
* [ENHANCEMENT] Add long_running_transactions collector #836
* [ENHANCEMENT] Add pg_stat_user_tables_size_bytes metric #904
* [BUGFIX] Fix tests on 32-bit systems #857
* [BUGFIX] Fix pg_stat_statements metrics on Postgres 13+ #874 #876
* [BUGFIX] Fix pg_stat_database metrics for NULL stats_reset #877
* [BUGFIX] Fix pg_replication_lag_seconds on Postgres 10+ when master is idle #895

## 0.13.2 / 2023-07-21

* [BUGFIX] Fix type issues on pg_postmaster metrics #828
* [BUGFIX] Fix pg_replication collector instantiation #854
* [BUGFIX] Fix pg_process_idle metrics #855

## 0.13.1 / 2023-06-27

* [BUGFIX] Make collectors not fail on null values #823

## 0.13.0 / 2023-06-21

BREAKING CHANGES:

Please note, the following features are deprecated and may be removed in a future release:
- `auto-discover-databases`
- `extend.query-path`
- `constantLabels`
- `exclude-databases`
- `include-databases`

This exporter is meant to monitor PostgresSQL servers, not the user data/databases. If
you need a generic SQL report exporter https://github.com/burningalchemist/sql_exporter
is recommended.

* [CHANGE] Adjust log level for collector startup #784
* [CHANGE] Move queries from queries.yaml to collectors #801
* [CHANGE] Deprecate extend queries feature #811
* [CHANGE] Deprecate additional database features #815
* [CHANGE] Convert pg_stat_database to new collector #685
* [ENHANCEMENT] Supports alternate postgres:// prefix in URLs #787
* [BUGFIX] Fix pg_setting different help values #771
* [BUGFIX] Fix column type for pg_replication_slots #777
* [BUGFIX] Fix pg_stat_database collector #809

## 0.12.1 / 2023-06-12
* [BUGFIX] Fix column type for pg_replication_slots #777

## 0.12.0 / 2023-03-21

BREAKING CHANGES:

This release changes support for multiple postgres servers to use the
multi-target exporter pattern. This makes it much easier to monitor multiple
PostgreSQL servers from a single exporter by passing the target via URL
params. See the Multi-Target Support section of the README.

* [CHANGE] Add multi-target support #618
* [CHANGE] Add usename and application_name to pg_stat_activity metrics #673
* [FEATURE] Add replication metrics from pg_replication_slots #747
* [BUGFIX] Add dsn type for handling datasources #678
* [BUGFIX] Add 64kB unit for postgres 15 #740
* [BUGFIX] Add 4kB unit for postgres compiled with small blocks #699

## 0.11.1 / 2022-08-01

* [BUGFIX] Fix checkpoint_write_time value type #666
* [BUGFIX] Fix checkpoint_sync_time value type #667

## 0.11.1 / 2022-08-01

* [BUGFIX] Fix checkpoint_write_time value type #666
* [BUGFIX] Fix checkpoint_sync_time value type #667

## 0.11.0 / 2022-07-28

NOTE: pg_stat_bgwriter counter metrics had the `_total` suffix added #556

* [CHANGE] refactor pg_stat_bgwriter metrics into standalone collector #556
* [FEATURE] Add pg_database collector #613
* [ENHANCEMENT] Add pg_database_size_bytes metric #613
* [BUGFIX] Avoid parsing error from bogus Azure Flexible Server custom GUC #587
* [BUGFIX] Fix pg_stat_archiver error in 9.4 and earlier. #599
* [BUGFIX] Sanitize setting values because of Aurora irregularity #620

## 0.10.1 / 2022-01-14

* [BUGFIX] Fix broken log-level for values other than debug. #560

## 0.10.0 / 2021-07-08

* [ENHANCEMENT] Add ability to set included databases when autoDiscoverDatabases is enabled #499
* [BUGFIX] fix pg_replication_slots on postgresql versions 9.4 <> 10.0 #537

## 0.9.0 / 2021-03-01

First release under the Prometheus Community organisation.

* [CHANGE] Update build to use standard Prometheus promu/Dockerfile
* [ENHANCEMENT] Remove duplicate column in queries.yml #433
* [ENHANCEMENT] Add query for 'pg_replication_slots' #465
* [ENHANCEMENT] Allow a custom prefix for metric namespace #387
* [ENHANCEMENT] Improve PostgreSQL replication lag detection #395
* [ENHANCEMENT] Support connstring syntax when discovering databases #473
* [ENHANCEMENT] Detect SIReadLock locks in the pg_locks metric #421
* [BUGFIX] Fix pg_database_size_bytes metric in queries.yaml #357
* [BUGFIX] Don't ignore errors in parseUserQueries #362
* [BUGFIX] Fix queries.yaml for AWS RDS #370
* [BUGFIX] Recover when connection cannot be established at startup #415
* [BUGFIX] Don't retry if an error occurs #426
* [BUGFIX] Do not panic on incorrect env #457

## 0.8.0 / 2019-11-25

* Add a build info metric (#323)
* Re-add pg_stat_bgwriter metrics which were accidentally removed in the previous version. (resolves #336)
* Export pg_stat_archiver metrics (#324)
* Add support for 'DATA_SOURCE_URI_FILE' envvar.
* Resolve #329
* Added new field "master" to queries.yaml. (credit to @sfalkon)
  - If "master" is true, query will be call only on once database in instance
* Change queries.yaml for work with autoDiscoveryDatabases options (credit to @sfalkon)
  - added current database name to metrics because any database in cluster maybe have the same table names
  - added "master" field for query instance metrics.

## 0.7.0 / 2019-11-01

Introduces some more significant changes, hence the minor version bump in
such a short time frame.

* Rename pg_database_size to pg_database_size_bytes in queries.yml.
* Add pg_stat_statements to sample queries.yml file.
* Add support for optional namespace caching. (#319)
* Fix some autodiscovery problems (#314) (resolves #308)
* Yaml parsing refactor (#299)
* Don't stop generating fingerprint while encountering value with "=" sign (#318)
  (may resolve problems with passwords and special characters).

## 0.6.0 / 2019-10-30

* Add SQL for grant connect (#303)
* Expose pg_current_wal_lsn_bytes (#307)
* [minor] fix landing page content-type (#305)
* Updated lib/pg driver to 1.2.0 in order to support stronger SCRAM-SHA-256 authentication. This drops support for Go < 1.11 and PostgreSQL < 9.4. (#304)
* Provide more helpful default values for tables that have never been vacuumed (#310)
* Add retries to getServer() (#316)
* Fix pg_up metric returns last calculated value without explicit resetting (#291)
* Discover only databases that are not templates and allow connections (#297)
* Add --exclude-databases option (#298)

## 0.5.1 / 2019-07-09

* Add application_name as a label for pg_stat_replication metrics (#285).

## 0.5.0 / 2019-07-03

It's been far too long since I've done a release and we have a lot of accumulated changes.

* Docker image now runs as a non-root user named "postgres_exporter"
* Add `--auto-discover-databases` option, which automatically discovers and scrapes all databases.
* Add support for boolean data types as metrics
* Replication lag is now expressed as a float and not truncated to an integer.
* When default metrics are disabled, no version metrics are collected anymore either.
* BUGFIX: Fix exporter panic when postgres server goes down.
* Add support for collecting metrics from multiple servers.
* PostgreSQL 11 is now supported in the integration tests.

## 0.4.7 / 2018-10-02

* Added a query for v9.1 pg_stat_activity.
* Add `--constantLabels` flag to allow applying fixed constant labels to metrics.
* queries.yml: dd pg_statio_user_tables.
* Support 'B' suffix in units.

## 0.4.6 / 2018-04-15

* Fix issue #173 - 32 and 64mb unit sizes were not supported in pg_settings.

## 0.4.5 / 2018-02-27

* Add commandline flag to disable default metrics (thanks @hsun-cnnxty)

## 0.4.4 / 2018-03-21

* Bugfix for 0.4.3 which broke pg_up (it would always be 0).
* pg_up is now refreshed based on database Ping() every scrape.
* Re-release of 0.4.4 to fix version numbering.

## 0.4.2 / 2018-02-19

* Adds the following environment variables for overriding defaults:
    * `PG_EXPORTER_WEB_LISTEN_ADDRESS`
    * `PG_EXPORTER_WEB_TELEMETRY_PATH`
    * `PG_EXPORTER_EXTEND_QUERY_PATH`

* Add Content-Type to HTTP landing page.
* Fix Makefile to produce .exe binaries for Windows.

## 0.4.1 / 2017-11-30

* No code changes to v0.4.0 for the exporter.
* First release switching to tar-file based distribution.
* First release with Windows and Darwin cross-builds.\\

## 0.4.0 / 2017-11-29

* Fix panic due to inconsistent label cardinality when using queries.yaml with
  queries which return extra columns.
* Add metric for whether the user queries YAML file parsed correctly. This also
  includes the filename and SHA256 sum allowing tracking of updates.
* Add pg_up metric to indicate whether the exporter was able to connect and
  Ping() the PG instance before a scrape.
* Fix broken link in landing page for `/metrics`

## 0.3.0 / 2017-10-23

* Add support for PostgreSQL 10.

## 0.2.3 / 2017-09-07

* Add support for the 16kB unit when decoding pg_settings. (#101)

## 0.2.2 / 2017-08-04

* Fix DSN logging. The exporter previously never actually logged the DSN when
  database connections failed. This was also masking a logic error which could
  potentially lead to a crash when DSN was unparseable, though no actual
  crash could be produced in testing.

## 0.2.1 / 2017-06-07

* Ignore functions that cannot be executed during replication recovery (#52)
* Add a `-version` flag finally.
* Add confirmed_flush_lsn to pg_stat_replication.

## 0.2.0 / 2017-04-18

* Major change - use pg_settings to retrieve runtime variables. Adds >180
  new metrics and descriptions (big thanks to Matt Bostock for this work).

  Removes the following metrics:
  ```
  pg_runtime_variable_max_connections
  pg_runtime_variable_max_files_per_process
  pg_runtime_variable_max_function_args
  pg_runtime_variable_max_identifier_length
  pg_runtime_variable_max_index_keys
  pg_runtime_variable_max_locks_per_transaction
  pg_runtime_variable_max_pred_locks_per_transaction
  pg_runtime_variable_max_prepared_transactions
  pg_runtime_variable_max_standby_archive_delay_milliseconds
  pg_runtime_variable_max_standby_streaming_delay_milliseconds
  pg_runtime_variable_max_wal_senders
  ```

  They are replaced by equivalent names under `pg_settings` with the exception of
  ```
  pg_runtime_variable_max_standby_archive_delay_milliseconds
  pg_runtime_variable_max_standby_streaming_delay_milliseconds
  ```
  which are replaced with
  ```
  pg_settings_max_standby_archive_delay_seconds
  pg_settings_max_standby_streaming_delay_seconds
  ```

## 0.1.3 / 2017-02-21

* Update the Go build to 1.7.5 to include a fix for NAT handling.
* Fix passwords leaking in DB url error message on connection failure.

## 0.1.2 / 2017-02-07

* Use a connection pool of size 1 to reduce memory churn on target database.

## 0.1.1 / 2016-11-29

* Fix pg_stat_replication metrics not being collected due to semantic version
  filter problem.

## 0.1.0 / 2016-11-21

* Change default port to 9187.
* Fix regressions with pg_stat_replication on older versions of Postgres.
* Add pg_static metric to store version strings as labels.
* Much more thorough testing structure.
* Move to semantic versioning for releases and docker image publications.

## 0.0.1 / 2016-06-03

Initial release for publication.
