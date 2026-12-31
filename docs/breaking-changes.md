# Breaking changes

What stops working when you move to this exporter, and what to do about it.

Every entry here changes something a dashboard, an alert or a configuration
file can be relying on. Nothing in this file is a silent change.

## The pg_custom_ metrics are removed

**Decided by Pep on 2026-11-21.** Every metric whose name begins with
`pg_custom_` disappears. They were produced by query files the exporter
shipped, which made built-in monitoring depend on configuration an operator
could edit or delete. Built-in monitoring is the Go collectors, and the query
engine is for application queries an operator writes.

The measurements are not lost. Each one is published by a collector under a
name that says what it is rather than that it came from a file.

| removed | replacement |
| --- | --- |
| `pg_custom_stat_replication_write_lsn_bytes` | `pg_stat_replication_write_lsn_bytes` |
| `pg_custom_stat_replication_flush_lsn_bytes` | `pg_stat_replication_flush_lsn_bytes` |
| `pg_custom_stat_replication_replay_lsn_bytes` | `pg_stat_replication_replay_lsn_bytes` |
| `pg_custom_stat_replication_write_lag_seconds` | `pg_stat_replication_write_lag_seconds` |
| `pg_custom_stat_replication_flush_lag_seconds` | `pg_stat_replication_flush_lag_seconds` |
| `pg_custom_stat_replication_replay_lag_seconds` | `pg_stat_replication_replay_lag_seconds` |
| `pg_custom_stat_subscription_received_lsn` | `pg_stat_subscription_received_lsn_bytes` |
| `pg_custom_stat_subscription_last_msg_send_time` | `pg_stat_subscription_last_msg_send_time_seconds` |
| `pg_custom_stat_subscription_last_msg_receipt_time` | `pg_stat_subscription_last_msg_receipt_time_seconds` |
| `pg_custom_publication_puballtables` | `pg_publication_puballtables` |
| `pg_custom_publication_pubinsert` | `pg_publication_pubinsert` |
| `pg_custom_publication_pubupdate` | `pg_publication_pubupdate` |
| `pg_custom_publication_pubdelete` | `pg_publication_pubdelete` |
| `pg_custom_stat_activity_walsender_backend_start_unix` | `pg_stat_activity_walsender_backend_start_seconds` |
| `pg_custom_replication_slots_active` | `pg_replication_slots_active` |
| `pg_custom_replication_slots_restart_lsn_bytes` | `pg_replication_slots_retained_wal_bytes` |
| `pg_custom_replication_slots_confirmed_flush_lsn_bytes` | `pg_replication_slots_flush_backlog_bytes` |
| `pg_custom_database_size_custom_bytes` | `pg_database_size_bytes` |
| `pg_custom_stat_wal_receiver_latest_end_lsn_bytes` | removed, see below |
| `pg_custom_stat_wal_receiver_latest_end_time_seconds` | `pg_stat_wal_receiver_latest_end_time_seconds` |
| `pg_custom_stat_wal_receiver_last_msg_send_time_seconds` | `pg_stat_wal_receiver_last_msg_send_time_seconds` |
| `pg_custom_stat_wal_receiver_last_msg_receipt_time_seconds` | `pg_stat_wal_receiver_last_msg_receipt_time_seconds` |
| `pg_custom_stat_wal_receiver_written_lsn_bytes` | none, by decision, see below |
| `pg_custom_stat_wal_receiver_lag_bytes` | `pg_stat_wal_receiver_replay_backlog_bytes` |
| `pg_custom_stat_wal_receiver_lag_time_seconds` | none, by decision, see below |

`lag_bytes` has a replacement that the server computes, clamped at zero and
absent rather than zero when there is no active receiver.

Updated 2026-12-12, corrected 2026-12-14. `written_lsn_bytes` and
`lag_time_seconds` are not getting a replacement, and that is a decision
rather than a gap. Both table cells used to read "not written yet", which said
the opposite. Both were measured on a primary and standby pair,
with the runs in `notes/evidence/wal-receiver-rate-separation`.

`written_lsn` tracks `latest_end_lsn` to within a few hundred bytes. Across 120
samples at 4.9 MB of WAL per second the two differed in 3 of them, and over 30
seconds they advanced by the same 146131840 bytes. A separate series for it
would carry the same rate under a second name.

## queries-hr.yml is removed, 2026-12-12

The file is gone. The custom query mechanism is not: it stays for application
queries an operator writes. What leaves is the shipped PostgreSQL monitoring
that happened to be delivered through it.

All 24 of its metrics were checked one at a time before the file went, not by
namespace. 21 have a replacement. The other 3 are
`pg_custom_stat_wal_receiver_written_lsn_bytes`,
`pg_custom_stat_wal_receiver_lag_time_seconds` and
`pg_custom_stat_wal_receiver_latest_end_lsn_bytes`. The first two are
decisions not to replace, recorded in the section above this one. The third
is a removal with its own section, under "The WAL receiver positions". The
replacements are all gauges, matching the types the file published, and 17 of
the 21 compute the same expression the file computed.

Corrected 2026-12-14. That count read 19 and named `lag_bytes` and
`received_lsn` as the only exceptions. The two subscription timestamps differ
as well, which makes four, and they are described below with the rest.

### The differences

Nine differences are not visible in the mapping table above. Each has a
heading below, and the count is the number of those headings.

#### The publication metrics gain a label

The file published
`pg_custom_publication_*` with one label, `pubname`. The collector publishes
`pg_publication_*` with `datname` and `pubname`. An added label changes series
identity, so a selector like `pg_custom_publication_pubinsert{pubname="sales"}`
does not become `pg_publication_pubinsert{pubname="sales"}` without accounting
for `datname`.

The label is there because publications are per-database. Without it, two
publications with the same name in different databases collapsed into one
series, and the value you got depended on which database was scraped last.

#### `pg_publication_pubtruncate` is new

The file had no counterpart. Additive, so nothing breaks, but it is there and
the file never offered it.

#### `pg_custom_stat_wal_receiver_lag_bytes` is computed differently

The file
subtracted the replay position from `latest_end_lsn`, the last position
reported back to the sender, with no clamp and no guard. Its replacement
subtracts it from `flushed_lsn`, the last position flushed to disk, clamps at
zero so a concurrent read cannot produce a negative distance, and returns
nothing rather than zero when either position is unknown. The old expression
could publish a negative number, and could publish zero for a standby that was
not caught up.

Corrected 2026-12-14. This said `flushed_lsn` was the last position written to
disk, which is the definition of `written_lsn`, the column next to it. It also
said the replacement guarded the replay position, which was all it guarded
until 2026-12-14. `GREATEST` ignores a NULL on either side, so a NULL
`flushed_lsn` produced the same false zero. `flushed_lsn` is NULL for a role
with neither `pg_read_all_stats` nor `pg_monitor`, because
`pg_stat_get_wal_receiver` reports only `pid` to such a role, so an ordinary
restricted monitoring role reached it. Both operands are guarded now.

#### `pg_custom_stat_subscription_received_lsn` changes from NaN or nothing to a position

It selected a `pg_lsn` without converting it. A `pg_lsn` reaches the query
engine as the string `0/1FDF5FA0`, which it cannot parse, so the metric was
never published as a usable number. Its replacement publishes the position in
bytes.

It was not silent in every case, and this section said it was. A subscription
with no received position at all gives a NULL rather than a `pg_lsn` string,
and the query engine turns a NULL into NaN and publishes it, so the series
existed and read as NaN. The longer account is under "The WAL receiver
positions" below, which is where this metric's measurement was written up. So
the change is from a series that was either absent or NaN to one that carries
a position when there is one.

#### The subscription timestamps gain sub-second precision

`pg_custom_stat_subscription_last_msg_send_time` and `_last_msg_receipt_time`
selected the raw `timestamptz`. The query engine converts a timestamp with
`Unix()`, which truncates to whole seconds. Their replacements use
`EXTRACT(EPOCH FROM ...)` and keep the fraction. The values agree to the
second and no longer agree exactly, so a recording rule comparing one to the
other will see sub-second differences that were not there before.

#### The WAL receiver host label changes name and source

The file labelled its WAL receiver metrics `primary_host`, taken from
`sender_host`. The collector labels them `upstream_host`. Until 2026-12-14 it
filled that label with a regex over `conninfo` looking for `host=`, which is a
different question. Measured on PostgreSQL 19: a `primary_conninfo` using
`hostaddr` or a service name has no `host=` in it and produced an empty label,
and a multi-host `primary_conninfo` produced the whole list, `db1,db2`, as one
label value. A standby connected over a Unix socket now gets the socket
directory path in the label, where the regex gave an empty string. The
collector now takes `sender_host`, the same column the file used, so the
value is the one the file published.

Corrected 2026-12-15. This said only the label name differs. The label set
differs as well. The file published these metrics with two labels, `status`
and `primary_host`. The collector publishes three, `upstream_host`,
`slot_name` and `status`. An added label changes series identity in the same
way the publication `datname` label does above, so
`pg_custom_stat_wal_receiver_latest_end_time_seconds{primary_host="db1",status="streaming"}`
becomes
`pg_stat_wal_receiver_latest_end_time_seconds{upstream_host="db1",slot_name="",status="streaming"}`,
and `slot_name` is empty on a standby streaming without a replication slot.

#### The `plugin` label changes value on every physical replication slot

`pg_replication_slots.plugin` is NULL for a physical slot, because only a
logical slot has an output plugin. The query engine renders a NULL label as
the empty string. The collector substitutes `unknown`.

So `pg_custom_replication_slots_active{plugin="",slot_type="physical"}` becomes
`pg_replication_slots_active{plugin="unknown",slot_type="physical"}`.
That is a series identity change on every physical slot on every cluster, in
the same way the publication `datname` label is above. Added 2026-12-15: this
difference was missed when the 24 metrics were enumerated.

Undone 2026-12-31. The collector publishes an empty `plugin` on a physical
slot again, which is what the retired file published, so this entry describes
a difference that existed between 2026-12-15 and 2026-12-31 and no longer
does. A physical slot runs no output plugin, and `unknown` said the exporter
had failed to read one rather than that there was none to read.

#### Two subscription metrics are new

`pg_stat_subscription_latest_end_lsn_bytes` and
`pg_stat_subscription_latest_end_time_seconds` have no counterpart in the
retired file. Additive, like `pg_publication_pubtruncate` above, so nothing
breaks. Added 2026-12-15, for the same reason as the entry above it.

#### An unknown value becomes an absent series rather than NaN

The query engine publishes NaN when a column is NULL, so the series existed
and read as NaN. The collectors leave the sample out instead. 16 of the 21
replacements can do this:

| namespace | metrics |
| --- | --- |
| `pg_custom_replication_slots` | `restart_lsn_bytes`, `confirmed_flush_lsn_bytes` |
| `pg_custom_stat_wal_receiver` | `latest_end_time_seconds`, `last_msg_send_time_seconds`, `last_msg_receipt_time_seconds`, `lag_bytes` |
| `pg_custom_stat_replication` | `write_lsn_bytes`, `flush_lsn_bytes`, `replay_lsn_bytes`, `write_lag_seconds`, `flush_lag_seconds`, `replay_lag_seconds` |
| `pg_custom_stat_activity_walsender` | `backend_start_unix`, where the collector drops the whole row |
| `pg_custom_stat_subscription` | `received_lsn`, `last_msg_send_time`, `last_msg_receipt_time` |

The five that cannot are `pg_custom_replication_slots_active`, which the
collector publishes as 0 whatever the server said, and the four
`pg_custom_publication_*` booleans, whose catalogue columns are `NOT NULL` on
every supported version.

Corrected 2026-12-15. This said ten and named four groups. It left out the
three `stat_replication` positions, the WAL receiver's `lag_bytes`, the
subscription's `received_lsn`, and the walsender's `backend_start`. The list
above is written out one metric at a time because counts stated in prose have
been wrong repeatedly in this document, including this one.

Absent is the more honest answer and the rest of this rewrite is built on it.
It still changes queries: `absent()` returned nothing before and fires now,
and a panel that showed a gap for NaN now shows no series at all.

### The other files

The other two files the exporter ships, `queries-mr.yaml` and
`queries-lr.yaml`, are not affected by this change. Their metrics have not been
audited the same way yet and they keep shipping until they have been.

Corrected 2026-12-14. There is a third, `queries-postgres-uptime.yml`, which
publishes `pg_postmaster_uptime_seconds`. It was in no document and in no
drift check until then. It is not affected by this change either, and it keeps
shipping. `docs/metric-migration.md` now carries its row.

Corrected 2026-12-29. `queries-mr.yaml` has since been audited and removed,
with its own section below. Two files ship now, `queries-lr.yaml` and
`queries-postgres-uptime.yml`.

Corrected 2026-12-31. `queries-lr.yaml` has since been audited and removed as
well, with its own section below. One file ships now,
`queries-postgres-uptime.yml`, and no collector publishes the metric it
produces.

## The WAL receiver positions, 2026-12-12

Three metrics were removed and three changed type. Nothing replaces the three
that went.

| removed | |
| --- | --- |
| `pg_stat_wal_receiver_receive_start_lsn` | the position the receiver started from |
| `pg_stat_wal_receiver_flushed_lsn` | the last position received and flushed |
| `pg_stat_wal_receiver_latest_end_lsn` | the last position reported to the sender |

| type corrected | was | is |
| --- | --- | --- |
| `pg_stat_wal_receiver_latest_end_time_seconds` | counter | gauge |
| `pg_stat_wal_receiver_last_msg_send_time_seconds` | counter | gauge |
| `pg_stat_wal_receiver_last_msg_receipt_time_seconds` | counter | gauge |

The three positions were published as counters after being taken modulo 2^52.
A wrap was indistinguishable from a counter reset, so `rate()` over one of them
produced a number that meant nothing at the wrap and was right elsewhere, which
is harder to notice than being wrong throughout.

They were also redundant. Measured over 120 samples on a standby taking 4.9 MB
of WAL per second, the receive, write, flush and replay positions advanced
within 600 bytes of each other across 146 MB. Four positions carried one rate.
What distinguishes the four is the distance between them, which is now
published directly as `pg_stat_wal_receiver_replay_backlog_bytes` and computed
by the server from two positions it holds at one instant.

The three timestamps stay because they answer a different question, the
freshness of the receiver's last contact. They are gauges because a timestamp
goes backwards when something is reset and a counter that goes backwards reads
as a reset. Their values are unchanged, still Unix seconds. Do not apply
`rate()` to them.

With the three positions gone, no metric this exporter publishes is taken
modulo 2^52.

`lag_time_seconds` is the age of the receiver's last report, not replication
lag. With replay paused and the standby 51514936 bytes behind, it stayed under
0.002 seconds for all 40 samples and never reached 0.1 once. On an idle primary
with a healthy standby it does the opposite, sawtoothing to 22.726 seconds
while the byte distance stays at zero. It is wrong in both directions, and
`latest_end_time` is already published for anyone who wants to compute an age
from it.

One of the removed metrics published nothing a reader could use.
`pg_custom_stat_subscription_received_lsn` selected a `pg_lsn` without
converting it, and a `pg_lsn` reaches the query engine as the string
`0/1FDF5FA0`, which it cannot parse into a number. Every real position was
dropped with one line at info level.

It was not silent in every case. A NULL in a column the file maps as a gauge
reaches `dbToFloat64(nil)`, which returns NaN rather than failing, so a
subscription with no received position published a NaN sample. A NaN is not a
number a dashboard can read either, and it is worse than a missing series,
because it looks like a measurement. Its replacement omits the series when
there is no position.

## Metrics lose the server label

The query engine stamps `server="host:port"` on everything it publishes. The
collectors do not, because the scraper already records which target a sample
came from.

So a query written as

```
pg_custom_publication_puballtables{server="db1:5432"}
```

matches nothing after the move, and one written as

```
sum by (server) (pg_stat_user_tables_n_live_tup)
```

groups by a label that is no longer there. Group by the scraper's own target
label instead, which is `instance` in a stock Prometheus.

## Two families are renamed on retirement

These are published by `queries-lr.yaml` and `queries-mr.yaml` today, under
names that differ from the collectors publishing the same measurement. When
those files are retired the old names go.

```
pg_statio_user_tables_heap_blks_hit    ->  pg_statio_user_tables_heap_blocks_hit
pg_statio_user_tables_heap_blks_read   ->  pg_statio_user_tables_heap_blocks_read
pg_statio_user_tables_idx_blks_hit     ->  pg_statio_user_tables_idx_blocks_hit
pg_statio_user_tables_idx_blks_read    ->  pg_statio_user_tables_idx_blocks_read
pg_statio_user_tables_toast_blks_hit   ->  pg_statio_user_tables_toast_blocks_hit
pg_statio_user_tables_toast_blks_read  ->  pg_statio_user_tables_toast_blocks_read
pg_statio_user_tables_tidx_blks_hit    ->  pg_statio_user_tables_tidx_blocks_hit
pg_statio_user_tables_tidx_blks_read   ->  pg_statio_user_tables_tidx_blocks_read
pg_replication_lag                     ->  pg_replication_lag_seconds
```

Updated 2026-12-29. The last pair has happened. `queries-mr.yaml` is removed,
so nothing publishes `pg_replication_lag` any more. The eight above it are
still pending, because `queries-lr.yaml` still ships.

Updated 2026-12-31. The eight have happened too. `queries-lr.yaml` is removed,
so nothing publishes the `_blks_` names any more. Every rename in this block
is now complete, which is why the pending half of
`TestRenamedMetricsStillExistOnBothSides` no longer exists.

## Twenty families stop being published twice

Twenty metric families are published by both engines today, under one name,
separated only by the `server` label. The measured detail is in
[metric-migration.md](metric-migration.md).

Updated 2026-12-31. This has happened. `queries-mr.yaml` took one of the
twenty on 2026-12-29 and `queries-lr.yaml` took the other nineteen on
2026-12-31. No family is published twice under one name any more, because
`queries-postgres-uptime.yml` is the only query file left and no collector
publishes `pg_postmaster_uptime_seconds`.

A query that pins `server` to the query engine's value stops matching. A query
that does not pin it stops returning two series per thing and starts returning
one, so any `sum` over such a family halves. It was double before.

## Cached custom-query samples carry the time they were collected

A query file with `cache_seconds` set used to republish its last result on
every scrape with no timestamp, so Prometheus recorded each as measured at
that scrape. With `cache_seconds: 60` and a five-second scrape, one
measurement became twelve samples at twelve different moments.

A cached sample now carries the time it was collected. Prometheus stores one
sample per series per timestamp, so a cached series gets a point per
collection rather than a point per scrape. A graph of one will have gaps where
it previously had a flat line, and that line was not data.

## Configuration that used to be accepted now stops the exporter

A configuration file named with `--config.file` that cannot be read or parsed
is now fatal. It used to log a warning and start on defaults, which with
database selection or limits in the file means an operator gets the opposite
of what they configured and one warning line to say so.

A key written with nothing after it is refused rather than treated as absent.
`monitoring.databases.include:` and `monitoring.databases.include: []` mean
opposite things, and the first is now an error rather than a guess.

Setting the same thing in both the configuration file and a deprecated flag is
refused, with a message naming both. That covers
`monitoring.databases.exclude` against `--exclude-databases`,
`monitoring.databases.include` against `--include-databases`, and
`limits.connections` against `--max-connections`.

## Two collectors are now on by default

`postmaster` and `stat_wal_receiver` shipped disabled. They are the built-in
replacements for query file namespaces, and a replacement that is off is not a
replacement, so both are enabled.

New series appear: one for `pg_postmaster_start_time_seconds`, and the wal
receiver family on a standby. On a primary the wal receiver view is empty and
the collector publishes nothing.

## The confirmed flush position is published for inactive slots

`pg_replication_slots_confirmed_flush_lsn_bytes` was published only for an
active slot. An inactive slot is the case an operator cares about, because it
is the one holding write-ahead log that nothing will confirm, so it is
published for every slot now.

More series appear, one per inactive slot. A query that assumed the presence
of this metric meant the slot was active has to read
`pg_replication_slots_active` instead.

## collect[] selects collectors at a different level

`collect[]=postgres.<name>` for a single collector becomes
`collect[]=postgres.collector.<name>`. The second level is now two group
names, `postgres.cluster` and `postgres.database`, and at the old level
`postgres.database` was both a group and the collector that reads
`pg_database`.

A `collect[]` value in the `postgres` namespace that selects nothing now
returns 400 with the reason. It used to return 200 with no metrics, which
Prometheus records as a healthy target that has nothing to report.

## The three last-success timestamps are removed

**Decided by Pep on 2026-12-10.**

| removed | replacement |
| --- | --- |
| `pg_collector_last_success_timestamp_seconds` | none |
| `pg_collector_database_last_success_timestamp_seconds` | none |
| `pg_exporter_database_last_success_timestamp_seconds` | none |

There is no replacement because there is nothing left to replace. A scrape
already reports what happened to every database and every collector it
touched, and when the last success was is a question Prometheus answers from
the series it already stores. An alert written on one of these becomes an
alert on the matching success or coverage series.

The retained state that served them went with them, which is most of what this
exporter remembered between scrapes.

## A collector the server cannot run no longer reports success

Three collectors return before running any SQL, because the server does not
have what they read: `stat_io` below PostgreSQL 16, and `replication` and
`stat_wal_receiver` on Aurora. Each returned no error, so each published
`pg_scrape_collector_success 1` for a collector that has never run. Two of the
three are on by default, so every Aurora server was reporting it.

| was published | is published now |
| --- | --- |
| `pg_scrape_collector_success{collector="stat_io"} 1` on PostgreSQL 15 | `pg_scrape_collector_unsupported{collector="stat_io",reason="version"} 1` |
| `pg_scrape_collector_success{collector="replication"} 1` on Aurora | `pg_scrape_collector_unsupported{collector="replication",reason="distribution"} 1` |
| `pg_scrape_collector_success{collector="stat_wal_receiver"} 1` on Aurora | `pg_scrape_collector_unsupported{collector="stat_wal_receiver",reason="distribution"} 1` |

An alert on `pg_scrape_collector_success == 0` is unaffected, since these
never were zero. A dashboard counting collectors that succeeded loses these
from its count on the servers that cannot run them, which is the correction.

### A fourth one, pointing the other way, 2026-12-13

The `aurora_replication` collector runs only on Aurora and reports unsupported
on everything else. It is enabled by default, so every server that is not
Aurora, which is nearly all of them, now publishes two more series on every
scrape:

```
pg_scrape_collector_unsupported{collector="aurora_replication",datname="",reason="distribution"} 1
pg_scrape_collector_duration_seconds{collector="aurora_replication",datname=""} 0.0001
```

Corrected 2026-12-14. This said one series. The three entries above it were
one series each, because those collectors already reported a duration and only
swapped success for unsupported. This is a new collector, so it brings its
duration series with it.

It is cluster-scoped, so it runs once per server and
`pg_collector_databases_unsupported` does not move because of it. That gauge
counts databases a database-scoped collector could not read, and a
cluster-scoped collector never reaches it.

Corrected 2026-12-15. This said the paragraph below is about the three
database-scoped collectors above. All three of those are cluster-scoped as
well, so the contrast was false in both directions. Nothing about them
belongs in the database coverage numbers either.

Nothing stops working. If you built a panel or an alert on
`pg_scrape_collector_unsupported` after the change above, it now has a
permanent hit on every standard PostgreSQL server, and the panel wants a
`collector!="aurora_replication"` filter or a count that expects one.

On Aurora it publishes `pg_replication_lag_seconds` and
`pg_replication_is_replica`, the same two names the `replication` collector
publishes elsewhere. `pg_replication_is_replica` is new on Aurora: the query
file this replaces published only the lag there. The HELP text on both comes
from `pg_replication.go` and describes the ordinary PostgreSQL meaning, so on
Aurora the text a dashboard shows is narrower than what the number is.
`docs/metric-catalog.md` has the full reading.

The lag also changes meaning on a cluster with more than one reader.
`queries-mr.yaml` took `MAX(replica_lag_in_msec)` across
`aurora_replica_status()`, which reports every instance, so each reader
published the worst lag anywhere in the cluster. The collector joins
`aurora_db_instance_identifier()` against `server_id` and publishes the
connected instance's own lag. On a cluster with one reader the two agree. On a
larger one, a reader that used to read 4 seconds because a different reader
was behind now reads its own figure, so an alert that fired on every reader at
once fires on one, and a panel showing per-reader lag falls.

Turn the collector off with `--no-collector.aurora_replication` if you have no
Aurora. Nothing else is lost by doing so.

A database with a database-scoped collector the server cannot run is counted
in the new `pg_collector_databases_unsupported` rather than in
`pg_collector_databases_scraped`, so the collector engine's coverage counts
read `scraped + failed + unsupported == attempted`.

A query that computed coverage as `scraped / attempted` now reads below 1 on
such a server, and `databases_unsupported` is what accounts for the
difference. A database where a collector also failed stays in
`databases_failed`.

Corrected 2026-12-15. The first sentence read "a database with one of these
selected", pointing at the collectors listed above, and all of those are
cluster-scoped. A cluster-scoped collector runs once per server and never
reaches the database counts, so none of them can move this gauge. What the
paragraph describes is real and applies to database-scoped collectors.

The custom-query engine is unchanged.

## Two index I/O counters lose the _total suffix, 2026-12-31

| old | new |
| --- | --- |
| `pg_statio_user_indexes_idx_blks_read_total` | `pg_statio_user_indexes_idx_blks_read` |
| `pg_statio_user_indexes_idx_blks_hit_total` | `pg_statio_user_indexes_idx_blks_hit` |

A metric here is named for the view and the column it reads. These two read
`idx_blks_read` and `idx_blks_hit` from `pg_statio_user_indexes`, and the same
two columns on `pg_statio_user_tables` were already published without the
suffix, so one spelling now covers both views.

The `statio_user_indexes` collector is off by default here and was off by
default in the exporter this one replaces, so a stock deployment never
published either name. That is not the same as nothing reading them. The old
exporter carries the collector behind `--collector.statio_user_indexes`, and
anyone who turned it on has queries to migrate.

Nothing in PMM reads either name. The search covered its dashboards and
alerting templates, and `pg_up` matches 57 files in the same tree, so it does
reach them.

The names were not chosen here. They arrived from prometheus-community's
postgres_exporter along with the collector, so a dashboard carried over from
there reads them too.

## Seven metrics are renamed to match their columns, 2026-12-31

Each one is published by a Go collector in the exporter this one replaces, so
each is something a dashboard or an alert can be reading today.

| old | new |
| --- | --- |
| `pg_replication_slot_slot_is_active` | `pg_replication_slots_active` |
| `pg_replication_slot_slot_current_wal_lsn` | `pg_replication_slots_current_wal_lsn_bytes` |
| `pg_replication_slot_slot_confirmed_flush_lsn` | `pg_replication_slots_confirmed_flush_lsn_bytes` |
| `pg_replication_slot_slot_restart_lsn` | `pg_replication_slots_restart_lsn_bytes` |
| `pg_stat_wal_receiver_last_msg_send_time` | `pg_stat_wal_receiver_last_msg_send_time_seconds` |
| `pg_stat_wal_receiver_last_msg_receipt_time` | `pg_stat_wal_receiver_last_msg_receipt_time_seconds` |
| `pg_stat_wal_receiver_latest_end_time` | `pg_stat_wal_receiver_latest_end_time_seconds` |

Updated 2026-12-31. Three of the names in the right-hand column lasted a day.
`pg_replication_slots_current_wal_lsn_bytes`,
`pg_replication_slots_confirmed_flush_lsn_bytes` and
`pg_replication_slots_restart_lsn_bytes` are absolute log positions, and the
section below replaces all three with two distances computed in PostgreSQL.
Anyone migrating from the left-hand column should read that section rather
than this table, which records what happened on 2026-12-30 and not where the
measurement ended up.

A metric here is named for the view and the column it reads. The slot names
broke that four ways at once. The subsystem was `replication_slot` and every
metric name then began with `slot_`, so the published name said `slot` twice
and the second one carried nothing. The view is `pg_replication_slots`,
plural, and the subsystem singularised it. The column `active` was published
as `slot_is_active`. And three of the four are distances in bytes, which the
collector already computes as `confirmed_flush_lsn - '0/0'`, while none of
their names said so and the other six byte-of-WAL metrics in the catalogue
all do.

`pg_replication_slot_slot_restart_lsn` is new here and the old exporter never
published it, so only the first three slot rows break an existing dashboard.

The three timestamps are seconds since the epoch. `pg_stat_subscription`
reads the same two columns, `last_msg_send_time` and `last_msg_receipt_time`,
and publishes them with `_seconds`. One exporter should not spell one column
two ways, and `pg_postmaster_start_time_seconds` ships under that spelling
and cannot change, so the three without the suffix are the ones that move.

### The flag moves with the metrics

`replication_slot` named the collector as well as the metrics, so
`--[no-]collector.replication_slot` is now
`--[no-]collector.replication_slots`, and a `collect[]` parameter asking for
`replication_slot` has to ask for `replication_slots`.

The old spelling is a startup error rather than a setting that is quietly
ignored:

```
pe: error: unknown long flag '--no-collector.replication_slot', try --help
```

### For the PMM team

One panel reads a renamed metric.
`dashboards/dashboards/PostgreSQL/PostgreSQL_Replication_Overview.json`
queries

```
max by (node_name,slot_name,slot_type) (pg_replication_slot_slot_is_active{...})
```

and wants `pg_replication_slots_active` instead. No other renamed metric
appears anywhere in that repository, in a dashboard or an alerting template.
The search was run over the `pmm` checkout, where `pg_up` matches 57 files,
so it does reach the dashboards.

## The slot metrics leave the query engine, 2026-12-31

The `pg_replication_slots` namespace is removed from the query engine's
built-in maps, which is the standing decision of 2026-11-21 that the query
engine collects no built-in metric at all, applied to one namespace.

Doing it now rather than in turn is a defect fix. On 2026-12-30 the collector
was renamed to publish `pg_replication_slots_active`, and the query engine's
namespace had been publishing a metric of that exact name all along, with
different labels and different help. Prometheus refuses to gather two
descriptors that share a name and disagree, so from that rename until this
change every scrape of a server with at least one replication slot returned a
gather error and dropped one of the two series. Which one it dropped varied
between scrapes. Nothing surfaced it: `pg_exporter_last_scrape_error` stayed
at 0 and the only trace was a log line.

### What goes

| metric | what happens to it |
| --- | --- |
| `pg_replication_slots_pg_wal_lsn_diff` | renamed to `pg_replication_slots_retained_wal_bytes`, which the collector computes the same way, in PostgreSQL, and publishes on standbys too. The first draft of this entry said to subtract two published positions instead, which is not the same number above 2^53 bytes of log and is why those positions no longer exist |
| `pg_replication_slots_active` | the duplicate copy goes. The collector publishes this name, and did before this change |

The `server` label the query engine added goes with them. A query that pinned
it stops matching. A query that did not stops returning two answers for one
slot.

### The labels change

The collector gains `datname`, which is the database a logical slot belongs
to. The query engine's copy called it `database`. The collector calls it
`datname` because that is the name every other collector here uses for the
database a sample describes, so slot series now join onto
`pg_stat_database_*` and the rest without a `label_replace` in the way.

`datname` is empty on a physical slot, which belongs to no database, and
`plugin` is empty there too, which reverts the change recorded above.
Prometheus treats an empty label value as the label being absent, so a query
matching `datname="somedb"` sees logical slots only, which is the set that
has a database.

Measured on PostgreSQL 19 with one slot of each kind:

```
pg_replication_slots_active{datname="",plugin="",slot_name="physlot2",slot_type="physical"} 0
pg_replication_slots_active{datname="postgres",plugin="pgoutput",slot_name="logslot",slot_type="logical"} 0
```

### Three positions become two distances

The collector published the server's current log position, the slot's
confirmed-flush position and its restart position, each as a byte offset from
the start of the log. All three are gone. Two distances replace them, both
computed in PostgreSQL:

| metric | what it is |
| --- | --- |
| `pg_replication_slots_retained_wal_bytes` | the log the slot is holding, from the server's current position back to the oldest position the slot still needs |
| `pg_replication_slots_flush_backlog_bytes` | the log the consumer has not confirmed, from the server's current position back to the last position it confirmed |

This applies a decision of 2026-12-12 that this collector never received. The
exporter does not keep absolute log positions to derive rates, it publishes
the byte distance, computed in SQL. PR #59 applied that to the WAL receiver
and removed three absolute positions there. These were the three that were
left.

The reason is not consistency. An absolute position is a byte offset from the
start of the log, and once a server has written 2^53 bytes, float64 cannot
represent every byte, so a distance worked out by subtracting two published
positions loses bytes. Measured on PostgreSQL 19, with a true 255 byte gap:

```
lifetime WAL written   PostgreSQL says   subtracting positions gives
up to 4 PB             255               255
8 PB                   255               256
2 EB                   255               0
```

PostgreSQL subtracts `pg_lsn` values in exact arithmetic, and the small result
converts to float64 without loss, so a distance computed in SQL has no such
limit at any log position.

### Rewriting a query

```
# before
pg_replication_slots_current_wal_lsn_bytes - pg_replication_slots_restart_lsn_bytes
# after
pg_replication_slots_retained_wal_bytes

# before
pg_replication_slots_current_wal_lsn_bytes - pg_replication_slots_confirmed_flush_lsn_bytes
# after
pg_replication_slots_flush_backlog_bytes
```

The absences carry over. `flush_backlog_bytes` is absent wherever
`confirmed_flush_lsn_bytes` was, which is every physical slot and any logical
slot nothing has consumed from. Both are absent on a standby in archive
recovery, which receives nothing and so has no position to measure from, and
that is where the old `current_wal_lsn_bytes` was absent.

The server's current log position is no longer published by this collector,
and no other collector publishes it. The query engine still does, as
`pg_stat_replication_pg_current_wal_lsn_bytes`, so nothing breaks today.

Removing it from here is right. It describes the server, not a slot, and this
collector repeated it on every slot row. The consequence is further off. When
the `pg_stat_replication` namespace is retired in its turn, that position goes
with it, and then a standby's byte lag cannot be computed on a primary at all,
because the `stat_replication` collector publishes each standby's write, flush
and replay positions and the distance needs the primary's current position to
subtract from.

So that retirement has a prerequisite. The `stat_replication` collector holds
the same three absolute positions this one just lost, and the same decision of
2026-12-12 applies to it unchanged. Converting it to three distances computed
in PostgreSQL removes the need for the primary's position, and removes the
float64 limit described above wherever a server has written more than 2^53
bytes of log. That is a compatibility change on three more published metrics
and is not made here. It is recorded against `pg_stat_replication` in
[metric-migration.md](metric-migration.md).

### What `active` means

Worth stating here because the name invites a wrong reading. It is 1 when a
consumer is connected to the slot at that instant and 0 otherwise. It is not
a health signal and not a validity signal, and 0 is the state to act on, not
the quiet one: a slot whose consumer has gone away keeps retaining
write-ahead log that nothing will ever confirm.

Measured on 19 by attaching `pg_receivewal` to a physical slot and killing
it. `active` went 0, then 1, then 0, while `restart_lsn` stayed where it was
and the log held behind the slot grew to 7846 kB.
## queries-lr.yaml is removed, 2026-12-31

The last of the three shipped query files. It published 28 metrics across
three namespaces, and every one of them had a built-in replacement before it
went.

| metric | what happens to it |
| --- | --- |
| `pg_stat_user_tables_seq_scan` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_seq_tup_read` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_idx_scan` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_idx_tup_fetch` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_tup_ins` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_tup_upd` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_tup_del` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_tup_hot_upd` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_live_tup` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_dead_tup` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_n_mod_since_analyze` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_last_vacuum` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_last_autovacuum` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_last_analyze` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_last_autoanalyze` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_vacuum_count` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_autovacuum_count` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_analyze_count` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_stat_user_tables_autoanalyze_count` | the duplicate copy goes, the `stat_user_tables` collector publishes the same name |
| `pg_statio_user_tables_heap_blks_read` | renamed to `pg_statio_user_tables_heap_blocks_read` |
| `pg_statio_user_tables_heap_blks_hit` | renamed to `pg_statio_user_tables_heap_blocks_hit` |
| `pg_statio_user_tables_idx_blks_read` | renamed to `pg_statio_user_tables_idx_blocks_read` |
| `pg_statio_user_tables_idx_blks_hit` | renamed to `pg_statio_user_tables_idx_blocks_hit` |
| `pg_statio_user_tables_toast_blks_read` | renamed to `pg_statio_user_tables_toast_blocks_read` |
| `pg_statio_user_tables_toast_blks_hit` | renamed to `pg_statio_user_tables_toast_blocks_hit` |
| `pg_statio_user_tables_tidx_blks_read` | renamed to `pg_statio_user_tables_tidx_blocks_read` |
| `pg_statio_user_tables_tidx_blks_hit` | renamed to `pg_statio_user_tables_tidx_blocks_hit` |
| `pg_custom_database_size_custom_bytes` | replaced by `pg_database_size_bytes` |

Nineteen of the twenty-eight were already published by the `stat_user_tables`
collector under the same name, so what ends for those is a double
publication, not a measurement. The two series differed only by the `server`
label the query engine adds. A query that pinned `server` to the file's value
stops matching. A query that did not pin it stops returning two series per
table and starts returning one, so a `sum` over such a family halves, and it
was double before.

Eight are renamed, because the collector spells the PostgreSQL column
`heap_blks_read` as `heap_blocks_read`. That spelling is itself being undone
in a separate change, after which these eight names are what they always
were and this table's middle column becomes the long way round to saying
nothing changed.

One is the last `pg_custom_` name that shipped. With this file gone, the
decision of 2026-11-21 that every metric beginning `pg_custom_` disappears is
carried out in full.

### It also removes the last false zero

The file selected `COALESCE(last_vacuum, '1970-01-01Z')` over four timestamp
columns, so a table that had never been vacuumed was published as the Unix
epoch rather than left out. The collector stopped doing that on 2026-12-29
and the file carried on doing it, so until now both answers were on the same
`/metrics` page under the same name. Measured on PostgreSQL 19 before the
retirement: the server reported NULL for `last_autovacuum` and
`last_autoanalyze` on the test table, the collector published nothing, and
the file published 0.

An alert written as `pg_stat_user_tables_last_autovacuum > 0 and (time() -
pg_stat_user_tables_last_autovacuum) > 60*60*24*10` keeps working. The `> 0`
guard was there to step around the epoch, and it now steps around nothing.

## Zero stops standing in for an unknown value, 2026-12-29

Four places published the number 0 where the server had given no answer. Each
row below now leaves the sample out instead. No metric is removed and no name
or label changes, so a series that had a real measurement before still has
one.

| metric | when it is now absent | what it published before |
| --- | --- | --- |
| `pg_replication_lag_seconds` | on a standby that has replayed no transaction yet, which includes a standby in archive recovery that has replayed nothing | 0, the same number a caught-up standby publishes |
| `pg_replication_slots_retained_wal_bytes`, `_flush_backlog_bytes` | on a standby in archive recovery, where the server reports no received position to measure from | 0, the start of the log, so the distance from a slot's restart position came out hugely negative. These two replaced the published positions on 2026-12-31 and the absence carries over to them |
| `pg_replication_slots_active` | where the server did not answer, which the documentation says does not happen | 0, the same number an inactive slot gets |
| `pg_stat_user_tables_last_vacuum`, `_last_autovacuum`, `_last_analyze`, `_last_autoanalyze` | on a table the operation has never run on, and on any table after its statistics are reset | the Unix epoch, dating the vacuum to the first of January 1970 |

The lag case came from `GREATEST`, which ignores a NULL argument rather than
returning one, so `GREATEST(0, now() - NULL)` was 0 rather than NULL. The
vacuum times came from `COALESCE(..., '1970-01-01Z')` in the query.

What to change. An alert of the form `time() - pg_stat_user_tables_last_vacuum
> threshold` used to fire for a table that had never been vacuumed, because
1970 is far in the past. It now matches nothing for that table. The matching
count is the direct way to ask the question, and `absent()` or `unless`
covers the rest. An alert on `pg_replication_lag_seconds` is unaffected unless
it was relying on the metric to be present on a standby that has replayed
nothing, where it was reading 0 and reporting health that had not been
measured.

The time and the count move together. Measured on PostgreSQL 19 over four
histories of one table: never vacuumed, which gives no time and a count of 0;
after a vacuum and an analyze, which gives a time and a count of 1 for each;
after `pg_stat_reset_single_table_counters`, which clears both; and after a
further vacuum followed by `pg_stat_reset`, which clears both again. That is
what the measurement covers. It is not a statement about every version or
every way statistics can be lost, so read the count as the place to ask
rather than as a guarantee derived from the timestamp.

## queries-mr.yaml is removed, 2026-12-29

The file published three metrics. Two of them are names a collector publishes
as well, so what goes there is the second copy rather than the measurement.

| metric | what happens | where the measurement is now |
| --- | --- | --- |
| `pg_replication_lag` | removed | `pg_replication_lag_seconds`, from the `replication` collector off Aurora and the `aurora_replication` collector on it |
| `pg_postmaster_start_time_seconds` | the duplicate copy goes, the metric stays | the `postmaster` collector, same name, no `server` label |
| `pg_database_size_bytes` | the duplicate copy goes, the metric stays | the `database` collector, same name and `datname` label, no `server` label |

Measured on PostgreSQL 19, scraping the exporter with the file enabled and
again without it. With it, `pg_database_size_bytes` arrived twice for each of
the four databases, once from the collector and once with
`server="127.0.0.1:5432"` attached, and `pg_postmaster_start_time_seconds`
arrived twice the same way. Without it, each arrived once, from the
collector. `pg_replication_lag` arrived only from the file and is the one
name that stops existing.

The bookkeeping series for the file go with it: everything labelled
`collector="custom_query.mr"`, which is the per-collector scrape duration,
error, database counts and `pg_up`.

### The lag is a different number, not only a different name

The file computed the lag from the timestamp of the last replayed transaction
whenever the server was in recovery. The collector reports zero when the
standby has caught up. On a caught-up standby with received and replayed
positions equal, the file reported 0.95 seconds and the collector reported 0,
both describing the same standby. The file was reporting the age of the last
transaction it replayed, which grows on an idle primary without anything
being behind.

An alert on "lag above a few seconds" will stop firing on idle standbys that
were never behind. That is the point of the change rather than a side effect
of it.

On Aurora the file selected a second query, and the `aurora_replication`
collector replaces it. Two differences are recorded in the Aurora section
below: the file wrapped the lag in `COALESCE(..., 0)` and the collector
leaves it absent, and the file took the maximum across the cluster where the
collector publishes the connected instance's own figure.

### What to change

A dashboard or alert using `pg_replication_lag` moves to
`pg_replication_lag_seconds` and should have its threshold rechecked, because
the number means something else.

A query that pinned `server` on the other two stops matching. A query that
did not pin it stops returning two series per thing and starts returning one,
so a `sum` over either family halves. It was double before.

## Where each of these lands

Everything above is merged to `main` except where an entry says otherwise.
None of it has shipped, because there has been no release, so an operator
moving to this exporter meets the whole list at once rather than one entry at
a time.
