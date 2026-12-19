# Changelog

## Unreleased

- **Memory is bounded while a large table or transaction is read.** Three causes, the last two in every connector:
  PostgreSQL's and SQL Server's snapshots held a whole table's rows before sending any; a batch to the sink was
  full at `max.batch.size` messages, each of up to 1,024 records; and the queue held sixteen times
  `max.queue.size`. A 1,500,000-row snapshot written to a file, peak memory of the process: PostgreSQL 11.7 GB →
  102 MB, SQL Server 2.0 GB → 79 MB, the same events in the same order and somewhat faster (one run each).
- **`cdc-read`**: one source table's rows with a projection and a predicate, streamed in chunks and decoded as the
  connector's snapshot decodes them, for all five databases (EKOS RFC 0308 §6, the lakehouse's scheduled loads).
  PostgreSQL, MySQL, MariaDB and Oracle are read in a read-only transaction. Live test:
  `conformance/scripts/read-live.sh`.
- `cdc-arrow` (source rows as Arrow in an Iceberg table's types) split from the Iceberg sink, and librdkafka made a
  feature of `cdc-sinks`, so a program that only reads tables builds without it.
- A pgvector column lands in a list of floats (it arrives as text).
- SQL Server: when the snapshot's table locks deadlock with the capture job (error 1205) they are taken again, up to
  ten times; nothing has been read or sent by then. The connector used to stop.
- Iceberg sink: signs in to the REST catalog again when it refuses the token (HTTP 401/403), and retries. Polaris's
  OAuth2 tokens expire after an hour, which stopped a long-running connector (found streaming Dolibarr, EKOS RFC
  0325); the stop was safe — the offset is stored only after a commit — but needed a restart.
- **MySQL and MariaDB connectors** (`io.debezium.connector.mysql.MySqlConnector`,
  `io.debezium.connector.mariadb.MariaDbConnector`, EKOS RFC 0306). ekos-cdc registers as a replica and reads
  the row-based binlog (`mysql` 28 / `mysql_common`, spike P3.1); MariaDB's own GTID events are read by the
  connector. Binlog rows carry columns by position only: the structure of every table at every position comes
  from replaying DDL through EKOS's `ekos-ddl-replay`, recorded in the schema history so a restart decodes
  older rows with the structure they were written with. Snapshot under `FLUSH TABLES WITH READ LOCK` held only
  to start a consistent-snapshot transaction, Debezium's snapshot schema-change events, schema-change events
  while streaming, offsets in Debezium's fields (`file`, `pos`, `gtids`, `event`, `row`) so a Debezium offset is
  imported as written, and Debezium's type map in every handling mode (binary JSON rendered as Debezium writes
  it). 16 conformance scenarios identical to Debezium 3.7.1 live on MySQL 8.4 and 16 on MariaDB 11.4; `golden`
  mode for both in CI. `preflight` checks the binlog settings, grants and per-table column types.
- End to end: Sakila into ekos-lakehouse bronze through `lakehouse cdc run`, on MySQL 8.4 (15 tables streamed,
  `address` batch for its geometry column) and on MariaDB 11.4 (16 streamed), 16 of 16 reconciled green with
  the control on each after inserts, updates, hard deletes and a savepoint rolled back.
- MySQL heartbeats move the offset on a quiet source (the binlog's end, outside a transaction).
- Harness: MySQL and MariaDB database seams; a scenario's MySQL statements run on MariaDB unless it gives its
  own. Snapshot marker rules count only data events (MySQL's snapshot writes schema-change events marked
  `true`); snapshot positions and times are masked by the source block's marker.
- Iceberg sink: MySQL and MariaDB positions (binlog file sequence and position), `db` as the schema.
- Conformance: PostgreSQL's `toast` scenario commits each transaction in its own millisecond (CI's golden
  run failed when two commits shared one).

- **PostgreSQL connector** (`io.debezium.connector.postgresql.PostgresConnector`, EKOS RFC 0307). It reads a
  logical replication slot with `pgoutput` through the replication protocol (Supabase's `rust-postgres`
  fork, pinned; spike P3.2 chose it over the ETL pipeline, whose events lack each change's LSN). The
  snapshot is read inside the slot's exported snapshot; tables are compiled from each `RELATION` message,
  so columns added, dropped or retyped while streaming decode right. Every replica identity, unchanged
  TOAST (filled from a `FULL` old row, else the placeholder), `TRUNCATE`, logical decoding messages, and
  Debezium's type map in every handling mode, with column defaults. 19 conformance scenarios identical to
  Debezium 3.7.1 live (13 of PostgreSQL's own); `golden` mode in CI. `preflight` checks `wal_level`,
  `REPLICATION`, slots, `max_slot_wal_keep_size`, publication rights, `SELECT` and each table's replica
  identity; `import --from-debezium` takes over a Debezium connector's slot and offset.
- Preflight's per-table check `generated columns of <schema.table> (optional)`: virtual generated columns
  are never in the WAL, stored ones only with PostgreSQL 18's `publish_generated_columns = stored`. A slot
  in use is reported without blocking (it may be the running connector's).
- A quiet slot moves on: outside a transaction each status update asks for a keepalive, whose `wal_end`
  becomes the confirmed position.
- Iceberg sink: PostgreSQL arrays land in list columns (`list<string>`, numbers, booleans, decimals);
  PostgreSQL's position is the `sequence` head.
- End to end: Pagila (PostgreSQL 18.6) into ekos-lakehouse bronze through `lakehouse cdc run`, 14 tables
  streamed and 2 batch (a virtual generated column, pgvector), 16 of 16 reconciled green with the
  control after inserts, updates and hard deletes, the partitioned `payment` included.
- The pipeline records the offset it stored last (`Metrics::offset_stored`), so a PostgreSQL slot is
  confirmed only past what was stored (RFC 0307 §4).
- **SQL Server connector** (`io.debezium.connector.sqlserver.SqlServerConnector`, EKOS RFC 0305). It reads
  SQL Server's CDC change tables in `direct` (Debezium 3.7's default) or `function` mode, with
  `database.names` (one offset and snapshot per database), the five `snapshot.isolation.mode` values with
  Debezium's locking, capture-instance switching with `ALTER` schema-change events, and Debezium's type map
  in every handling mode. Pure-Rust TDS (`tiberius`, rustls): no native client. 29 conformance scenarios,
  6 shared with Oracle, identical to Debezium 3.7.1 live; `golden` mode runs in CI with a SQL Server
  container. `preflight` checks CDC, the Agent, grants, capture instances against the table's columns,
  types it does not capture and partial keys, and prints the DBA script; `import --from-debezium` takes
  Debezium's per-database offsets. Not yet: incremental snapshots, heartbeats, Entra ID logins.
- The AdventureWorks end-to-end demo (`demo/adventureworks/`): Kafka and Iceberg bronze from one
  configuration, reconciled table by table (68 of 68).
- Contract changes for a second connector (RFC 0305 §11): topics may carry the database
  (`EnvelopeBuilder::topic_includes_database`); the binary picks the connector by `connector.class`; the
  conformance harness has a database seam (`--database oracle|sqlserver`, per-database SQL in a scenario);
  the Iceberg sink reads SQL Server's commit LSN as its position.
- Iceberg sink (`ekos.sink.type=iceberg`, EKOS RFC 0303). It appends to ekos-lakehouse bronze tables
  through an Iceberg REST catalog, is idempotent by position (the table property `ekos-cdc.progress`,
  committed with the data), and loads a table's snapshot in one commit. Columns can be added, ignored
  or stopped on.
- Incremental snapshots through the signal table (`signal.data.collection`,
  `incremental.snapshot.chunk.size`; `execute-snapshot` and `stop-snapshot`, EKOS RFC 0304). They follow
  Debezium's watermark windows and its event shape, are compared with Debezium in the new
  `incremental-snapshot` scenario, and resume after a restart (`ekos_incremental` in the offset).
  `preflight` checks the `INSERT` grant on the signal table.
- An interrupted snapshot restarts at its own SCN when the database can still read it.
- `ekos.progress.file`: progress lines for a supervisor (counts and positions only).
- `preflight --json`.
- `${env:…}` and `${file:…}` placeholders are resolved inside a longer value too.
- A schema-change event takes `user_name` from its transaction when LogMiner left the DDL row without
  one (intermittent on `ddl-add-column`).

## 0.1.0 — 2026-12-15

First release: the Oracle connector on LogMiner (EKOS RFC 0300–0302).

- Snapshot (`initial`, `initial_only`, `no_data`/`schema_only`, `when_needed`, `never`) and streaming from
  Oracle 19c and later, CDB/PDB and non-CDB, through LogMiner with the online catalog.
- Debezium 3.7.1-compatible events: envelope, keys, tombstones, primary-key updates, logical types for every
  Oracle type in RFC 0302 §6, `decimal.handling.mode`, `time.precision.mode`, `binary.handling.mode`,
  `interval.handling.mode`, schema-change events with `DBMS_METADATA` DDL text and `tableChanges`.
- Schema history versioned by SCN, with a decoder for Oracle's storage formats, so rows LogMiner returns
  undecoded after DDL (`COL n` / `HEXTORAW`) are still emitted correctly.
- Transaction buffer with spill to disk; at-least-once delivery with exact resume inside a transaction;
  offsets with Debezium's keys; `import --from-debezium`.
- Sinks: stdout, file, Kafka (idempotent producer), HTTP. Prometheus metrics with Debezium's names,
  `/healthz`, `/readyz`.
- `preflight` (checks and the DBA script), `validate`, `offsets`, `keys`.
- Conformance harness `cdc-conf` (live, record, golden, perf) with 16 scenarios and Debezium 3.7.1
  recordings.
