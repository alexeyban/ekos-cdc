# Configuration

ekos-cdc reads a Debezium connector configuration: a `.properties` file, Kafka Connect's JSON
(`{"name": …, "config": {…}}` or a flat object) or TOML with the same keys. Any key can be overridden
by an environment variable: `EKOS_CDC_` + the key in upper case with `_` for `.`
(`EKOS_CDC_DATABASE_PASSWORD` sets `database.password`). A value of `${env:NAME}` or `${file:/path}` is
read from the environment or a file when used, so secrets need not be in the file.

Every key is classified at start-up (`ekos-cdc validate --config …` prints each one, `ekos-cdc keys`
the whole table):

| Class | Behaviour |
| --- | --- |
| Supported | Same meaning and default as Debezium 3.7 |
| Mapped | Accepted, routed to the ekos-cdc equivalent |
| Not applicable | Accepted with a warning; no effect |
| Unsupported / unknown | Start-up fails and lists them; `--allow-unsupported` downgrades to warnings |

## Debezium keys (Oracle)

The SQL Server connector's keys are in [their own section](#sql-server).

| Key | Default | Notes |
| --- | --- | --- |
| `connector.class` | — | `io.debezium.connector.oracle.OracleConnector` (this table) or `io.debezium.connector.sqlserver.SqlServerConnector` ([SQL Server](#sql-server)) |
| `topic.prefix` | — | Required |
| `database.hostname`, `database.port`, `database.dbname` | —, 1521, — | Or `database.url` (`//host:port/service`, a TNS alias, or a `jdbc:oracle:thin:@…` URL) |
| `database.user`, `database.password` | — | Required |
| `database.pdb.name` | — | Set for a CDB; mining runs in `CDB$ROOT`, reads and snapshots in the PDB |
| `database.connection.adapter` | `logminer` | Only `logminer` |
| `table.include.list`, `table.exclude.list`, `schema.include.list`, `schema.exclude.list` | — | Anchored, case-insensitive regular expressions, as Debezium. The include list's order is the snapshot's table order |
| `column.include.list`, `column.exclude.list` | — | Excluded columns never leave the process |
| `message.key.columns` | — | `SCHEMA.TABLE:COL1,COL2;…` |
| `snapshot.mode` | `initial` | `initial`, `initial_only`, `no_data` (alias `schema_only`), `when_needed`, `never` |
| `decimal.handling.mode` | `precise` | `precise`, `double`, `string` |
| `time.precision.mode` | `adaptive` | `adaptive`, `adaptive_time_microseconds`, `connect` |
| `binary.handling.mode` | `bytes` | `bytes`, `base64`, `base64-url-safe`, `hex` |
| `interval.handling.mode` | `numeric` | `numeric` (`MicroDuration`), `string` |
| `tombstones.on.delete` | `true` | |
| `skipped.operations` | `t` | `c`, `u`, `d`, `t`, or `none` |
| `include.schema.changes` | `true` | Schema-change events on the `<topic.prefix>` topic |
| `schema.history.internal.store.only.captured.tables.ddl` | `false` | `false`: history and schema-change events cover every table of the captured schemas (Debezium's default) |
| `lob.enabled` | `false` | `true` is not supported in v1; LOB columns carry `unavailable.value.placeholder` when the redo does not hold their value, as Debezium does by default |
| `unavailable.value.placeholder` | `__debezium_unavailable_value` | |
| `heartbeat.interval.ms` | `0` | Heartbeats on `__debezium-heartbeat.<prefix>` |
| `signal.data.collection` | — | The signal table, `DB.SCHEMA.TABLE` (the PDB's name in a CDB), with `ID VARCHAR2(42)`, `TYPE VARCHAR2(32)`, `DATA VARCHAR2(2048)`. It must be captured, and the capture user needs `INSERT` on it. `execute-snapshot` (type `incremental`) and `stop-snapshot` are acted on (EKOS RFC 0304) |
| `incremental.snapshot.chunk.size` | 1024 | Rows per incremental snapshot chunk |
| `signal.enabled.channels` | `source` | Only the signal table |
| `log.mining.strategy` | `online_catalog` | `online_catalog` or `hybrid` (the same here: the hybrid decoder is always on) |
| `log.mining.batch.size.default` / `.min` / `.max` | 20000 / 1000 / 100000 | SCNs per mining window; the window grows while behind and shrinks at the head |
| `log.mining.sleep.time.default.ms` / `.max.ms` | 1000 / 3000 | Wait when caught up |
| `log.mining.flush.table.name` | `LOG_MINING_FLUSH` | Created in the capture user's schema; a commit to it before each window makes LGWR write the redo buffer |
| `log.mining.archive.destination.name` | — | Which archive destination to read |
| `log.mining.include.redo.sql` | `false` | Puts `SQL_REDO` in `source.redo_sql` |
| `event.processing.failure.handling.mode` | `fail` | `fail`, `warn`, `skip` |
| `max.batch.size`, `max.queue.size`, `poll.interval.ms`, `offset.flush.interval.ms` | 2048, 8192, 500, 1000 | |
| `query.fetch.size` | 10000 | Fetch array size for `V$LOGMNR_CONTENTS` |
| `key.converter.schemas.enable`, `value.converter.schemas.enable` | `true` | JSON with or without `schema` |
| `offset.storage.file.filename` | `ekos-cdc.offsets.json` | Mapped: the offset file |
| `schema.history.internal.file.filename` | `ekos-cdc.schema-history.jsonl` | Mapped: the schema-history file |

Accepted without effect (Kafka Connect and Debezium tuning that has no counterpart): `tasks.max`,
`key.converter`, `value.converter`, `schema.history.internal.kafka.*`, `topic.creation.*`,
`log.mining.buffer.type`, `log.mining.query.filter.mode`, `snapshot.max.threads`, `snapshot.fetch.size`,
`snapshot.locking.mode`, `provide.transaction.metadata`, and a few more
(`ekos-cdc keys`). Unsupported: `transforms.*`, `predicates.*`, `converters.*`, `post.processors.*`.

## ekos-cdc's own keys

All under `ekos.`, so they never collide with Debezium's.

| Key | Default | |
| --- | --- | --- |
| `ekos.sink.type` | `stdout` | `stdout`, `file`, `kafka`, `http`, `iceberg` |
| `ekos.sink.file.path` | — | JSON lines `{"topic","key","value","headers"}` |
| `ekos.sink.kafka.*` | — | Passed to librdkafka without the prefix: `ekos.sink.kafka.bootstrap.servers`, `ekos.sink.kafka.security.protocol`, … The producer is idempotent with `acks=all` |
| `ekos.sink.http.url`, `ekos.sink.http.timeout.ms`, `ekos.sink.http.retries` | —, 60000, 5 | One POST per event, body = the value, header `X-Topic` |
| `ekos.progress.file` | — | One JSON line per stored offset: the offset, events per topic since the last line, lag. Counts only, never a row value (EKOS RFC 0303 §6) |
| `ekos.offset.mid.transaction` | `true` (`false` with `iceberg`) | Store an offset between the 1,024-event chunks of a large transaction |
| `ekos.buffer.memory.limit` | 256 MiB | Transaction buffer in memory; above it the largest transaction spills |
| `ekos.buffer.spill.dir` | `$TMPDIR/ekos-cdc-spill` | |
| `ekos.buffer.spill.limit` | 64 GiB | Above it the connector stops, naming the transaction |
| `ekos.metrics.listen` | — | `host:port` for `/metrics` (Prometheus), `/healthz`, `/readyz` |
| `ekos.ready.max.lag.ms` | 60000 | `/readyz` is ready when streaming and the lag is below this |

## The Iceberg sink (`ekos.sink.type=iceberg`)

Appends every change to an Iceberg table through a REST catalog (Polaris, Lakekeeper, …), in the
shape of an ekos-lakehouse bronze table: the source columns plus `_ekos_loaded_at`, `_ekos_run_id`,
`_ekos_source_lsn` (the commit SCN, or the snapshot SCN) and `_ekos_op` (`load`, `upsert` or
`delete`). The latest row per key whose `_ekos_op` is not `delete` is the table's current state.
EKOS RFC 0303 is the design.

| Key | Default | |
| --- | --- | --- |
| `ekos.sink.iceberg.catalog.*` | — | Iceberg REST catalog properties without the prefix: `uri` (required), `warehouse`, `credential`, `scope`, `rest.auth.type`, `header.<name>`, `s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key`, `s3.region`, `s3.path-style-access`. `${env:NAME}` works inside a value |
| `ekos.sink.iceberg.namespace` | `bronze_{schema}` | `{schema}` and `{table}` are replaced; lower case |
| `ekos.sink.iceberg.table` | `{table}` | |
| `ekos.sink.iceberg.create.tables` | `false` | Create a missing table from the event's schema |
| `ekos.sink.iceberg.evolve` | `add` | A source column the table lacks: `add` it, `ignore` it (the table's owner adds columns; the schema is read again at most once a minute), or `stop` |
| `ekos.sink.iceberg.max.buffered.records` | 100000 | Commit before more are held |
| `ekos.sink.iceberg.snapshot.chunk.rows` | 50000 | Snapshot rows per write to a data file |
| `ekos.sink.iceberg.run.id` | the run id | `_ekos_run_id` |
| `ekos.sink.iceberg.exclude` | — | `SCHEMA.TABLE`s whose events are not written (the signal table) |

Rows are committed per table on every offset store (`offset.flush.interval.ms`, 10 s by default with
this sink) and once per table at the end of its snapshot. Each commit sets the table property
`ekos-cdc.progress` in the same Iceberg transaction. After a crash the replay drops every event a
table already holds, so bronze gets each change once. An interrupted snapshot restarts at its SCN, and
tables already committed are not loaded again. A write error stops the process; restart it.

An unconstrained Oracle `NUMBER` holds up to 40 digits. Written to `decimal(p, s)`, it is rounded half
up to the column's scale, as a batch load's cast does. A LOB column a change did not carry
(`lob.enabled` is not supported) is written as `NULL`.

## SQL Server

`connector.class=io.debezium.connector.sqlserver.SqlServerConnector` (EKOS RFC 0305). The connector reads
SQL Server's own change tables, as Debezium's does: a DBA enables CDC on the database
(`sys.sp_cdc_enable_db`) and on each table (`sys.sp_cdc_enable_table`), and SQL Server Agent's capture job
fills the change tables. `ekos-cdc preflight` checks all of it and prints the statements. The driver is
pure Rust (`tiberius`): no native client library is needed.

| Key | Default | Notes |
| --- | --- | --- |
| `database.hostname`, `database.port` | —, 1433 | |
| `database.instance` | — | A named instance, resolved through the SQL Server Browser (UDP 1434); then `database.port` is not needed |
| `database.user`, `database.password` | — | A SQL login (Entra ID and Kerberos: not yet) |
| `database.names` | — | The databases to capture, comma-separated. Each has its own snapshot and offset; topics are `<topic.prefix>.<database>.<schema>.<table>` |
| `database.encrypt` | `true` | TLS for the whole session. With `false` only the login is encrypted and the server certificate is not validated, as mssql-jdbc does |
| `database.trustServerCertificate` | `false` | With `encrypt=true`, accept the server's certificate without validating it |
| `database.applicationIntent` | `ReadWrite` | `ReadOnly` for an Always On readable secondary (untested) |
| `driver.encrypt`, `driver.trustServerCertificate` | — | The same two settings under Debezium's driver pass-through names; other `driver.*` keys are refused |
| `table.include.list`, `table.exclude.list`, `schema.include.list`, `schema.exclude.list` | — | `schema.table` regular expressions, anchored, case-insensitive |
| `column.include.list`, `column.exclude.list` | — | `schema.table.column` |
| `message.key.columns` | — | `schema.table:col1,col2;…` (or with the database in front) |
| `snapshot.mode` | `initial` | `initial`, `initial_only`, `no_data` (alias `schema_only`), `when_needed`, `never` |
| `snapshot.isolation.mode` | `repeatable_read` | `read_uncommitted`, `read_committed`, `repeatable_read`, `snapshot`, `exclusive`, with Debezium's locking: `repeatable_read` and `exclusive` lock each table (`TABLOCKX`) while the snapshot LSN and the schema are read; `exclusive` keeps the locks to the end; `snapshot` needs `ALLOW_SNAPSHOT_ISOLATION ON` |
| `snapshot.lock.timeout.ms` | 10000 | `SET LOCK_TIMEOUT` for those locks |
| `data.query.mode` | `direct` | `direct` reads the change tables (joined with `cdc.lsn_time_mapping`); `function` calls `cdc.fn_cdc_get_all_changes_<instance>`. Debezium 3.7's default is `direct` |
| `max.iteration.transactions` | 500 | Transactions read per pass and database; `0` reads up to the maximum LSN |
| `poll.interval.ms` | 500 | Wait when no database has new changes |
| `decimal.handling.mode`, `time.precision.mode`, `binary.handling.mode` | `precise`, `adaptive`, `bytes` | As for Oracle; `money` / `smallmoney` are decimals (19,4) / (10,4) |
| `tombstones.on.delete`, `skipped.operations`, `include.schema.changes`, `unavailable.value.placeholder` | as Debezium | The placeholder marks an unchanged LOB column in an update's before image |
| `schema.history.internal.store.only.captured.tables.ddl` | `false` | `false`: the snapshot describes every table of the database |

Not yet in the SQL Server connector: incremental snapshots and the signal table (`signal.*`,
`incremental.snapshot.*` are refused by name), heartbeats, the transaction metadata topic. Accepted without
effect: `streaming.fetch.size`, `query.fetch.size`, `snapshot.fetch.size`, `snapshot.max.threads`,
`incremental.snapshot.option.recompile`, `provide.transaction.metadata`, `event.processing.failure.handling.mode`.

Column types `geography`, `geometry`, `hierarchyid` and `sql_variant` are not captured: `preflight` names
the columns and the `column.exclude.list` entry that leaves them out. A column added to a table after its
capture instance was created is absent from events until a second capture instance exists (Debezium too);
`preflight` lists such columns with the statement that creates the second instance, and the connector
switches to it at its start LSN with an `ALTER` schema-change event.

What is measured against Debezium, and the behaviours matched, are in [COMPATIBILITY.md](../COMPATIBILITY.md).

## PostgreSQL

`connector.class=io.debezium.connector.postgresql.PostgresConnector` (EKOS RFC 0307). The connector reads a
logical replication slot with `pgoutput` through the replication protocol, in pure Rust (no native client).
`wal_level=logical` is needed; `ekos-cdc preflight` checks it and everything else and prints the statements.

| Key | Default | Notes |
| --- | --- | --- |
| `database.hostname`, `database.port`, `database.dbname` | —, 5432, — | |
| `database.user`, `database.password` | — | A role with `REPLICATION` |
| `database.sslmode` | `prefer` | `disable` and `prefer` (connects without TLS); others are refused for now |
| `plugin.name` | `decoderbufs` | Must be `pgoutput` |
| `slot.name` | `debezium` | Created at first start (with an exported snapshot when one is taken) |
| `slot.drop.on.stop` | `false` | |
| `publication.name` | `dbz_publication` | |
| `publication.autocreate.mode` | `all_tables` | `all_tables` (needs a superuser), `filtered` (the captured tables; an existing publication is altered only when its tables differ), `no_tables`, `disabled` |
| `table.include.list`, `table.exclude.list`, `schema.include.list`, `schema.exclude.list` | — | `schema.table` regular expressions, anchored, case-insensitive |
| `column.include.list`, `column.exclude.list` | — | `schema.table.column` |
| `message.key.columns` | — | `schema.table:col1,col2;…`, column names matched without regard to case |
| `message.prefix.include.list`, `message.prefix.exclude.list` | — | Logical decoding messages (`pg_logical_emit_message`) on `<topic.prefix>.message` |
| `snapshot.mode` | `initial` | `initial`, `initial_only`, `no_data`, `when_needed`, `never`, `always` |
| `decimal.handling.mode`, `time.precision.mode`, `binary.handling.mode`, `interval.handling.mode` | `precise`, `adaptive`, `bytes`, `numeric` | Debezium's values; `NaN` and infinities in `numeric` are null in `precise` mode, as Debezium writes them |
| `unavailable.value.placeholder` | `__debezium_unavailable_value` | An unchanged TOAST value when the replica identity is not `FULL` |
| `skipped.operations` | `t` | `TRUNCATE` events are skipped unless `t` is removed (`none`) |
| `status.update.interval.ms` | 10000 | Standby status updates: the slot is confirmed only to the last offset the pipeline stored |

**Partitioned tables.** `pgoutput` publishes a partitioned table's changes under each leaf partition's
name unless the publication sets `publish_via_partition_root = true`. Capture the root (`public.payment`)
and create the publication with that option (a DBA does, then `publication.autocreate.mode=filtered`
leaves it alone because it already lists the captured tables): the snapshot reads the root, and streamed
changes carry the root's name.

**Generated columns** are not in the write-ahead log unless published. A virtual one (PostgreSQL 18's
default) never is: it is computed on read. A stored one is published from PostgreSQL 18 with
`ALTER PUBLICATION … SET (publish_generated_columns = stored)`. Preflight reports each captured table with
an unpublished generated column as `generated columns of <schema.table> (optional)`; ekos-lakehouse keeps
such a table in a batch mode.

**A quiet slot.** Outside a transaction ekos-cdc asks the server for a keepalive with each status
update and stores its `wal_end` as the confirmed position: the slot releases WAL on a source whose
captured tables do not change, and a reconcile waiting for the current WAL position sees it reached.

## MySQL and MariaDB

`connector.class=io.debezium.connector.mysql.MySqlConnector`, or
`io.debezium.connector.mariadb.MariaDbConnector` for MariaDB (EKOS RFC 0306). ekos-cdc registers as a replica
and reads the binlog, in pure Rust (no native client). The binlog must be row-based with full row images;
`ekos-cdc preflight` checks it and everything else and prints the statements.

| Key | Default | Notes |
| --- | --- | --- |
| `database.hostname`, `database.port` | —, 3306 | |
| `database.user`, `database.password` | — | `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`; `RELOAD` for the snapshot's global read lock |
| `database.server.id` | — | Required: the replica id, unique among the server's replicas |
| `database.ssl.mode` | `preferred` | `disabled` and `preferred` (connects without TLS); others are refused for now |
| `database.include.list`, `database.exclude.list` | — | Database regular expressions |
| `table.include.list`, `table.exclude.list` | — | `database.table` regular expressions; the snapshot reads tables in this list's order |
| `column.include.list`, `column.exclude.list` | — | `database.table.column` |
| `message.key.columns` | — | `database.table:col1,col2;…` |
| `snapshot.mode` | `initial` | `initial`, `initial_only`, `no_data` (`schema_only`), `when_needed`, `never`, `always` |
| `decimal.handling.mode`, `time.precision.mode`, `bigint.unsigned.handling.mode`, `binary.handling.mode` | `precise`, `adaptive_time_microseconds`, `long`, `bytes` | Debezium's values; `long` wraps `BIGINT UNSIGNED` above 2⁶³ as Java does |
| `include.schema.changes` | `true` | Schema-change events on `<topic.prefix>` |
| `skipped.operations` | `t` | MySQL writes no truncate event either way |
| `schema.history.internal.file.filename` | `ekos-cdc.schema-history.jsonl` | The DDL statements applied, with their positions |

**The schema history.** Binlog rows carry columns by position only, so ekos-cdc keeps each table's
structure by replaying DDL (EKOS's `ekos-ddl-replay`), and records every statement with its binlog
position. A restart rebuilds the structure as it was at the stored offset. A statement the model does not
understand marks the tables it names as of unknown structure: their rows stop the connector with a message
asking for a new snapshot, rather than being decoded with a stale structure.

**The snapshot** takes `FLUSH TABLES WITH READ LOCK` just long enough to start a consistent-snapshot
transaction and read the binlog position and each table's `SHOW CREATE TABLE`, then reads the rows with the
lock released. Without `RELOAD` it runs without the lock and says so.

**A quiet source.** The server sends a heartbeat after a second without events; outside a transaction
ekos-cdc stores its position as the offset, so a reconcile waiting for the binlog's end sees it reached.

**Foreign-key cascades are not in the binlog.** InnoDB applies `ON DELETE CASCADE` / `SET NULL` inside the
storage engine and writes no row event for the child rows, so no binlog reader (Debezium included) sees
them. A table whose rows change only through a cascade needs a batch mode, or the cascade written as
statements.

**Not supported yet:** compressed transactions (`binlog_transaction_compression=ON`), partial JSON
updates (`binlog_row_value_options=PARTIAL_JSON`), spatial and `VECTOR` columns (left out of the events,
reported by preflight), MySQL 8.4's tagged GTIDs, heartbeat action queries, incremental snapshots.
