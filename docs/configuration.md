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

## Debezium keys

| Key | Default | Notes |
| --- | --- | --- |
| `connector.class` | — | Must be the Oracle connector (`io.debezium.connector.oracle.OracleConnector`) |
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
