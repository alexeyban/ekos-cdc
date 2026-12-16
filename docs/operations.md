# Operations

## State

Two files, both next to where you run ekos-cdc unless configured:

| File | Key | Contents |
| --- | --- | --- |
| `ekos-cdc.offsets.json` | `offset.storage.file.filename` | The position, in Kafka Connect's layout with Debezium's keys. Written atomically |
| `ekos-cdc.schema-history.jsonl` | `schema.history.internal.file.filename` | Every captured table's structure, versioned by SCN; appended and synced |

Keep both together. Without the history an offset cannot be used (ekos-cdc refuses to guess a table's
structure); without the offset ekos-cdc snapshots again per `snapshot.mode`.

`ekos-cdc offsets show` prints the position; `offsets reset` removes it; `offsets set --scn N` moves it.

## Delivery

At-least-once. Records go to the sink in batches; the offset is written only after the sink has
acknowledged every record before it. After a crash ekos-cdc resumes at the oldest transaction that was
still open, skips every commit it already delivered, and inside a partly delivered transaction skips the
events already delivered. A repeat is possible only for the last unacknowledged batch.

## Metrics and health

With `ekos.metrics.listen=0.0.0.0:9404`: `/metrics` (Prometheus text), `/healthz` (the process is up),
`/readyz` (streaming and lag under `ekos.ready.max.lag.ms`). Metrics follow Debezium's JMX names in snake
case: `ekos_cdc_milliseconds_behind_source`, `ekos_cdc_total_number_of_events_seen`,
`ekos_cdc_number_of_committed_transactions`, `ekos_cdc_number_of_rolled_back_transactions`,
`ekos_cdc_number_of_active_transactions`, `ekos_cdc_queue_remaining_capacity`, `ekos_cdc_rows_scanned`,
`ekos_cdc_snapshot_running`, `ekos_cdc_snapshot_completed`, `ekos_cdc_streaming`, plus
`ekos_cdc_buffer_memory_bytes`, `ekos_cdc_last_mining_window_ms`, `ekos_cdc_current_scn`,
`ekos_cdc_records_written`, `ekos_cdc_sink_errors`.

Logs go to stderr; `--log-format json` for structured logs; `EKOS_CDC_LOG=debug` for every mining window.

## Failure behaviour

| Situation | Behaviour |
| --- | --- |
| Sink unavailable | Retries with back-off; mining pauses through back-pressure; nothing is dropped |
| Database connection lost | The process exits with the error; run it under a supervisor (systemd, Kubernetes) and it resumes from the offset |
| Position no longer in any log | Stops naming the SCN; `snapshot.mode=when_needed` takes a new snapshot instead |
| A value that cannot be converted | `event.processing.failure.handling.mode`: `fail` (default), `warn`, `skip` |
| No schema for a row | Stops; never guesses a structure |
| A transaction larger than memory | Spills to `ekos.buffer.spill.dir`; above `ekos.buffer.spill.limit` it stops naming the transaction |
| Table changed definition right before a snapshot (ORA-01466) | Waits and takes a newer snapshot SCN, up to 30 s |
| An online log archived and reused while being read (ORA-01368 and similar, under fast log switches) | The window is re-mined from the resume position (open transactions rebuilt, delivered commits skipped), up to 5 times in a row |

## Troubleshooting

- **`DPI-1047: Cannot locate a 64-bit Oracle Client library`**: Instant Client is not on
  `LD_LIBRARY_PATH` (or `libaio` is missing).
- **No events for a table**: `ekos-cdc validate` lists the captured tables; check
  `ALTER TABLE … ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS` (`preflight` reports it per table).
- **`position no longer available`**: archived logs were removed before ekos-cdc read them. Keep archived
  logs longer, or use `snapshot.mode=when_needed`.
- **Schema-change events carry a generated `CREATE TABLE`**: the user lacks `SELECT_CATALOG_ROLE`, so
  `DBMS_METADATA` is unavailable (a warning at start says so).
- **A transaction open across the snapshot**: handled. The snapshot reads the oldest open transaction
  from the PDB and streaming starts there (a common user querying `V$TRANSACTION` from `CDB$ROOT` would
  see no PDB transaction).

## SQL Server

- **The offset file** holds one Debezium offset per database (`{"<database>": {commit_lsn, change_lsn,
  event_serial_no, command_id}}`); `offsets show` prints it, `offsets reset` removes it. `offsets set` is
  Oracle's (an SCN); for SQL Server use `import --from-debezium` or `reset`.
- **Lag starts at the capture job.** SQL Server Agent's capture job reads the log in batches (by default 500
  transactions per scan, 10 scans, then a 5-second pause): a change reaches the change table, and so the
  connector, only then. `ekos_cdc_milliseconds_behind_source` measures from the commit time. On the
  conformance host the job delivered about 950 events per second (COMPATIBILITY.md); raise `maxtrans` and
  `maxscans` with `sys.sp_cdc_change_job` if it falls behind.
- **No events for a table**: it has no capture instance (`preflight` names it), or the capture job is not
  running (Agent stopped; the connector logs "no maximum LSN" and waits). A column added after the
  capture instance was created is absent until a second instance exists (`preflight` prints the statement).
- **Cleanup.** The cleanup job removes change rows after the retention (3 days by default). A connector
  stopped for longer loses what was removed, as Debezium does; take a new snapshot
  (`snapshot.mode=when_needed` with `offsets reset`).
- **Login warnings** from the TDS driver ("Trusting the server certificate without validation") appear with
  `database.encrypt=false`, which encrypts only the login; set `EKOS_CDC_LOG=info,tiberius=error` to hide them.
