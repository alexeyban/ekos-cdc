# Conformance harness (RFC 0301)

"Debezium-compatible" means: this harness passes. It runs Debezium and ekos-cdc against the same
database at the same time, drives the same workload, records what each wrote to Kafka and diffs the
two streams event by event. An empty diff, apart from the reviewed entries in
`accepted-differences.yaml`, is the release gate.

## Pinned versions

| Component | Version |
| --- | --- |
| Debezium (reference) | 3.7.1.Final (`quay.io/debezium/connect:3.7.1.Final`) |
| Oracle | Oracle Database Free 23.26 (`gvenzl/oracle-free@sha256:48a3d9db…`) |
| Kafka | Apache Kafka 4.4.0, KRaft, one node |
| Oracle JDBC driver (for Debezium) | ojdbc11 23.26.4.0.0, downloaded from Maven Central, checksum checked, never committed |
| SQL Server | SQL Server 2022 Developer (`mcr.microsoft.com/mssql/server@sha256:11927f5e…`), SQL Server Agent on |

## Run it

```bash
conformance/scripts/fetch-ojdbc.sh
docker compose -f conformance/compose/oracle.yaml up -d
conformance/scripts/prepare-oracle.sh          # ARCHIVELOG, supplemental logging, two capture users
cargo build --release
export LD_LIBRARY_PATH=<Oracle Instant Client directory>
target/release/cdc-conf run conformance/scenarios/shared conformance/scenarios/oracle \
  --mode live --sut-bin target/release/ekos-cdc
```

SQL Server (EKOS RFC 0305; Debezium's image bundles its SQL Server connector and Microsoft's JDBC
driver, and ekos-cdc needs no client library):

```bash
docker compose -f conformance/compose/sqlserver.yaml up -d
conformance/scripts/prepare-sqlserver.sh       # databases conf and conf2, schema APP, three logins
target/release/cdc-conf run conformance/scenarios/shared conformance/scenarios/sqlserver \
  --database sqlserver --mode live --sut-bin target/release/ekos-cdc
```

Each run writes `conformance/runs/<scenario>-<id>/` with `ref.jsonl` and `sut.jsonl` (every record of
each tool), `report.json`, `report.md` and `sut.log`.

| Mode | Starts Debezium | Use |
| --- | --- | --- |
| `live` | yes | the gate: both tools on the same log, positions compared exactly |
| `record` | yes | refresh `golden/<debezium-version>/oracle/<scenario>/ref.jsonl` |
| `golden` | no | ekos-cdc against a committed recording; positions compared by structure |

The two tools use separate capture users: `c##dbzuser` has Debezium's documented grants,
`c##ekoscdc` ekos-cdc's smaller set (RFC 0302 §9) plus `SELECT_CATALOG_ROLE` for the DDL text of
schema-change events.

## How a run works

1. Drop and create the scenario's tables (with `(ALL) COLUMNS` supplemental logging) and a sentinel table.
2. Start Debezium (Kafka Connect REST) with prefix `ref<id>` and ekos-cdc (a subprocess, Kafka sink) with
   prefix `sut<id>`. Same connector properties otherwise.
3. Insert numbered `start` rows into the sentinel table until both tools have streamed one: the
   snapshot is over and both are streaming, whatever the snapshot mode.
4. Run the steps: SQL in named sessions (transactions interleave), admin SQL as SYSTEM, sleeps, and
   faults (`kill -9` of ekos-cdc, steps while it is down, restart).
5. Insert an `end` row; wait until both streams contain it.
6. Record every topic of each prefix, normalise, diff, check snapshot markers by rule, write the report.

## Comparison

Normalised away (they differ by design): the topic prefix and connector name; envelope
`ts_ms`/`ts_us`/`ts_ns` (processing time); the snapshot position of `op = r` and snapshot
schema-change events (each tool snapshots at its own SCN); `__debezium.context.runId`; ekos-cdc's own
`ekos.cdc.version` header; the sentinel table. Everything else is compared: keys, values, schemas
(names, types, optional flags, parameters, defaults), every `source` field including `scn`,
`commit_scn`, `txId`, `rs_id`, `ssn`, `row_id`, `user_name`, `start_scn`, `txSeq`, headers such as
`__debezium.newkey`, and the schema-change events with their DDL text and `tableChanges`.

Snapshot rows compare as a set per table; streaming events in order per topic. Fault scenarios are
de-duplicated by (topic, key, position, sequence) first, so the at-least-once replay window is allowed
and anything missing is still caught.

`cargo test -p cdc-conformance` checks the harness itself: planted defects (a changed value, a missing
event, a reordered pair, a changed position, a wrong schema name) each fail with the right message, and
every committed recording compares equal to itself and catches one planted change (RFC 0301 H0).

## Scenarios

`scenarios/shared/` (every database): basic CRUD, filters (column exclude, `skipped.operations`,
tombstones off), keys (composite, none, `message.key.columns`), primary-key update, a 1,000-row snapshot
of two tables, transactions (50 statements, rollback, savepoint rollback, interleaved sessions), and one
table per type family (numeric, text, time, binary and LOB) through both the snapshot and streaming.

A scenario names its databases (`databases: [oracle, sqlserver]`). Where the dialects differ, `setup` and a
step's `sql` are maps keyed by database, and `config_for` adds properties for one database; plain SQL both
accept stays shared. SQL Server sessions run with `IMPLICIT_TRANSACTIONS ON`, so `COMMIT` means what it
means on Oracle. `golden_ignore` leaves row fields out of golden comparisons (a `rowversion` is the
database's own counter); SQL Server's source times are masked in golden mode (commit times at millisecond
precision coincide or not from run to run).

`scenarios/sqlserver/`: every type family through the snapshot and streaming, each handling mode, LOB
before images, update pairing, `MERGE`, two tables in one transaction, `function` query mode, the four
non-default snapshot isolation modes, a table enabled while streaming, a capture-instance switch (add a
column, second instance, drop the first), the capture job stopped for 30 s, a captured column list with a
computed and a sparse column, two databases with a kill in between, and `kill -9` with a 3,000-row
transaction committed while ekos-cdc is down.

`scenarios/oracle/`: a transaction open across log switches and an archive, `SQL_REDO` over 4,000
characters, `ADD COLUMN` while both keep up, DDL while ekos-cdc is down (the hybrid decoder), `kill -9` in
the middle of streaming with a transaction open across the kill, and 30,000 transactions that make the
online logs switch every second or so (`log-churn`). The DDL scenarios run Debezium with
`log.mining.strategy=hybrid`: with its default it stops on rows written before a DDL and mined after it.

## Performance

`cdc-conf perf --transactions 100000` runs each tool alone on the same generated load and writes
`conformance/runs/perf/perf.json`; `conformance/scripts/compatibility.py` puts it in COMPATIBILITY.md.
