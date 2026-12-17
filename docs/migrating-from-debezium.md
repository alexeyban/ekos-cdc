# Migrating from Debezium

ekos-cdc reads your Debezium Oracle or SQL Server connector configuration as is and writes the same
events. The steps are the same for both; [SQL Server](#sql-server) lists what differs. What
changes is how it runs: one process per connector instead of a Kafka Connect worker.

## 1. Configuration

Take the connector's `config` object from Kafka Connect (`GET /connectors/<name>/config`) and save it as
`erp.json`, or keep your `.properties` file. Add the sink:

```properties
ekos.sink.type=kafka
ekos.sink.kafka.bootstrap.servers=<your brokers>
```

Run `ekos-cdc validate --config erp.json`: it lists every key and its class. Keys for Kafka Connect
itself (`tasks.max`, converters, `schema.history.internal.kafka.*`) are accepted and ignored. Custom
SMTs (`transforms.*`) are refused: Java transforms cannot run, so move them to the consumer.

## 2. Grants

`ekos-cdc preflight --config erp.json` checks the user. ekos-cdc needs a subset of Debezium's documented
grants (RFC 0302 §9), so Debezium's user works as is. Add `SELECT_CATALOG_ROLE` if it is missing: the
`ddl` text of schema-change events comes from `DBMS_METADATA`, like Debezium's.

## 3. Take over the position

1. Stop the Debezium connector: `PUT /connectors/<name>/stop` (or pause it and wait until it is idle).
2. Save its offset: `GET /connectors/<name>/offsets > debezium-offset.json`.
3. `ekos-cdc import --config erp.json --from-debezium debezium-offset.json` writes ekos-cdc's offset
   file and seeds its schema history from the catalog as it is now.
4. `ekos-cdc run --config erp.json`. It resumes at Debezium's `scn` and skips every commit up to
   Debezium's `commit_scn`, so nothing is lost and at most the transaction in flight is repeated.

The schema history is seeded from the current catalog because Debezium's history lives in a Kafka
topic in its own format. That is correct when no DDL ran on captured tables between the Debezium
offset and now. If DDL did run, start with `snapshot.mode=when_needed` instead and let ekos-cdc take a
new snapshot.

Going back works the same way: ekos-cdc's offset file holds Debezium's keys (`scn`, `commit_scn` as
`scn:thread:xid`, `txId`, `txSeq`, `snapshot_scn`), so it can be written to Kafka Connect with
`PATCH /connectors/<name>/offsets`.

## Differences you may notice

- Metrics: OpenTelemetry/Prometheus at `ekos.metrics.listen` instead of JMX, Debezium's metric names in
  snake case with the prefix `ekos_cdc_` (`ekos_cdc_milliseconds_behind_source`, …).
- An interrupted initial snapshot starts again, as Debezium's does.
- The header `ekos.cdc.version` carries ekos-cdc's own version; `source.version` reports the Debezium
  version whose output it matches (3.7.1.Final), so version-sniffing consumers behave.
- Log and error message texts differ.

Everything else that reaches the topic is compared against Debezium by the conformance harness.

## SQL Server

- **Grants.** Debezium's documented user works. ekos-cdc itself needs less: `SELECT` on the captured
  tables and on schema `cdc`, membership in each capture instance's gating role if one was given,
  `VIEW DATABASE STATE`, and `VIEW SERVER STATE` for the SQL Server Agent check (optional). `preflight`
  prints the statements.
- **Offsets.** Debezium keeps one offset per database (partition `{server, database}`). `GET
  /connectors/<name>/offsets` returns all of them, and `ekos-cdc import --from-debezium` takes them all: the
  stored offset is a map from database to Debezium's own object (`commit_lsn`, `change_lsn`,
  `event_serial_no`, `command_id`). On start the connector re-reads the stored commit LSN and skips the
  events the stored change LSN and serial number already cover, as Debezium does after a restart.
- **Schema history** is seeded from the catalog: each table as its newest capture instance sees it, valid
  from each database's offset. Correct when no capture instance was added since Debezium stopped.
- **Retention.** If the connector stays down longer than the cleanup job's retention (3 days by default),
  the change rows it had not read are gone, for ekos-cdc as for Debezium. Use `snapshot.mode=when_needed`
  and a new snapshot after a long outage.
- **Dates before 1582.** Debezium converts `datetimeoffset` values through Java's Julian calendar, so a
  value before the Gregorian reform comes out days off; ekos-cdc writes the proleptic Gregorian date the
  database holds.

## PostgreSQL

- **Plugin.** Only `plugin.name=pgoutput`, PostgreSQL's built-in plugin; `decoderbufs` is refused at start.
- **Grants.** The capture user needs `REPLICATION`, `SELECT` on the captured tables, and — for
  `publication.autocreate.mode=filtered` — `CREATE` on the database and ownership of (or membership in the
  owner role of) the tables. `preflight` prints the statements.
- **Take-over.** Keep Debezium's `slot.name` and `publication.name`, stop Debezium (`PUT
  /connectors/<name>/stop`), then `ekos-cdc import --from-debezium` its offset (`GET
  /connectors/<name>/offsets`). ekos-cdc resumes on Debezium's slot and skips what Debezium delivered: a
  Debezium offset names the last change by LSN only (`lsn_proc`), and everything at or before it counts as
  delivered, as Debezium's own position locator treats it. An existing publication that already lists the
  captured tables is left alone, whoever owns it. Verified: Debezium snapshotted and streamed, was stopped,
  three changes were made, and ekos-cdc emitted exactly those three.
- **No schema history.** `pgoutput` sends each table's columns before its first change: there is nothing
  to import, and the `schema.history.internal.*` keys are accepted and ignored, as Debezium ignores them.
- **The slot holds WAL** while no connector reads it. Set `max_slot_wal_keep_size` (preflight warns when
  it is `-1`), and drop the slot of a connector you retire.

## MySQL and MariaDB

- **Connector class.** Debezium has one connector per server: `MySqlConnector` for MySQL, `MariaDbConnector`
  for MariaDB, and ekos-cdc writes what each writes (`connector` `mysql` or `mariadb`, MariaDB's
  `domain-server-seq` GTIDs, the transaction's start as `pos`). `preflight` reports a class that does not
  match the server.
- **Grants.** `REPLICATION SLAVE`, `REPLICATION CLIENT` and `SELECT`; `RELOAD` for the snapshot's global read
  lock. Give ekos-cdc its own `database.server.id`: two replicas with one id disconnect each other.
- **Take-over.** Stop Debezium (`PUT /connectors/<name>/stop`), then `ekos-cdc import --from-debezium` its
  offset (`GET /connectors/<name>/offsets`). The offset is Debezium's own fields, read as written: ekos-cdc
  starts at `file` / `pos` and skips the `event` events and `row` rows of that transaction Debezium had
  delivered. Verified: Debezium snapshotted and streamed, was stopped, three changes were made, and ekos-cdc
  emitted exactly those three.
- **Schema history.** Debezium's lives in a Kafka topic in its own format. At the first start after an
  import, ekos-cdc reads the captured tables' current structure (`SHOW CREATE TABLE`) and records it at the
  imported position — correct when no DDL ran on captured tables since Debezium stopped. Take the
  take-over in a quiet window for DDL.
