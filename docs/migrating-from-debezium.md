# Migrating from Debezium

ekos-cdc reads your Debezium Oracle connector configuration as is and writes the same events. What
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
