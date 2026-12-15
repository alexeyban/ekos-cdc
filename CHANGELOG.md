# Changelog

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
