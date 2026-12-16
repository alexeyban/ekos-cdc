# ekos-cdc

Change data capture in one Rust binary, with output a Debezium consumer cannot tell apart from
Debezium's own. The first connector reads Oracle through LogMiner.

- **Drop-in for Debezium consumers.** Same topics, keys, envelope, logical types, tombstones, headers and
  schema-change events as Debezium 3.7.1.Final, checked event by event against Debezium itself.
- **Drop-in for Debezium configuration.** A Debezium connector `.properties` file or Kafka Connect JSON
  runs as is. Every key is classified at start-up; unsupported ones are listed, never silently ignored.
- **One process, no JVM, no Kafka Connect.** Kafka is one sink among several (stdout, file, HTTP).
- **At-least-once with exact resume.** Offsets are committed only after the sink acknowledged; a restart
  resumes inside a transaction. Offsets use Debezium's keys, so you can move from Debezium and back.
- **Part of EKOS** ([alexeyban/EKOS](https://github.com/alexeyban/EKOS)), useful without it. Design: EKOS
  RFC 0300 (architecture), RFC 0301 (conformance harness), RFC 0302 (Oracle connector).

## Status

| | |
| --- | --- |
| Oracle on LogMiner | v0.1: snapshot and streaming, CDB/PDB, 19c+ (tested on Oracle Database Free 23.26) |
| Conformance | 17 of 17 scenarios identical to Debezium 3.7.1, event by event, no accepted differences, incremental snapshots included: [COMPATIBILITY.md](COMPATIBILITY.md) |
| Performance | one run each, same host and load (100,000 transactions): all events in Kafka 13.2 s vs Debezium's 17.4 s; peak memory 178 MiB vs 952 MiB for the Kafka Connect container ([details](COMPATIBILITY.md#performance)) |
| Sinks | stdout, file, Kafka, HTTP, and Iceberg (ekos-lakehouse bronze, idempotent by position: [configuration](docs/configuration.md#the-iceberg-sink-ekossinktypeiceberg)) |
| Not yet | RAC (modelled, not tested), `lob.enabled=true`, Avro / schema registry, transaction metadata topic, SQL Server / MySQL / PostgreSQL connectors |

## Quick start

1. Install [Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client.html)
   (Basic or Basic Light, 19 or later) and put it on `LD_LIBRARY_PATH`. ekos-cdc builds without it;
   it is loaded at the first connection. It is not redistributed here.
2. Build: `cargo build --release` → `target/release/ekos-cdc`.
3. Check the database. `preflight` changes nothing; it prints the DBA script for what is missing:

   ```bash
   ekos-cdc preflight --config erp.properties
   ```

4. Run with your Debezium configuration:

   ```properties
   connector.class=io.debezium.connector.oracle.OracleConnector
   database.hostname=db.example.com
   database.port=1521
   database.user=c##ekoscdc
   database.password=${env:ORACLE_PASSWORD}
   database.dbname=ORCLCDB
   database.pdb.name=ORCLPDB1
   topic.prefix=erp
   table.include.list=ADEMPIERE.C_INVOICE,ADEMPIERE.C_ORDER
   # ekos-cdc's own keys
   ekos.sink.type=kafka
   ekos.sink.kafka.bootstrap.servers=kafka:9092
   ekos.metrics.listen=0.0.0.0:9404
   ```

   ```bash
   ekos-cdc run --config erp.properties
   ```

Other sinks: `ekos.sink.type=stdout` (JSON lines), `file` (`ekos.sink.file.path`), `http`
(`ekos.sink.http.url`, one POST per event like Debezium Server). Commands: `run`, `preflight`,
`validate`, `offsets show|reset|set`, `import --from-debezium`, `keys`.

## Documentation

- [Configuration](docs/configuration.md): every key and how it is treated, ekos-cdc's own keys, secrets
- [Migrating from Debezium](docs/migrating-from-debezium.md)
- [Operations](docs/operations.md): offsets, restarts, metrics, troubleshooting
- [Conformance harness](conformance/README.md) and [COMPATIBILITY.md](COMPATIBILITY.md)

## Layout

| Crate | Contents |
| --- | --- |
| `cdc-core` | Kafka Connect schemas in the JSON converter's layout, the Debezium envelope and key, logical types, configuration, filters |
| `cdc-runtime` | Transaction buffer with spill to disk, the pipeline (offsets after acknowledgement), metrics |
| `cdc-state` | Offset and schema-history stores |
| `cdc-sinks` | stdout, file, Kafka (`rdkafka`, idempotent producer), HTTP |
| `cdc-connector-oracle` | LogMiner mining loop, `SQL_REDO` parser, Oracle storage-format decoder, schema history, snapshot |
| `ekos-cdc` | The binary |
| `cdc-conformance` | The harness (`cdc-conf`) |

`spikes/oracle-logminer/` is the P1.1 spike that preceded the connector (its `FINDINGS.md` fed RFC 0302);
`docs/spikes/` holds its brief.

## Licence

MIT. Oracle Instant Client and the Oracle JDBC driver are Oracle's and are not included.
