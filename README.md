# ekos-cdc

Change data capture in one Rust binary, with output a Debezium consumer cannot tell apart from
Debezium's own. Connectors: Oracle through LogMiner, SQL Server through its CDC change tables,
PostgreSQL through logical replication (`pgoutput`), and MySQL and MariaDB through the binlog.

- **Drop-in for Debezium consumers.** Same topics, keys, envelope, logical types, tombstones, headers and
  schema-change events as Debezium 3.7.1.Final, checked event by event against Debezium itself.
- **Drop-in for Debezium configuration.** A Debezium connector `.properties` file or Kafka Connect JSON
  runs as is. Every key is classified at start-up; unsupported ones are listed, never silently ignored.
- **One process, no JVM, no Kafka Connect.** Kafka is one sink among several (stdout, file, HTTP).
- **At-least-once with exact resume.** Offsets are committed only after the sink acknowledged; a restart
  resumes inside a transaction. Offsets use Debezium's keys, so you can move from Debezium and back.
- **Part of EKOS** ([alexeyban/EKOS](https://github.com/alexeyban/EKOS)), useful without it. Design: EKOS
  RFC 0300 (architecture), RFC 0301 (conformance harness), RFC 0302 (Oracle connector), RFC 0305 (SQL
  Server connector), RFC 0307 (PostgreSQL connector), RFC 0306 (MySQL and MariaDB connectors).

## Status

| | |
| --- | --- |
| Oracle on LogMiner | v0.1: snapshot and streaming, CDB/PDB, 19c+ (tested on Oracle Database Free 23.26) |
| SQL Server on CDC | snapshot (five isolation modes) and streaming, `direct` and `function` query modes, several databases, capture-instance switching; 2019 and 2022 (tested on SQL Server 2022 Developer); no native client |
| PostgreSQL on `pgoutput` | snapshot in the slot's exported snapshot and streaming, the four replica identities, unchanged TOAST, `TRUNCATE`, logical decoding messages, columns added or retyped while streaming; 14 and later (tested on PostgreSQL 16.6); no native client |
| MySQL and MariaDB on the binlog | snapshot under a brief global read lock and streaming as a replica, the table structure followed by replaying DDL (EKOS `ekos-ddl-replay`), MySQL's and MariaDB's GTIDs, take-over from Debezium; MySQL 8.4 and MariaDB 11.4 tested; no native client |
| Conformance | Oracle 17 of 17, SQL Server 29 of 29, PostgreSQL 19 of 19, MySQL 16 of 16, MariaDB 16 of 16 scenarios identical to Debezium 3.7.1, event by event, no accepted differences: [COMPATIBILITY.md](COMPATIBILITY.md) |
| End to end | AdventureWorks2022 on SQL Server into Kafka and Iceberg bronze, 68 of 68 tables reconciled row by row: [demo/adventureworks](demo/adventureworks/README.md); Pagila on PostgreSQL 18 into bronze through ekos-lakehouse, 16 of 16 green (14 streamed, partitioned `payment` included); Sakila on MySQL 8.4 (15 streamed) and on MariaDB 11.4 (16 streamed), 16 of 16 green each |
| Performance | one run each, same host and load (100,000 transactions): all events in Kafka 13.2 s vs Debezium's 17.4 s; peak memory 178 MiB vs 952 MiB for the Kafka Connect container ([details](COMPATIBILITY.md#performance-oracle)) |
| Sinks | stdout, file, Kafka, HTTP, and Iceberg (ekos-lakehouse bronze, idempotent by position: [configuration](docs/configuration.md#the-iceberg-sink-ekossinktypeiceberg)) |
| Not yet | Oracle RAC (modelled, not tested), `lob.enabled=true`; SQL Server incremental snapshots, Entra ID logins; Avro / schema registry, transaction metadata topic; PostgreSQL partitions through the root, heartbeat action query, `all_tables` publications created by ekos-cdc (needs a superuser: untested); MySQL compressed transactions, partial JSON updates, spatial columns, tagged GTIDs |

## Quick start

For SQL Server, skip step 1 and use `connector.class=io.debezium.connector.sqlserver.SqlServerConnector`
with `database.names`; [the keys](docs/configuration.md#sql-server). For PostgreSQL, skip step 1 and use
`connector.class=io.debezium.connector.postgresql.PostgresConnector` with `plugin.name=pgoutput`;
[the keys](docs/configuration.md#postgresql).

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
| `cdc-connector-sqlserver` | Change-table reader (direct and function modes, merge by LSN), snapshot with Debezium's isolation modes, capture-instance history, type map, preflight |
| `cdc-sink-iceberg` | The bronze sink (RFC 0303) |
| `cdc-conformance` | The harness (`cdc-conf`): Debezium and ekos-cdc side by side, per database |
| `ekos-cdc` | The binary |

`spikes/oracle-logminer/` is the P1.1 spike that preceded the connector (its `FINDINGS.md` fed RFC 0302);
`docs/spikes/` holds its brief.

## Licence

MIT. Oracle Instant Client and the Oracle JDBC driver are Oracle's and are not included.
