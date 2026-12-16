# AdventureWorks on SQL Server → Kafka and Iceberg bronze

The end-to-end run of EKOS RFC 0305 (exit criterion 3): Microsoft's AdventureWorks2022 sample, a sales
order created, changed and deleted, arriving in Kafka and in Iceberg bronze, and bronze reconciled with
the database table by table.

| File | What it is |
| --- | --- |
| `restore.sh` | Restores AdventureWorks2022 (Microsoft's public sample, downloaded once to `~/.cache`, checksum checked, not redistributed) into the SQL Server of `conformance/compose/sqlserver.yaml`, CDC off, the capture user without grants |
| `aw-kafka.properties` | A Debezium SQL Server configuration plus ekos-cdc's Kafka sink |
| `aw-iceberg.properties` | The same source into Iceberg bronze (ekos-lakehouse's Polaris + SeaweedFS), tables created from the events |
| `order.sql` | The business transaction: `sqlcmd -v STEP=create`, `change`, `delete` |
| `reconcile.py` | V1 counts, V2 non-null counts per column, V3 row by row, with a planted control |
| `results/` | What the run of 2026-12-16 printed |

## Run it

```bash
docker compose -f conformance/compose/sqlserver.yaml up -d sqlserver kafka
conformance/scripts/prepare-sqlserver.sh            # the capture login `ekoscdc`
demo/adventureworks/restore.sh
export AW_CDC_PASSWORD=Ekoscdc-local-only1
ekos-cdc preflight --config demo/adventureworks/aw-kafka.properties   # prints the DBA script; run it as sa
ekos-cdc run --config demo/adventureworks/aw-kafka.properties &
ekos-cdc run --config demo/adventureworks/aw-iceberg.properties &     # needs the lakehouse stack
for s in create change delete; do sqlcmd ... -v STEP=$s -i demo/adventureworks/order.sql; done
uv run --with pymssql python demo/adventureworks/reconcile.py --database AdventureWorks2022
```

## What happened (2026-12-16)

1. **Preflight before anything was granted** (`results/preflight-before.txt`): CDC off, and the capture
   user sees no table. The DBA script enables CDC on the database, grants `SELECT` on schema `cdc` and on
   the five captured schemas, and enables CDC on every table there from the DBA's side. After it ran,
   preflight checked 141 items table by table and named four columns of types ekos-cdc does not capture
   (`hierarchyid`, `geography`), with the `column.exclude.list` entry for each; one of them
   (`Production.ProductDocument.DocumentNode`) had been missed in the first configuration. It also warns
   that excluding `DocumentNode` leaves `Production.Document` and `Production.ProductDocument` with a
   partial key, and that 42 columns of user-defined alias types (`dbo.Name`, `dbo.Flag`, …) are named by
   their base type unless the capture user has `VIEW DEFINITION` (`results/preflight-after.txt`).
2. **Snapshot**: 68 tables, 759,243 rows, both instances streaming 55 s after start (one host, SQL Server,
   Kafka and the lakehouse in Docker beside them).
3. **The order** (SalesOrderID 75125): three transactions. AdventureWorks' own triggers turn them into 25
   events: the header (insert, then four updates by the detail trigger and the explicit update), two
   detail lines, and `Production.TransactionHistory` rows. Kafka has every one at its commit LSN with
   `event_serial_no`, the deletes followed by tombstones; bronze has the same rows at the same LSNs
   (`_ekos_op` `upsert` … `delete`); the lag metric (`milliseconds_behind_source`) read about half a second after each step.
4. **Reconciliation** (`results/reconcile.json`): 68 of 68 tables equal, 759,246 source rows compared
   with bronze's current view (latest row per key, deletes dropped): V1 counts, V2 non-null counts per
   column, V3 every row value by value. The planted control (one changed value) was caught. Two tables
   whose key lost its `hierarchyid` column compare as multisets.

## Found on the way (fixed in ekos-cdc before the recorded run)

- Columns of a user-defined alias type vanished from the catalog for a capture user without
  `VIEW DEFINITION`: SQL Server hides the type, and an inner join on `sys.types` dropped the column.
  The first reconciliation caught it (30 tables). Every join on `sys.types` is now a left join, and
  preflight reports invisible alias types.
- CLR-typed columns (`hierarchyid`, `geography`) share system type 240, which no `sys.types` row names:
  they were dropped too, so preflight could not warn about them. They now keep their own type name.
- A key column left out by `column.exclude.list` made the record key null; the key is now the key
  columns that remain, as Debezium builds it.

Not in this run: ekos-lakehouse's `lakehouse plan` / `cdc` mode for SQL Server, which needs a SQL Server
source engine (EKOS RFC 0305 §11b). Here ekos-cdc's Iceberg sink creates the bronze tables itself.
