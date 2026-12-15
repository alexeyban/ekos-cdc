# P1.1 findings: Oracle LogMiner from Rust

**Date:** 2026-12-15 · **Time used:** under one day of the three-day box · **Feeds:** RFC 0302 (Oracle
connector, drafted as "0273"; numbers moved by +29 when the program RFCs were filed in EKOS as 0299–0301)

## Verdict: GO, with three conditions for RFC 0302

A Rust process on the `oracle` crate reads committed changes through LogMiner correctly for every case in the
brief, restarts after `kill -9` with no gap and no duplicate, parses every listed type, and mines at about
85,000 LogMiner rows per second with a 20 ms idle cycle. Every grant it needs is in Debezium's own documented
list. The conditions:

1. **Schema history cannot rest on the online catalog.** Rows written under an older table version than the
   current dictionary come back undecoded (`"COL 2" = HEXTORAW('6131')`), and that includes rows written
   *after* an `ADD COLUMN` once a later `DROP COLUMN` has happened. RFC 0302 needs our own schema history and
   a decoder for Oracle's storage formats (Debezium's `hybrid` strategy). The spike shows the decoder is small:
   NUMBER, DATE, TIMESTAMP and VARCHAR2 decode correctly from the recorded bytes (`src/rawval.rs`, tested
   against `DUMP()`).
2. **The open-transaction query at snapshot time must run in the PDB.** Asked from `CDB$ROOT`, `V$TRANSACTION`
   silently shows no PDB transaction, and a transaction open across the snapshot SCN was lost
   (`recordings/snapshot-without-container-data`). Asked from a PDB session it is correct, with no extra
   privilege. This is a data-loss class of bug that no error reports, so it needs a conformance scenario.
3. **LOB columns need a merge step.** An insert with a CLOB arrives as `EMPTY_CLOB()` in the insert plus a
   separate `UPDATE … set "CL" = '…'` in the same transaction, and LOB columns never appear in `where`
   clauses (no before-image). v1 can follow Debezium's default (`lob.enabled=false`, placeholder value) and
   merge LOB writes into the preceding event when enabled.

## Environment

| Item | Value |
| --- | --- |
| Host | AMD Ryzen 5 5600H (6 cores / 12 threads), 62 GB RAM, Linux Mint 21.3, NVMe |
| Database | `gvenzl/oracle-free:23-slim` (`sha256:48a3d9db…`), which now reports **Oracle AI Database 26ai Free 23.26.4.0.0**; AL32UTF8, national AL16UTF16; 2 online redo groups of 10 MB; container, no CPU or memory limit |
| Client | Oracle Instant Client 23.26 (Basic Light), `oracle` crate 0.6.3 (ODPI-C), rustc 1.98, release build |
| Capture | Common user `c##ekoscdc` in `CDB$ROOT`, tables in `FREEPDB1`, `DICT_FROM_ONLINE_CATALOG` |

The database and the miner share the host, so the numbers are a floor for a dedicated database, not a
benchmark. Note the name: the "23ai" Free image is now branded 26ai, version 23.26.

## Cases

Re-run from scratch with `scripts/test-all.sh` (fresh database, 39 expectations in `scripts/check.py`, replay,
restart test, measurements): all passed on 2026-12-15 — idle cycle p50 18.4 ms, 89,632 rows/s, 53 MB, restart
test with 11 kills.

All recordings are under `recordings/<case>/` (`changes.jsonl` what the spike emitted, `rows.jsonl` every
`V$LOGMNR_CONTENTS` row, `windows.jsonl` timings). Each `rows.jsonl` replays offline through
`oracle-logminer-spike replay` to the same `changes.jsonl`.

| Case | Result | Notes |
| --- | --- | --- |
| Insert, update, delete, each committed alone | pass | Full before and after images (`(ALL) COLUMNS` logging) |
| 50-statement transaction | pass | 50 events, one `commit_scn`, statement order kept |
| Rolled-back transaction | pass | Dropped at the `ROLLBACK` row (operation code 36); the next transaction emitted |
| Savepoint with partial rollback | pass | Undo rows carry `ROLLBACK = 1` and a `where ROWID = …` only; removing the latest buffered event with the same `ROW_ID` leaves exactly the kept insert and the one after the savepoint |
| Interleaved sessions, commit order opposite to start order | pass | b's rows (committed first) before a's |
| Transaction open across `SWITCH LOGFILE`, `ARCHIVE LOG CURRENT` and a second switch | pass | Same output with one window and with 50-SCN windows (four windows, the transaction open across three); 2–5 log files per window |
| `ADD COLUMN` / `DROP COLUMN` between changes, mined after both | **condition 1** | Every row written before the `DROP` is `"COL n" = HEXTORAW(…)`; rows after it decode by name. DDL rows arrive with the statement text in `SQL_REDO` (operation code 5) |
| Wide row, `SQL_REDO` over 4000 characters | pass | Insert in 3 rows (4000 + 4000 + 53 characters), update in 4 rows; joined on `CSF = 1` |
| Table without a primary key, two identical rows, delete one | pass | Rows told apart only by `ROW_ID`; the key in ekos-cdc must come from `message.key.columns` or be null |
| Types (below) | pass | Parser round-trips every listed type |
| CLOB probe | **condition 3** | See verdict |
| Snapshot `AS OF SCN`, transaction open across the snapshot SCN, another committed just before it | pass after fix (**condition 2**) | Snapshot shows the old value; the stream carries exactly one update; the transaction that committed between the open one's start and the snapshot SCN is skipped (`commit_scn <= snapshot_scn`) |
| `kill -9` mid-stream, resume | pass | `scripts/restart-test.sh 1500`: 8 kills at random points, a transaction held open across four of them; combined output has rows 1..1500 exactly once, the held update once, commit SCNs monotonic |

### Types: redo text and parser output

`NLS` formats are set on the mining session; `SQL_REDO` renders dates and timestamps with them.

| Column | `SQL_REDO` | Parsed |
| --- | --- | --- |
| `NUMBER(10)`, `NUMBER(12,4)`, `NUMBER` | `'42'`, `'1234.5678'`, `'.000000000000000000000000000001'`, `'-.0001'` | strings, no leading zero |
| `VARCHAR2` with Unicode and quotes | `'Zürich — ünï "q" it''s 日本 😀'` (plain UTF-8 in an AL32UTF8 database) | unescaped `''` |
| `NVARCHAR2` | `UNISTR('\03A9\03BC\03AD\03B3\03B1 \2605 \D83D\DE00')` | UTF-16 decode, surrogate pairs joined: `Ωμέγα ★ 😀` |
| `CHAR(5)` | `'ab   '` | padded, as stored |
| `DATE` | `TO_DATE('2026-12-15 10:11:12', 'YYYY-MM-DD HH24:MI:SS')` | first argument |
| `TIMESTAMP(6)` | `TO_TIMESTAMP('2026-12-15 10:11:12.123456000')` | one argument, session format |
| `TIMESTAMP WITH TIME ZONE` | `TO_TIMESTAMP_TZ('2026-12-15 10:11:12.123456000 +05:30')` | offset kept |
| `RAW` | `HEXTORAW('00ff10ab')` | hex |
| `FLOAT` | `'2.5'` | string |
| `BINARY_DOUBLE` | `'1.0E+010'`, `'-2.25E+000'` | string in Oracle's exponent form; the converter must parse it |
| `CLOB` | `EMPTY_CLOB()` in the insert, then `update … set "CL" = 'small clob text'` | condition 3 |
| NULL, empty string | `NULL` in values and `set`, `IS NULL` in `where`; `''` is stored as NULL | `null` |

### Debezium Oracle `source` fields

Debezium 3.7's Oracle `source` block: version, connector, name, ts_ms, ts_us, ts_ns, snapshot, db, schema, table,
txId, scn, commit_scn, lcr_position, rs_id, ssn, redo_thread, user_name, row_id, commit_ts_ms, start_scn,
start_ts_ms. Everything is obtainable from LogMiner except `lcr_position` (XStream only). Notes:

- `TIMESTAMP` in `V$LOGMNR_CONTENTS` has one-second precision, so `ts_ms` / `ts_us` / `ts_ns`, `commit_ts_ms` and
  `start_ts_ms` end in zeros. Debezium has the same source.
- `db` is the PDB name, from `SRC_CON_NAME`.
- `start_scn` / `start_ts_ms` come from the transaction's `START` row (operation code 6); `commit_scn` and
  `commit_ts_ms` from its `COMMIT` row. The `COMMIT_SCN` column is filled only on `COMMIT` rows, where it
  equals `SCN` (118 of 118 in the recordings); on DML rows it is null, so it has to be carried from the commit.
- `user_name`: **`USERNAME` is filled only in the mining session that reads the transaction's first redo
  record.** Rows of the same transaction mined in a later window say `UNKNOWN`. The spike keeps the name on the
  buffered transaction (found in `logswitch-window50`).

## Measurements

| Measure | Result |
| --- | --- |
| Idle mining cycle (flush, logs, `START_LOGMNR`, query, `END_LOGMNR`), 1,206 cycles | p50 19.8 ms, p90 23.8 ms, max 31.3 ms (query 10 ms, start 3.5 ms, flush 2.8 ms, logs 1.8 ms, end 0.8 ms). The first cycle of a process takes about 0.5 s |
| Rows per second out of `V$LOGMNR_CONTENTS`, 100,000 single-insert transactions (302,771 rows, 12 archived logs, 117 MB redo) | ~85,000 rows/s, ~29,000 changes/s (best: fetch array 1000, one window) |
| Live: miner running while the 100,000 transactions are generated (10 s, ~10,000 tx/s) | caught up 0.25 s after the load ended |
| Resident memory | 36–53 MB peak; 169 MB with a fetch array of 10,000 |

Fetch array and window size, same 100,000-transaction range:

| Fetch array | Window (SCNs) | Windows | Seconds | Rows/s | Peak RSS |
| --- | --- | --- | --- | --- | --- |
| 100 | 1,000,000 | 1 | 3.8 | 78,698 | 36 MB |
| 1,000 | 1,000,000 | 1 | 3.4 | 87,950 | 49 MB |
| 10,000 | 1,000,000 | 1 | 3.5 | 85,313 | 169 MB |
| 1,000 | 100,000 | 3 | 3.5 | 86,229 | 53 MB |
| 1,000 | 10,000 | 21 | 4.2 | 71,843 | 49 MB |
| 1,000 | 2,000 | 104 | 6.8 | 44,283 | 50 MB |

The fetch array matters little above 100; small windows cost a `START_LOGMNR` / `END_LOGMNR` and a log scan each.
A window should grow while there is a backlog and shrink near the head (Debezium's batch-size bounds do this).

## Prerequisites and grants (the future `preflight` script)

All in `db/prepare.sh`. Statements a DBA runs:

```sql
ALTER SYSTEM SET db_recovery_file_dest_size = 20G SCOPE=BOTH;   -- room for archived logs
SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN; ALTER PLUGGABLE DATABASE ALL SAVE STATE;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;                        -- minimal, database level
ALTER TABLE <each captured table> ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
```

The grants the spike needed, and nothing else was granted:

| Grant | For |
| --- | --- |
| `CREATE SESSION`, `SET CONTAINER` (`CONTAINER=ALL`) | Connect to the root and to the PDB |
| `LOGMINING`, `EXECUTE ON DBMS_LOGMNR` | Mining |
| `SELECT ON V_$DATABASE` | Current SCN |
| `SELECT ON V_$LOG`, `V_$LOGFILE`, `V_$ARCHIVED_LOG` | Choosing log files |
| `SELECT ON V_$LOGMNR_CONTENTS`, `V_$LOGMNR_LOGS` | Reading the session |
| `SELECT ON V_$TRANSACTION` | Oldest open transaction at snapshot time (queried in the PDB) |
| `CREATE TABLE` + quota | The flush table `LOG_MINING_FLUSH` in the root |
| `FLASHBACK ANY TABLE`, `SELECT ANY TABLE` (in the PDB; could be narrowed to the captured tables) | Snapshot `AS OF SCN` |

All of these are in Debezium 3.7's documented script. Debezium's script also grants `SELECT_CATALOG_ROLE`,
`EXECUTE_CATALOG_ROLE`, `SELECT ANY TRANSACTION`, `LOCK ANY TABLE`, `CREATE SEQUENCE`, `EXECUTE ON DBMS_LOGMNR_D`
and `SELECT` on `V_$LOG_HISTORY`, `V_$LOGMNR_PARAMETERS`, `V_$ARCHIVE_DEST_STATUS`, `V_$MYSTAT`, `V_$STATNAME`;
none was needed here. Some may be needed by features the spike did not build (`DBMS_LOGMNR_D` for the
redo-log catalog, `LOCK ANY TABLE` for locking snapshot modes) — RFC 0302 should decide per feature rather than
copy the list. The online-catalog decode itself needed no catalog role.

## Surprises and risks

1. **Undecodable rows after DDL** (condition 1). Worse than "rows before the DDL": a row is decodable only if
   it was written under the *current* dictionary version.
2. **Silent loss through container visibility** (condition 2). Nothing errors; the open transaction just
   isn't there.
3. **LGWR flush.** Without forcing LGWR to write (update + commit of the flush table each window), redo below
   the current SCN can still be in memory. The spike reads the current SCN *first*, then commits the flush row
   (whose commit SCN is higher, so LGWR writes everything before it), and ends the window at `current - 1`
   (redo can still be allocated at the current SCN after the read). The flush adds a small commit to the
   redo every cycle — at a 20 ms idle cycle that is about 50 commits per second; RFC 0302 needs an idle
   back-off.
4. **`USERNAME` only in the first window** of a transaction.
5. **Positions are numbers above 2^53 in places.** The current online log's `NEXT_CHANGE#` is
   18446744073709551615; the spike reads every SCN with `TO_CHAR` and binds with `TO_NUMBER(:n)` as strings.
6. **The image tag moves.** `23-slim` resolved to a 26ai-branded 23.26 build; the conformance harness must pin
   the digest.
7. **Small online logs.** The image has two 10 MB groups: under the 100,000-transaction load the database
   switched 12 times in 10 s. A slow miner on such a database depends on archived logs being kept; the purge
   case ("position no longer available") must be tested.

Not tested, and expected to differ or need work: RAC (several redo threads: one `commit_scn` per thread in the
offset, as Debezium does), Oracle 19c (same views; 19c has no `CONTINUOUS_MINE` either, and Debezium documents
it, so no difference is expected in the loop — the image needs an Oracle account), `oracle` crate behaviour on
a dropped connection mid-query (not exercised), LOB streaming beyond the one CLOB probe.

## What the `oracle` crate made hard

- **Blocking API.** Not a problem in practice: the miner runs in `spawn_blocking` and hands rows over a
  bounded `tokio::sync::mpsc` channel with `blocking_send`; back-pressure is free.
- **Type conversion.** Fine for strings; SCNs need `TO_CHAR` (above), `XID` needs `RAWTOHEX`. Fetching every
  column as `Option<String>` was enough for the snapshot.
- **Build vs run.** The crate compiles with no Instant Client present (ODPI-C loads `libclntsh` at the first
  connection), so `cdc-connector-oracle` can be built in CI without Oracle's libraries; only live tests need
  them.
- **Connection loss:** not exercised in the spike.
- Pure-Rust (thin) drivers: none noticed along the way.

## Inputs for RFC 0302

**Mining strategy and window sizing**
- Online catalog with a hybrid fallback: decode `COL n` + `HEXTORAW` through our own schema history
  (position → column of the table version valid at the row's SCN) and a storage-format decoder per type.
  Without the fallback, any DDL during lag loses data or stops the connector.
- Window: start large while behind (100,000 SCNs was as fast as one window), shrink to the head; end at
  `current_scn - 1` read before the flush commit. Fetch array 1,000.
- Query filter: `SRC_CON_NAME = <pdb>`, operation codes 1, 2, 3, 5, 6, 7, 36 (+ 9, 10, 11 for LOBs, 255
  unsupported), owner in the include list for DML.
- Log selection: archived copies first (`dest_id`, `status = 'A'`, not deleted), online members for the rest,
  one file per (thread, sequence).

**Buffer rules for open transactions**
- Keep the buffer across windows; a window boundary never releases or drops a transaction.
- `ROLLBACK = 1` rows: remove the latest buffered event with the same `ROW_ID`; count unmatched undo rows
  (it was 0 here) and treat a non-zero count as a warning worth a scenario.
- `CSF = 1`: concatenate until the row with `CSF = 0`.
- Keep `USERNAME`, `start_scn` and start time on the transaction.
- A transaction whose `START` was not seen (mining began inside it) is partial: never emit it silently.
  Restarting from the oldest open transaction's start avoids it.

**DDL and schema history**
- DDL rows (operation code 5) carry the statement text: parse it into a new schema version at its SCN, and
  re-read the table structure from the catalog at that SCN (`AS OF`) as the check.
- Schema history is needed for decoding (above), not only for event schemas.

**`SQL_REDO` grammar notes**
- Three statement shapes; identifiers always double-quoted; values are `'…'` (with `''`), `NULL`, or a
  function: `TO_DATE(v, fmt)`, `TO_TIMESTAMP(v)`, `TO_TIMESTAMP_TZ(v)`, `HEXTORAW(h)`, `UNISTR(u)`,
  `EMPTY_CLOB()`/`EMPTY_BLOB()`; numbers are quoted strings; `ROWID = '…'` ends `where` clauses; undo rows have
  only the `ROWID` term; after DDL: `"COL n"` names and `HEXTORAW` values.
- Set `NLS_DATE_FORMAT`, `NLS_TIMESTAMP_FORMAT`, `NLS_TIMESTAMP_TZ_FORMAT`, `NLS_NUMERIC_CHARACTERS` on the
  mining session; the text depends on them.

**Offset contents for an exact restart**
- `scn` = resume position: one below the oldest open transaction's start SCN (or the last window end when
  none is open). `commit_scn` = last emitted commit, plus the XIDs emitted at that commit SCN (two
  transactions can share one). After a snapshot: the snapshot SCN; every commit at or below it is skipped.
- Save after every emitted transaction (the resume SCN stays at the last window's value, which is always
  safe) and at every window end. With RAC: one `commit_scn` per redo thread.

**Conformance scenarios to add** (RFC 0301 library)
- Snapshot with a transaction open across the snapshot SCN (the silent-loss case).
- DDL during lag: `ADD COLUMN` then `DROP COLUMN` before the reader reaches either.
- A transaction mined across several windows (user name, start SCN).
- Insert of a row with a CLOB, with `lob.enabled` on and off.
