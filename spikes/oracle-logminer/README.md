# P1.1 spike: Oracle LogMiner from Rust

Throwaway code for the ekos-cdc program's spike P1.1 (brief: `../../docs/spikes/p1.1-oracle-logminer-brief.md`;
design: EKOS RFC 0300, filed from the draft "RFC 0271"). The result is `FINDINGS.md`, not this code.

## What it is

One binary, `oracle-logminer-spike`:

| Command | Does |
| --- | --- |
| `scn` | Flushes LGWR and prints the current SCN |
| `case <name> [n]` | Runs a workload in the PDB (`setup`, `basic`, `tx50`, `rollback`, `savepoint`, `interleaved`, `logswitch`, `addcol`, `types`, `wide`, `nopk`, `seed`, `bump`, `hold <s>`, `trickle <n>`, `gen <n>`) |
| `mine --from <scn> \| --resume <state>` | LogMiner loop; one JSON line per committed change on stdout; `--state` saves the restart position; `--dump-rows` records every `V$LOGMNR_CONTENTS` row; `--stats` prints window timings |
| `snapshot --table S.T --state f` | `SELECT … AS OF SCN`, `r` lines, and the position streaming must start from |
| `replay <rows.jsonl>` | Feeds a recorded row dump through the transaction buffer, no database |

Source: `src/miner.rs` (sync LogMiner loop on a blocking thread, bounded channel to Tokio), `src/txbuf.rs`
(transaction buffer and restart position), `src/redo.rs` (`SQL_REDO` parser), `src/rawval.rs` (Oracle storage
formats, for the hybrid strategy finding), `src/cases.rs` (workloads).

## Install Oracle Instant Client (never committed or vendored)

1. Download "Basic" or "Basic Light" for Linux x86-64 from Oracle's Instant Client page (version 19 or later;
   the spike used 23.26) and unzip it, for example to `~/.cache/ekos-testbed/instantclient_23_26`.
2. Install `libaio` so that `libaio.so.1` resolves (`sudo apt install libaio1` on Ubuntu 22.04 / Mint 21, the
   spike's host; newer distributions rename the package, check that `libaio.so.1` exists).
3. `export LD_LIBRARY_PATH=~/.cache/ekos-testbed/instantclient_23_26`

The crate builds without Instant Client: ODPI-C loads `libclntsh` only when the first connection is made.

## Start the database

```bash
docker compose up -d            # gvenzl/oracle-free:23-slim (public), port 127.0.0.1:51523
# wait until `docker ps` says healthy (about a minute)
./db/prepare.sh                 # ARCHIVELOG, supplemental logging, c##ekoscdc and its grants, APP schema
cargo build --release
./target/release/oracle-logminer-spike case setup
```

## Run the cases

```bash
scripts/run-case.sh basic                     # any case name; output under recordings/<case>/
scripts/run-case.sh logswitch 0 lw50 -- --window 50
scripts/restart-test.sh 1500                  # kill -9 the miner repeatedly, check the combined output
scripts/test-all.sh                           # everything from a fresh database, with expected outputs
```

`scripts/test-all.sh` drops and recreates the database volume (`--keep-db` skips that), then runs the unit tests,
every case, the snapshot case, `scripts/check.py` (the expected output of each case), offline replay of every
recording, the restart test and the measurements; it exits non-zero on the first failure.

The snapshot case and the measurements have no script of their own; `scripts/test-all.sh` shows their command sequences.

`docker compose down -v` removes the database and its data.
