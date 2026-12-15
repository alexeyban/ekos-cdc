#!/usr/bin/env bash
# Everything, from nothing: a fresh database, unit tests, every case with its expected output,
# the snapshot case, the kill -9 restart test, offline replay of every recording, and the
# measurements. Recordings go to recordings/ (replacing earlier ones case by case).
#
#   LD_LIBRARY_PATH=<instant client> scripts/test-all.sh [--keep-db]
#
# Without --keep-db the database volume is dropped and recreated first.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${LD_LIBRARY_PATH:?put Oracle Instant Client on LD_LIBRARY_PATH (see README)}"
keep_db="${1:-}"
bin=./target/release/oracle-logminer-spike
mkdir -p runs recordings

echo "== database"
if [[ "$keep_db" != "--keep-db" ]]; then
  docker compose down -v
  docker compose up -d
fi
for _ in $(seq 1 90); do
  [[ "$(docker inspect -f '{{.State.Health.Status}}' ekos-cdc-spike-oracle)" == healthy ]] && break
  sleep 5
done
[[ "$(docker inspect -f '{{.State.Health.Status}}' ekos-cdc-spike-oracle)" == healthy ]] || { echo "database not healthy"; exit 1; }
./db/prepare.sh >runs/prepare.log 2>&1
tail -3 runs/prepare.log

echo "== build and unit tests"
cargo build --release 2>&1 | tail -1
cargo test --release 2>&1 | grep "test result"

echo "== cases"
$bin case setup 2>/dev/null
for c in basic tx50 rollback savepoint interleaved logswitch addcol types wide nopk; do
  scripts/run-case.sh "$c" 2>/dev/null
done
# The log-switch range again with 5-SCN windows: the transaction stays open across windows.
read -r s0 s1 < <(jq -rs '[.[] | select(.window)] | "\(.[0].window[0]) \(.[-1].window[1])"' recordings/logswitch/windows.jsonl)
mkdir -p recordings/logswitch-window50
$bin mine --from "$s0" --until "$s1" --window 5 --stats --dump-rows recordings/logswitch-window50/rows.jsonl \
  >recordings/logswitch-window50/changes.jsonl 2>recordings/logswitch-window50/windows.jsonl
echo "logswitch-window50: scn $s0..$s1, $(wc -l <recordings/logswitch-window50/changes.jsonl) changes"

echo "== snapshot with a transaction open across the snapshot SCN"
r=recordings/snapshot
mkdir -p "$r"
$bin case seed 2>/dev/null
$bin case hold 12 2>/dev/null &
hold=$!
sleep 2
$bin case bump 2>/dev/null
$bin snapshot --table APP.INV --state runs/snap.state.json >"$r/snapshot.jsonl" 2>"$r/snapshot.err"
wait "$hold"
s1="$($bin scn)"
$bin mine --resume runs/snap.state.json --until "$s1" --stats --dump-rows "$r/rows.jsonl" \
  >"$r/changes.jsonl" 2>"$r/windows.jsonl"
cat "$r/snapshot.err"

echo "== expectations"
python3 -I scripts/check.py recordings

echo "== offline replay of every recording"
for d in basic tx50 rollback savepoint interleaved logswitch logswitch-window50 types wide nopk addcol; do
  if diff -q <($bin replay "recordings/$d/rows.jsonl" 2>/dev/null) "recordings/$d/changes.jsonl" >/dev/null; then
    echo "ok   replay $d"
  else
    echo "FAIL replay $d"
    exit 1
  fi
done

echo "== kill -9 restart test"
scripts/restart-test.sh 1500 | tail -2

echo "== measurements"
m=recordings/measure
mkdir -p "$m"
s="$($bin scn)"
timeout -s KILL 20 $bin mine --from "$s" --stats --poll-ms 0 >/dev/null 2>"$m/idle-windows.jsonl" || true
python3 -I - "$m/idle-windows.jsonl" <<'PY'
import json, statistics, sys
w = [json.loads(l)["timings"]["total_ms"] for l in open(sys.argv[1]) if l.startswith('{"window')][1:]
w.sort()
print(f"idle cycle: {len(w)} cycles, p50 {statistics.median(w):.1f} ms, p90 {w[int(len(w) * .9)]:.1f} ms")
sys.exit(0 if statistics.median(w) < 2000 else 1)
PY
s0="$($bin scn)"
$bin case gen 100000 2>&1 | tail -1
s1="$($bin scn)"
$bin mine --from "$s0" --until "$s1" --quiet --stats 2>"$m/throughput.jsonl"
tail -1 "$m/throughput.jsonl" | jq -c '.summary | {seconds: (.seconds * 10 | round / 10), rows: .stats.rows, rows_per_sec: (.rows_per_sec | round), events: .stats.emitted_events, rss_mb: (.peak_rss_kb / 1024 | round)}'
events="$(tail -1 "$m/throughput.jsonl" | jq '.summary.stats.emitted_events')"
[[ "$events" -ge 100000 ]] || { echo "FAIL throughput run emitted $events events"; exit 1; }

echo "== all passed"
