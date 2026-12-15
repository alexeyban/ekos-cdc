#!/usr/bin/env bash
# Kill -9 the miner repeatedly while a workload runs, resume each time from the saved position,
# then check the combined output: every LOAD row exactly once, the held transaction exactly once.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${LD_LIBRARY_PATH:?put Oracle Instant Client on LD_LIBRARY_PATH}"
bin=./target/release/oracle-logminer-spike
n="${1:-1500}"
out=recordings/restart
mkdir -p "$out" runs
state=runs/restart.state.json
: >"$out/segments.log"
s0="$($bin scn)"
echo "{\"resume_scn\":$s0,\"last_commit_scn\":0,\"xids_at_last_commit\":[]}" >"$state"
$bin case trickle "$n" 2>/dev/null &
work=$!
(sleep 4; $bin case hold 15 2>/dev/null) &
hold=$!
seg=0
while kill -0 "$work" 2>/dev/null || kill -0 "$hold" 2>/dev/null; do
  seg=$((seg + 1))
  $bin mine --resume "$state" --state "$state" --window 2000 --poll-ms 300 \
    >"$out/segment-$seg.jsonl" 2>>"$out/segments.log" &
  miner=$!
  sleep "$(( (RANDOM % 4) + 2 )).$(( RANDOM % 10 ))"
  kill -9 "$miner" 2>/dev/null || true
  wait "$miner" 2>/dev/null || true
  echo "segment $seg killed at position $(cat "$state")" | tee -a "$out/segments.log"
done
s1="$($bin scn)"
seg=$((seg + 1))
$bin mine --resume "$state" --state "$state" --window 2000 --until "$s1" \
  >"$out/segment-$seg.jsonl" 2>>"$out/segments.log"
echo "final segment $seg to $s1"
# In segment order: a glob sorts by locale, which puts segment-10 before segment-1.
for i in $(seq 1 "$seg"); do cat "$out/segment-$i.jsonl"; done >"$out/combined.jsonl"
python3 -I - "$out/combined.jsonl" "$n" <<'PY'
import json, sys, collections
path, n = sys.argv[1], int(sys.argv[2])
ev = [json.loads(l) for l in open(path)]
load = collections.Counter(int(e["after"]["ID"]) for e in ev if e["table"] == "LOAD" and e["op"] == "c")
missing = [i for i in range(1, n + 1) if load[i] == 0]
dups = {i: c for i, c in load.items() if c > 1}
held = [e for e in ev if e["table"] == "INV" and e["op"] == "u" and e["after"]["ID"] == "1000"]
commits = [int(e["commit_scn"]) for e in ev]
ordered = all(a <= b for a, b in zip(commits, commits[1:]))
print(json.dumps({"load_rows": sum(load.values()), "missing": missing[:20], "missing_count": len(missing),
                  "duplicates": dups, "held_updates": len(held), "commit_order_monotonic": ordered}))
ok = not missing and not dups and len(held) == 1 and ordered
sys.exit(0 if ok else 1)
PY
