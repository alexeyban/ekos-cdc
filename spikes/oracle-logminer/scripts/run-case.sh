#!/usr/bin/env bash
# Runs one workload case and mines it afterwards, recording the output under recordings/<label>/:
#   changes.jsonl  one line per change (what the spike emits)
#   rows.jsonl     every V$LOGMNR_CONTENTS row read, plus window ends (input to `replay`)
#   windows.jsonl  per-window timings and the run summary
# Usage: scripts/run-case.sh <case> [n] [label] [-- extra mine flags]
set -euo pipefail
cd "$(dirname "$0")/.."
: "${LD_LIBRARY_PATH:?put Oracle Instant Client on LD_LIBRARY_PATH (see README)}"
bin=./target/release/oracle-logminer-spike
case_name="$1"; n="${2:-0}"; label="${3:-$case_name}"
shift $(( $# < 3 ? $# : 3 ))
[[ "${1:-}" == "--" ]] && shift
out="recordings/$label"
mkdir -p "$out"
s0="$($bin scn)"
$bin case "$case_name" "$n"
s1="$($bin scn)"
$bin mine --from "$s0" --until "$s1" --stats --dump-rows "$out/rows.jsonl" "$@" \
  >"$out/changes.jsonl" 2>"$out/windows.jsonl"
echo "$label: scn $s0..$s1, $(wc -l <"$out/changes.jsonl") changes"
