"""Asserts the expected output of each spike case. Usage: check.py <recordings dir>.

Exits non-zero and lists every failed expectation.
"""

import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
failures = []


def load(case, name="changes.jsonl"):
    path = root / case / name
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def expect(case, cond, what):
    print(f"{'ok  ' if cond else 'FAIL'} {case}: {what}")
    if not cond:
        failures.append(f"{case}: {what}")


def ids(ev):
    return [int((e.get("after") or e.get("before"))["ID"]) for e in ev]


def check_all_cases():
    ev = load("basic")
    expect("basic", [e["op"] for e in ev] == ["c", "u", "d"], "insert, update, delete")
    expect("basic", ev[1]["before"]["NOTE"] == "open" and ev[1]["after"]["NOTE"] == "changed", "update before/after")

    ev = load("tx50")
    expect("tx50", len(ev) == 50 and len({e["commit_scn"] for e in ev}) == 1, "50 events, one commit")

    ev = load("rollback")
    expect("rollback", ids(ev) == [210], "rolled-back rows dropped, next transaction kept")

    ev = load("savepoint")
    expect("savepoint", ids(ev) == [300, 302] and ev[0]["after"]["NOTE"] == "kept", "only 300 (kept) and 302")

    ev = load("interleaved")
    expect("interleaved", ids(ev) == [410, 411, 400, 401, 400], "b's rows before a's (commit order)")

    for case in ("logswitch", "logswitch-window50"):
        ev = load(case)
        expect(case, ids(ev) == [510, 500, 500, 501], "transaction open across switches and archive")
        expect(case, all(e["user_name"] == "APP" for e in ev), "user name kept across windows")
    expect(
        "logswitch-window50",
        load("logswitch") == load("logswitch-window50"),
        "same output as a single window",
    )
    windows = [w for w in load("logswitch-window50", "windows.jsonl") if "window" in w]
    expect("logswitch-window50", sum(1 for w in windows if w["open_tx"] > 0) >= 2, "transaction open across windows")

    ev = load("addcol")
    expect("addcol", len(ev) == 7, "7 events (5 DML before DROP, 2 DDL, 1 after) — got %d" % len(ev))
    undecoded = [e for e in ev if e["op"] in ("c", "u") and "COL 1" in (e["after"] or {})]
    expect("addcol", len(undecoded) == 4, "rows written before DROP COLUMN come back as COL n (finding)")
    expect("addcol", ev[-1]["after"] == {"ID": "4", "A": "a4", "EXTRA": "x4"}, "row after DROP decodes by name")
    expect("addcol", [e["op"] for e in ev].count("ddl") == 2, "both DDL statements seen")

    ev = load("types")
    first = ev[0]["after"]
    expect("types", len(ev) == 8, "8 events")
    expect("types", first["NV"] == "Ωμέγα ★ 😀", "NVARCHAR2 via UNISTR, surrogate pair")
    expect("types", first["V"] == "Zürich — ünï \"q\" it's 日本 😀", "VARCHAR2 Unicode and quotes")
    expect("types", first["R"] == {"hex": "00ff10ab"}, "RAW")
    expect("types", first["TSTZ"].endswith("+05:30"), "TIMESTAMP WITH TIME ZONE keeps offset")
    expect("types", first["CL"] == {"lob": "empty"} and ev[1]["after"]["CL"] == "small clob text", "CLOB as EMPTY_CLOB + update (finding)")

    ev = load("wide")
    expect("wide", len(ev[0]["after"]["A"]) == 4000 and ev[0]["after"]["B"].endswith("it's"), "CSF rows joined")
    expect("wide", ev[1]["op"] == "u" and ev[1]["after"]["A"].startswith("c"), "wide update")

    ev = load("nopk")
    expect("nopk", [e["op"] for e in ev] == ["c", "c", "u", "d"], "no primary key")

    snap = load("snapshot", "snapshot.jsonl")
    row1000 = [s for s in snap if s["after"]["ID"] == "1000"][0]
    ev = load("snapshot")
    expect("snapshot", row1000["after"]["NOTE"] == "seed", "snapshot has the value before the open transaction")
    expect("snapshot", ids(ev) == [1000] and ev[0]["op"] == "u", "stream carries the open transaction once, nothing committed before")

    errors = sum(1 for case in root.iterdir() if (case / "changes.jsonl").exists() for e in load(case.name) if e["op"] == "error")
    expect("all", errors == 0, "no SQL_REDO parse errors")


try:
    check_all_cases()
except (OSError, KeyError, IndexError, ValueError) as e:
    failures.append(f"checker error: {e!r}")
    print(f"FAIL checker error: {e!r}")
print(f"\n{len(failures)} failed")
sys.exit(1 if failures else 0)
