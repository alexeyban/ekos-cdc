"""Reconciles SQL Server with ekos-cdc's Iceberg bronze, table by table (EKOS RFC 0305 §12, exit criterion 3).

For every table with a capture instance in the database:
  V1  row count of the source table = row count of bronze's current view
      (latest row per key by _ekos_loaded_at, deleted keys dropped);
  V2  per column, the count of non-null values;
  V3  row by row: every source row equals its bronze row, value by value, after one canonical form per
      type (decimals by value, times to the microsecond bronze keeps, binary as hex, ...).
A planted control changes one value of one table's bronze rows in memory and V3 must report it, so a
pass is not the result of comparing nothing.

SQL Server is read with pymssql, Iceberg through Trino's HTTP API: two independent paths, neither of them
ekos-cdc. Run with uv so pymssql is fetched for this run only:
  uv run --with pymssql python demo/adventureworks/reconcile.py --database AdventureWorks2022

Prints one line per table and a summary; writes the details as JSON (--out). Exit code 1 on any mismatch.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import decimal
import json
import sys
import time
import urllib.request
import uuid

import pymssql  # type: ignore[import-not-found]

EXCLUDED_TYPES = {"geography", "geometry", "hierarchyid", "sql_variant"}


def trino_query(url: str, sql: str) -> list[list]:
    req = urllib.request.Request(
        f"{url}/v1/statement", data=sql.encode(), headers={"X-Trino-User": "ekos-reconcile"}
    )
    with urllib.request.urlopen(req) as r:
        doc = json.load(r)
    rows: list[list] = []
    while True:
        if "error" in doc:
            raise RuntimeError(f"Trino: {doc['error'].get('message')} in: {sql[:200]}")
        rows.extend(doc.get("data") or [])
        nxt = doc.get("nextUri")
        if not nxt:
            return rows
        with urllib.request.urlopen(nxt) as r:
            doc = json.load(r)
        if not doc.get("data") and doc.get("stats", {}).get("state") == "QUEUED":
            time.sleep(0.05)


def canon(v, ty: str, scale: int):
    """One canonical form per SQL Server type, for a value from either side."""
    if v is None:
        return None
    if ty in ("bit",):
        return bool(v)
    if ty in ("tinyint", "smallint", "int", "bigint"):
        return int(v)
    if ty in ("real", "float"):
        return float(v)
    if ty in ("decimal", "numeric", "money", "smallmoney"):
        return decimal.Decimal(str(v)).normalize()
    if ty in ("binary", "varbinary", "image", "timestamp", "rowversion"):
        if isinstance(v, str):  # Trino returns varbinary as base64
            v = base64.b64decode(v)
        return bytes(v).hex()
    if ty == "uniqueidentifier":
        return str(uuid.UUID(str(v))).upper()
    if ty == "date":
        return v if isinstance(v, str) else v.isoformat()
    if ty == "time":
        if isinstance(v, str):
            v = dt.time.fromisoformat(v[:15])
        return v.replace(microsecond=v.microsecond).isoformat(timespec="microseconds")
    if ty in ("datetime", "smalldatetime", "datetime2"):
        if isinstance(v, str):
            v = dt.datetime.fromisoformat(v[:26])
        if ty == "datetime":
            # Debezium (and ekos-cdc) round datetime's 1/300 s ticks to milliseconds.
            ms = round(v.microsecond / 1000)
            v = v.replace(microsecond=0) + dt.timedelta(milliseconds=ms)
        return v.isoformat(timespec="microseconds")
    if ty == "datetimeoffset":
        if isinstance(v, str):
            v = dt.datetime.fromisoformat(v.replace(" UTC", "+00:00")[:32])
        return v.astimezone(dt.timezone.utc).isoformat(timespec="microseconds")
    return str(v)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--database", default="AdventureWorks2022")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=51433)
    ap.add_argument("--user", default="sa")
    ap.add_argument("--password", default="Ekos-local-only1")
    ap.add_argument("--trino", default="http://127.0.0.1:58080")
    ap.add_argument("--catalog", default="iceberg")
    ap.add_argument("--out", default="reconcile.json")
    a = ap.parse_args()

    src = pymssql.connect(a.host, a.user, a.password, a.database, port=a.port)
    cur = src.cursor()
    cur.execute(
        "SELECT DISTINCT OBJECT_SCHEMA_NAME(source_object_id), OBJECT_NAME(source_object_id) FROM cdc.change_tables"
    )
    tables = sorted(cur.fetchall())
    results = []
    failures = 0
    planted_caught = None
    for schema, table in tables:
        cur.execute(
            """SELECT c.name, ty.name, c.scale FROM sys.columns c
               JOIN sys.types ty ON ty.user_type_id = c.system_type_id
               WHERE c.object_id = OBJECT_ID(%s) ORDER BY c.column_id""",
            (f"[{schema}].[{table}]",),
        )
        cols = [(n, t, s) for n, t, s in cur.fetchall() if t not in EXCLUDED_TYPES]
        cur.execute(
            """SELECT col.name FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id
               AND ic.index_id = i.index_id JOIN sys.columns col ON col.object_id = ic.object_id
               AND col.column_id = ic.column_id WHERE i.is_primary_key = 1 AND i.object_id = OBJECT_ID(%s)
               ORDER BY ic.key_ordinal""",
            (f"[{schema}].[{table}]",),
        )
        names = [c[0] for c in cols]
        # A key column of a type ekos-cdc leaves out (hierarchyid) is not in bronze. What is left of the
        # key may not be unique, so such a table compares as a multiset, like a table without a key.
        full_key = [r[0] for r in cur.fetchall()]
        key = full_key if all(k in names for k in full_key) else []
        select = ", ".join(f"[{n}]" for n in names)
        cur.execute(f"SELECT {select} FROM [{schema}].[{table}]")
        source_rows = cur.fetchall()
        lower = [n.lower() for n in names]
        part = ", ".join(f'"{k.lower()}"' for k in key)
        bronze = f'{a.catalog}."bronze_{schema.lower()}"."{table.lower()}"'
        sel = ", ".join(f'"{c}"' for c in lower)
        if key:
            q = (
                f"SELECT {sel} FROM (SELECT *, row_number() OVER (PARTITION BY {part} ORDER BY _ekos_loaded_at DESC) rn "
                f"FROM {bronze}) WHERE rn = 1 AND _ekos_op <> 'delete'"
            )
        else:
            # No key left: bronze cannot fold changes per row, so the comparison is of a table that
            # only had its snapshot (checked: no upsert or delete in bronze), as a multiset.
            q = f"SELECT {sel} FROM {bronze} WHERE _ekos_op = 'load'"
            changed = trino_query(a.trino, f"SELECT count(*) FROM {bronze} WHERE _ekos_op <> 'load'")[0][0]
            if changed:
                raise SystemExit(f"{schema}.{table} has no key and {changed} changes in bronze: not comparable")
        try:
            bronze_rows = trino_query(a.trino, q)
        except RuntimeError as e:
            results.append({"table": f"{schema}.{table}", "error": str(e)})
            failures += 1
            print(f"ERROR {schema}.{table}: {e}")
            continue
        idx_key = [names.index(k) for k in key] or list(range(len(names)))

        def canon_row(r):
            return tuple(canon(v, cols[i][1], cols[i][2]) for i, v in enumerate(r))

        s_map = {tuple(canon_row(r)[i] for i in idx_key): canon_row(r) for r in source_rows}
        b_map = {tuple(canon_row(r)[i] for i in idx_key): canon_row(r) for r in bronze_rows}
        v1 = len(source_rows) == len(bronze_rows)
        nn_s = [sum(1 for r in source_rows if r[i] is not None) for i in range(len(names))]
        nn_b = [sum(1 for r in bronze_rows if r[i] is not None) for i in range(len(names))]
        v2_diff = [names[i] for i in range(len(names)) if nn_s[i] != nn_b[i]]
        v3_diff = []
        for k, row in s_map.items():
            other = b_map.get(k)
            if other != row:
                col = None
                if other is not None:
                    col = next(names[i] for i in range(len(names)) if row[i] != other[i])
                v3_diff.append({"key": [str(x) for x in k], "column": col, "missing": other is None})
                if len(v3_diff) >= 5:
                    break
        extra = len(set(b_map) - set(s_map))
        ok = v1 and not v2_diff and not v3_diff and extra == 0
        failures += not ok
        # The planted control: the first table with rows gets one changed value; V3 must see it.
        if planted_caught is None and b_map:
            k0 = next(iter(b_map))
            row = list(b_map[k0])
            j = next((i for i in range(len(row)) if i not in idx_key), None)
            if j is not None:
                row[j] = ("planted", row[j])
                planted = dict(b_map)
                planted[k0] = tuple(row)
                planted_caught = any(planted.get(k) != v for k, v in s_map.items())
        results.append(
            {
                "table": f"{schema}.{table}",
                "rows_source": len(source_rows),
                "rows_bronze": len(bronze_rows),
                "v1": v1,
                "v2_columns_differing": v2_diff,
                "v3_rows_differing": v3_diff,
                "bronze_keys_not_in_source": extra,
                "ok": ok,
            }
        )
        print(
            f"{'ok  ' if ok else 'FAIL'} {schema}.{table}: {len(source_rows)} rows source, {len(bronze_rows)} bronze"
            + ("" if ok else f"; V2 {v2_diff[:3]} V3 {v3_diff[:2]} extra {extra}")
        )
    summary = {
        "tables": len(tables),
        "failed": failures,
        "planted_control_caught": planted_caught,
        "results": results,
    }
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, default=str)
    print(
        f"\n{len(tables) - failures} of {len(tables)} tables reconcile (V1 counts, V2 non-null per column, "
        f"V3 row by row); planted control caught: {planted_caught}"
    )
    return 0 if failures == 0 and planted_caught else 1


if __name__ == "__main__":
    sys.exit(main())
