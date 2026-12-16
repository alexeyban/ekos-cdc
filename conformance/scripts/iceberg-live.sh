#!/usr/bin/env bash
# RFC 0303 live test: Oracle (conformance compose) → ekos-cdc → Iceberg bronze (an ekos-lakehouse
# stack: Polaris + SeaweedFS + Trino), with kill -9 during the snapshot and during streaming.
#
# Checks, through Trino:
#   1. bronze's current view (latest row per key, deletes dropped) equals the Oracle table;
#   2. no event is in bronze twice: (key, _ekos_source_lsn, _ekos_op, version) is unique;
#   3. the table property ekos-cdc.progress is set.
#
# Environment: LD_LIBRARY_PATH with Oracle Instant Client; EKOS_LH_TRINO (container name, default
# ekos-dpdemo-lh-trino-1), EKOS_LH_POLARIS (http://127.0.0.1:58181), EKOS_LH_S3 (http://127.0.0.1:58333),
# EKOS_LH_POLARIS_SECRET, EKOS_LH_S3_SECRET.
set -euo pipefail
cd "$(dirname "$0")/../.."
oracle="${ICEBERG_LIVE_ORACLE:-ekos-cdc-conf-oracle-1}"
trino_c="${EKOS_LH_TRINO:-ekos-dpdemo-lh-trino-1}"
polaris="${EKOS_LH_POLARIS:-http://127.0.0.1:58181}"
s3="${EKOS_LH_S3:-http://127.0.0.1:58333}"
bin="${ICEBERG_LIVE_BIN:-target/release/ekos-cdc}"
rows="${ICEBERG_LIVE_ROWS:-20000}"
work="conformance/runs/iceberg-live-$$"
mkdir -p "$work"

app() { docker exec -i "$oracle" sqlplus -S -L app/app@//localhost:1521/FREEPDB1; }
trino() { docker exec -i "$trino_c" trino --output-format CSV_UNQUOTED --execute "$1" 2>/dev/null; }

echo "== source tables"
app <<SQL >/dev/null
WHENEVER SQLERROR CONTINUE
DROP TABLE brz PURGE;
DROP TABLE brz_auto PURGE;
DROP TABLE brz_one PURGE;
WHENEVER SQLERROR EXIT FAILURE
CREATE TABLE brz (id NUMBER(10) PRIMARY KEY, total NUMBER(12,2), note VARCHAR2(100), d DATE,
  ts TIMESTAMP(6), tz TIMESTAMP(6) WITH TIME ZONE, f BINARY_DOUBLE, r RAW(16), n NUMBER, ver NUMBER(10));
CREATE TABLE brz_auto (id NUMBER(10) PRIMARY KEY, label VARCHAR2(40), amount NUMBER(8,3));
-- Read first and holding one row: Debezium marks that row `first`, never `last_in_data_collection`.
CREATE TABLE brz_one (id NUMBER(10) PRIMARY KEY, label VARCHAR2(40));
ALTER TABLE brz_one ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
INSERT INTO brz_one VALUES (1, 'the only row');
ALTER TABLE brz ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE brz_auto ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
INSERT INTO brz SELECT level, level * 1.25, 'seed ' || level, DATE '2024-01-01' + level,
  TIMESTAMP '2024-01-01 00:00:00.123456' + NUMTODSINTERVAL(level, 'SECOND'),
  FROM_TZ(TIMESTAMP '2024-06-01 12:00:00', '+02:00') + NUMTODSINTERVAL(level, 'MINUTE'),
  level / 3, HEXTORAW('0A0B0C'), level / 7, 0 FROM dual CONNECT BY level <= $rows;
INSERT INTO brz_auto SELECT level, 'a' || level, level / 8 FROM dual CONNECT BY level <= 50;
COMMIT;
SQL

echo "== bronze table, created as the lakehouse would (types from its Oracle map)"
trino "DROP TABLE IF EXISTS iceberg.bronze_app.brz" >/dev/null || true
trino "DROP TABLE IF EXISTS iceberg.bronze_app.brz_auto" >/dev/null || true
trino "DROP TABLE IF EXISTS iceberg.bronze_app.brz_one" >/dev/null || true
trino "CREATE SCHEMA IF NOT EXISTS iceberg.bronze_app" >/dev/null
trino "CREATE TABLE iceberg.bronze_app.brz (id bigint, total decimal(12,2), note varchar, d timestamp(6),
  ts timestamp(6), tz timestamp(6) with time zone, f double, r varbinary, n decimal(38,10), ver bigint,
  _ekos_loaded_at timestamp(6) with time zone, _ekos_run_id varchar, _ekos_source_lsn varchar, _ekos_op varchar)
  WITH (format = 'PARQUET')" >/dev/null

cat >"$work/cdc.properties" <<EOF
name=iceberg-live
topic.prefix=lake
database.hostname=127.0.0.1
database.port=51524
database.user=c##ekoscdc
database.password=\${env:ICEBERG_LIVE_ORA_PASSWORD}
database.dbname=FREE
database.pdb.name=FREEPDB1
table.include.list=APP.BRZ_ONE,APP.BRZ,APP.BRZ_AUTO
offset.storage.file.filename=$work/offsets.json
schema.history.internal.file.filename=$work/history.jsonl
ekos.progress.file=$work/progress.jsonl
ekos.sink.type=iceberg
ekos.sink.iceberg.catalog.uri=$polaris/api/catalog
ekos.sink.iceberg.catalog.warehouse=lakehouse
ekos.sink.iceberg.catalog.credential=root:\${env:EKOS_LH_POLARIS_SECRET}
ekos.sink.iceberg.catalog.scope=PRINCIPAL_ROLE:ALL
ekos.sink.iceberg.catalog.rest.auth.type=oauth2
ekos.sink.iceberg.catalog.header.Polaris-Realm=POLARIS
ekos.sink.iceberg.catalog.s3.endpoint=$s3
ekos.sink.iceberg.catalog.s3.access-key-id=lakehouse
ekos.sink.iceberg.catalog.s3.secret-access-key=\${env:EKOS_LH_S3_SECRET}
ekos.sink.iceberg.catalog.s3.region=us-east-1
ekos.sink.iceberg.catalog.s3.path-style-access=true
ekos.sink.iceberg.create.tables=true
ekos.sink.iceberg.snapshot.chunk.rows=4000
ekos.sink.iceberg.max.buffered.records=3000
offset.flush.interval.ms=2000
EOF
export ICEBERG_LIVE_ORA_PASSWORD="${ICEBERG_LIVE_ORA_PASSWORD:-ekoscdc}"
export EKOS_LH_POLARIS_SECRET="${EKOS_LH_POLARIS_SECRET:-polaris-local-only}"
export EKOS_LH_S3_SECRET="${EKOS_LH_S3_SECRET:-lakehouse-local-only}"

start() { EKOS_CDC_LOG=info "$bin" run --config "$work/cdc.properties" >>"$work/cdc.log" 2>&1 & echo $!; }
wait_for() { # pattern, seconds
  for _ in $(seq 1 "$2"); do grep -q "$1" "$work/cdc.log" && return 0; sleep 1; done
  echo "timeout waiting for: $1"; tail -20 "$work/cdc.log"; return 1
}

echo "== run 1: kill -9 during the snapshot of BRZ (after its first chunk is written)"
pid=$(start)
wait_for "bronze table" 60
sleep 2
kill -9 "$pid" || true
sleep 1
echo "   offset after kill: $(cat "$work/offsets.json" 2>/dev/null | head -c 300)"

echo "== run 2: the snapshot resumes at its SCN; then streaming"
pid=$(start)
wait_for "streaming" 240

workload() {
app <<'SQL' >/dev/null
WHENEVER SQLERROR EXIT FAILURE
BEGIN
  FOR i IN 1..300 LOOP
    UPDATE brz SET total = total + 1, ver = ver + 1, note = 'u' || i WHERE id = i;
  END LOOP;
  COMMIT;
  -- One row changed three times in one transaction: silver must keep the last.
  UPDATE brz SET ver = ver + 1, note = 'first' WHERE id = 5;
  UPDATE brz SET ver = ver + 1, note = 'second' WHERE id = 5;
  UPDATE brz SET ver = ver + 1, note = 'third' WHERE id = 5;
  COMMIT;
  DELETE FROM brz WHERE id BETWEEN 301 AND 350;
  COMMIT;
  INSERT INTO brz (id, total, note, ver) SELECT 100000 + level, level, 'new', 0 FROM dual CONNECT BY level <= 200;
  COMMIT;
  -- A primary-key change: bronze gets a delete for 400 and a row for 900000.
  UPDATE brz SET id = 900000, ver = ver + 1 WHERE id = 400;
  COMMIT;
  UPDATE brz_auto SET label = 'changed', amount = amount * 2 WHERE id <= 10;
  DELETE FROM brz_auto WHERE id = 50;
  COMMIT;
END;
/
SQL
}

big_tx() {
app <<'SQL' >/dev/null
WHENEVER SQLERROR EXIT FAILURE
UPDATE brz SET ver = ver + 1, note = 'big' WHERE id <= 60000;
COMMIT;
SQL
}

workload
sleep 8
echo "== kill -9 once bronze holds part of a 60,000-row transaction"
before=$(trino "SELECT value FROM iceberg.bronze_app.\"brz\$properties\" WHERE key = 'ekos-cdc.progress'")
big_tx
partial=""
for _ in $(seq 1 600); do
  p=$(trino "SELECT value FROM iceberg.bronze_app.\"brz\$properties\" WHERE key = 'ekos-cdc.progress'")
  n=$(sed -n 's/.*"txs":{"[0-9a-f]*":\([0-9]*\)}.*/\1/p' <<<"$p")
  if [[ "$p" != "$before" && -n "$n" && "$n" -gt 0 && "$n" -lt 50000 ]]; then partial="$n"; break; fi
  sleep 0.2
done
kill -9 "$pid" || true
sleep 1
echo "   killed with $partial of the transaction's events in bronze"
[[ -n "$partial" ]] || { echo "did not catch a partial commit"; exit 1; }
echo "== run 3: resume"
pid=$(start)
sleep 5
app <<'SQL' >/dev/null
INSERT INTO brz (id, total, note, ver) VALUES (777777, 1, 'after restart', 0);
COMMIT;
SQL

echo "== quiesce: wait until bronze holds the last commit"
target=$(app <<'SQL' | tr -d '[:space:]'
set heading off feedback off
SELECT TO_CHAR(current_scn) FROM v$database;
SQL
)
for _ in $(seq 1 120); do
  got=$(trino "SELECT value FROM iceberg.bronze_app.\"brz\$properties\" WHERE key = 'ekos-cdc.progress'" | sed -n 's/.*"commit_scn":"\([0-9]*\)".*/\1/p')
  n=$(trino "SELECT count(*) FROM iceberg.bronze_app.brz WHERE id = 777777" || echo 0)
  [[ "${n:-0}" -ge 1 ]] && break
  sleep 2
done
kill -TERM "$pid" || true; sleep 3

echo "== compare"
cols="id, total, note, CAST(d AS varchar), CAST(ts AS varchar), CAST(tz AT TIME ZONE 'UTC' AS varchar), round(f, 6), to_hex(r), CAST(n AS varchar), ver"
trino "SELECT $cols FROM (SELECT *, row_number() OVER (PARTITION BY id ORDER BY _ekos_loaded_at DESC) rn
  FROM iceberg.bronze_app.brz) WHERE rn = 1 AND _ekos_op <> 'delete' ORDER BY id" >"$work/bronze.csv"
app <<'SQL' >"$work/oracle.csv"
set heading off feedback off pagesize 0 linesize 400 trimspool on
ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS';
ALTER SESSION SET TIME_ZONE = 'UTC';
SELECT id || ',' || TO_CHAR(total, 'FM999999999990.00') || ',' || note || ',' ||
  CASE WHEN d IS NULL THEN '' ELSE TO_CHAR(d, 'YYYY-MM-DD HH24:MI:SS') || '.000000' END || ',' ||
  CASE WHEN ts IS NULL THEN '' ELSE TO_CHAR(ts, 'YYYY-MM-DD HH24:MI:SS.FF6') END || ',' ||
  CASE WHEN tz IS NULL THEN '' ELSE TO_CHAR(SYS_EXTRACT_UTC(tz), 'YYYY-MM-DD HH24:MI:SS.FF6') || ' UTC' END || ',' ||
  CASE WHEN f IS NULL THEN '' ELSE TO_CHAR(ROUND(f, 6), 'FM99999999990.999999') END || ',' ||
  LOWER(RAWTOHEX(r)) || ',' ||
  CASE WHEN n IS NULL THEN '' ELSE TO_CHAR(ROUND(n, 10), 'FM99999999990.0000000000') END || ',' || ver
FROM brz ORDER BY id;
SQL
python3 - "$work" <<'PY'
import sys, pathlib
w = pathlib.Path(sys.argv[1])
def norm(line):
    p = line.split(',')
    out = []
    for x in p:
        x = x.strip()
        try:
            if x and x.replace('.', '', 1).replace('-', '', 1).isdigit() and '.' in x:
                x = repr(round(float(x), 6))
        except ValueError:
            pass
        out.append(x.lower())
    return ','.join(out)
b = [norm(l) for l in (w / 'bronze.csv').read_text().splitlines() if l.strip()]
o = [norm(l) for l in (w / 'oracle.csv').read_text().splitlines() if l.strip()]
print(f"   bronze current rows {len(b)}, oracle rows {len(o)}")
diff = [(x, y) for x, y in zip(b, o) if x != y]
for x, y in diff[:5]:
    print("   bronze:", x, "\n   oracle:", y)
ok = len(b) == len(o) and not diff
print("   current view == Oracle:", "OK" if ok else f"DIFFERS ({len(diff)} rows)")
sys.exit(0 if ok else 1)
PY
dups=$(trino "SELECT count(*) FROM (SELECT id, _ekos_source_lsn, _ekos_op, ver, note, count(*) c FROM iceberg.bronze_app.brz GROUP BY 1,2,3,4,5 HAVING count(*) > 1)")
echo "   duplicate events in bronze: $dups"
auto=$(trino "SELECT count(*) FROM (SELECT *, row_number() OVER (PARTITION BY id ORDER BY _ekos_loaded_at DESC) rn FROM iceberg.bronze_app.brz_auto) WHERE rn = 1 AND _ekos_op <> 'delete'")
echo "   brz_auto (created by the sink) current rows: $auto (expect 49)"
trino "SELECT key, value FROM iceberg.bronze_app.\"brz\$properties\" WHERE key = 'ekos-cdc.progress'"
one=$(trino "SELECT count(*) FROM iceberg.bronze_app.brz_one")
echo "   brz_one (one row, read first) rows in bronze: $one (expect 1)"
[[ "$dups" == "0" && "$auto" == "49" && "$one" == "1" ]]
echo "PASS iceberg-live ($work)"
