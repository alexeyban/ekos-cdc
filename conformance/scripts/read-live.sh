#!/usr/bin/env bash
# Makes the table READ_LIVE in each running conformance database and reads it with `cdc-read`
# (EKOS RFC 0308 §6). Usage: read-live.sh [postgres mysql mariadb sqlserver oracle]
# Oracle needs Instant Client on LD_LIBRARY_PATH. Local only: the passwords are the compose files'.
set -euo pipefail
cd "$(dirname "$0")/../.."
dbs=("$@")
[[ ${#dbs[@]} -gt 0 ]] || dbs=(postgres mysql mariadb sqlserver oracle)

mysql_fixture() {
  cat <<'SQL'
DROP TABLE IF EXISTS conf.read_live;
CREATE TABLE conf.read_live (id INT PRIMARY KEY, amount DECIMAL(12,2), note VARCHAR(100), at DATETIME(6)) CHARACTER SET utf8mb4;
INSERT INTO conf.read_live
WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < 10)
SELECT i, i * -1.25, CASE WHEN i % 3 <> 0 THEN CONCAT('żółć ', i) END, '2024-01-31 10:00:00.123456' FROM g;
DROP TABLE IF EXISTS conf.read_spatial;
CREATE TABLE conf.read_spatial (id INT PRIMARY KEY, at POINT, area GEOMETRY);
INSERT INTO conf.read_spatial VALUES (1, ST_GeomFromText('POINT(48.85 2.35)', 4326), NULL),
  (2, NULL, ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))'));
SQL
}

for db in "${dbs[@]}"; do
  case "$db" in
    postgres)
      docker exec -i ekos-cdc-conf-pg-postgres-1 psql -v ON_ERROR_STOP=1 -q -U app -d conf <<'SQL'
DROP TABLE IF EXISTS app.read_live;
DROP SEQUENCE IF EXISTS app.read_live_seq;
CREATE SEQUENCE app.read_live_seq;
GRANT USAGE ON SEQUENCE app.read_live_seq TO ekoscdc;
CREATE TABLE app.read_live (id int PRIMARY KEY, amount numeric(12,2), note text, at timestamp(6));
INSERT INTO app.read_live SELECT i, i * -1.25, CASE WHEN i % 3 <> 0 THEN 'żółć ' || i END,
  '2024-01-31 10:00:00.123456' FROM generate_series(1, 10) i;
SQL
      ;;
    mysql)
      mysql_fixture | docker exec -i ekos-cdc-conf-mysql-mysql-1 mysql -uroot -pEkos-local-only1 --default-character-set=utf8mb4
      ;;
    mariadb)
      mysql_fixture | docker exec -i ekos-cdc-conf-mariadb-mariadb-1 mariadb -uroot -pEkos-local-only1 --default-character-set=utf8mb4
      ;;
    sqlserver)
      docker exec -i ekos-cdc-conf-mssql-sqlserver-1 /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa \
        -P Ekos-local-only1 -b -d conf -f 65001 <<'SQL'
DROP TABLE IF EXISTS APP.read_live;
CREATE TABLE APP.read_live (id int PRIMARY KEY, amount decimal(12,2), note nvarchar(100), at datetime2(6));
INSERT INTO APP.read_live SELECT TOP 10 ROW_NUMBER() OVER (ORDER BY object_id), 0, NULL,
  '2024-01-31 10:00:00.123456' FROM sys.all_objects;
UPDATE APP.read_live SET amount = id * -1.25,
  note = CASE WHEN id % 3 <> 0 THEN NCHAR(380) + NCHAR(243) + NCHAR(322) + NCHAR(263) + ' ' + CAST(id AS varchar) END;
GO
SQL
      ;;
    oracle)
      docker exec -i ekos-cdc-conf-oracle-1 sqlplus -S -L app/app@//localhost:1521/FREEPDB1 >/dev/null <<'SQL'
WHENEVER SQLERROR CONTINUE
DROP TABLE read_live PURGE;
WHENEVER SQLERROR EXIT FAILURE
CREATE TABLE read_live (id NUMBER(10) PRIMARY KEY, amount NUMBER(12,2), note NVARCHAR2(100), at TIMESTAMP(6));
INSERT INTO read_live SELECT level, level * -1.25,
  CASE WHEN MOD(level, 3) <> 0 THEN UNISTR('\017C\00F3\0142\0107 ') || level END,
  TIMESTAMP '2024-01-31 10:00:00.123456' FROM dual CONNECT BY level <= 10;
COMMIT;
SQL
      ;;
    *)
      echo "unknown database $db" >&2
      exit 1
      ;;
  esac
done
list=$(IFS=,; echo "${dbs[*]}")
EKOS_CDC_READ_LIVE="$list" cargo test -p cdc-read --test live -- --nocapture
