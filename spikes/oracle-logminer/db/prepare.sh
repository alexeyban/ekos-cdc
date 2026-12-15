#!/usr/bin/env bash
# Prepares the spike database for LogMiner capture. Every statement here is a candidate line of the
# future `ekos-cdc preflight` DBA script (RFC 0300), so each one carries the reason it is needed.
#
# Run once after `docker compose up -d` reports the container healthy. Idempotent apart from the
# restart into ARCHIVELOG mode, which it skips when the database is already in that mode.
set -euo pipefail

container="${EKOS_CDC_SPIKE_CONTAINER:-ekos-cdc-spike-oracle}"

sys() {
  docker exec -i "$container" sqlplus -S -L / as sysdba
}

echo "== 1. ARCHIVELOG mode (LogMiner needs the archived copy once an online log is reused)"
mode="$(printf 'set heading off feedback off\nselect log_mode from v$database;\n' | sys | tr -d '[:space:]')"
if [[ "$mode" != "ARCHIVELOG" ]]; then
  sys <<'SQL'
-- The fast recovery area is where archived logs go by default; give it room for the load runs.
ALTER SYSTEM SET db_recovery_file_dest_size = 20G SCOPE=BOTH;
SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
-- The PDB does not open by itself after a restart unless its state is saved.
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;
SQL
else
  echo "already ARCHIVELOG"
fi

echo "== 2. Supplemental logging, redo log size, common capture user, test schema"
sys <<'SQL'
WHENEVER SQLERROR CONTINUE
-- Minimal supplemental logging at database level: without it LogMiner cannot even identify rows.
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- The common capture user lives in CDB$ROOT: LogMiner can only be started there in a CDB.
CREATE USER c##ekoscdc IDENTIFIED BY ekoscdc DEFAULT TABLESPACE users QUOTA UNLIMITED ON users CONTAINER=ALL;

-- Grants. The set below is the smallest that the spike needed; see FINDINGS.md for what each is for
-- and which of Debezium's documented grants turned out to be unnecessary.
GRANT CREATE SESSION TO c##ekoscdc CONTAINER=ALL;
GRANT SET CONTAINER TO c##ekoscdc CONTAINER=ALL;
GRANT LOGMINING TO c##ekoscdc CONTAINER=ALL;
GRANT EXECUTE ON SYS.DBMS_LOGMNR TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$DATABASE TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOG TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGFILE TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$ARCHIVED_LOG TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGMNR_CONTENTS TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGMNR_LOGS TO c##ekoscdc CONTAINER=ALL;
-- Read from the PDB session at snapshot time: from CDB$ROOT a common user sees only the root's
-- transactions (recordings/snapshot-without-container-data).
GRANT SELECT ON SYS.V_$TRANSACTION TO c##ekoscdc CONTAINER=ALL;
-- The flush table forces LGWR to write the redo buffer before each window (see FINDINGS.md).
GRANT CREATE TABLE TO c##ekoscdc CONTAINER=ALL;

ALTER SESSION SET CONTAINER = FREEPDB1;
-- Test schema, owned by an ordinary local user of the PDB.
CREATE USER app IDENTIFIED BY app DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE TO app;
-- Snapshot reads (AS OF SCN) of the captured tables, and the dictionary lookups for column types.
GRANT FLASHBACK ANY TABLE TO c##ekoscdc;
GRANT SELECT ANY TABLE TO c##ekoscdc;
EXIT
SQL

echo "== 3. Flush table in CDB\$ROOT"
docker exec -i "$container" sqlplus -S -L 'c##ekoscdc/ekoscdc@//localhost:1521/FREE' <<'SQL'
WHENEVER SQLERROR CONTINUE
CREATE TABLE log_mining_flush (last_scn NUMBER(19,0));
INSERT INTO log_mining_flush SELECT 0 FROM dual WHERE NOT EXISTS (SELECT 1 FROM log_mining_flush);
COMMIT;
EXIT
SQL

echo "== 4. Check"
sys <<'SQL'
set heading off feedback off
select 'log_mode=' || log_mode || ' supplemental_min=' || supplemental_log_data_min from v$database;
select 'redo group ' || group# || ' thread ' || thread# || ' ' || bytes/1024/1024 || ' MB ' || status from v$log order by group#;
SQL
