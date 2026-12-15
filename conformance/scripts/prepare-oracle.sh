#!/usr/bin/env bash
# Prepares the conformance Oracle: ARCHIVELOG, supplemental logging, and two capture users so the tools
# never share state — c##dbzuser with Debezium 3.7's documented grants, c##ekoscdc with ekos-cdc's
# minimal set (the P1.1 findings) — plus the APP schema in FREEPDB1 that scenarios write to.
set -euo pipefail
container="${EKOS_CDC_CONF_ORACLE:-ekos-cdc-conf-oracle-1}"
sys() { docker exec -i "$container" sqlplus -S -L / as sysdba; }

for _ in $(seq 1 90); do
  [[ "$(docker inspect -f '{{.State.Health.Status}}' "$container")" == healthy ]] && break
  sleep 5
done

mode="$(printf 'set heading off feedback off\nselect log_mode from v$database;\n' | sys | tr -d '[:space:]')"
if [[ "$mode" != "ARCHIVELOG" ]]; then
  sys <<'SQL' >/dev/null
ALTER SYSTEM SET db_recovery_file_dest_size = 20G SCOPE=BOTH;
SHUTDOWN IMMEDIATE
STARTUP MOUNT
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;
SQL
fi

sys <<'SQL' >/dev/null
WHENEVER SQLERROR CONTINUE
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Debezium 3.7, "Creating the connector's LogMiner user" (default tablespace instead of logminer_tbs).
CREATE USER c##dbzuser IDENTIFIED BY dbz DEFAULT TABLESPACE users QUOTA UNLIMITED ON users CONTAINER=ALL;
GRANT CREATE SESSION TO c##dbzuser CONTAINER=ALL;
GRANT SET CONTAINER TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$DATABASE TO c##dbzuser CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ANY TABLE TO c##dbzuser CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO c##dbzuser CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO c##dbzuser CONTAINER=ALL;
GRANT LOGMINING TO c##dbzuser CONTAINER=ALL;
GRANT CREATE TABLE TO c##dbzuser CONTAINER=ALL;
GRANT LOCK ANY TABLE TO c##dbzuser CONTAINER=ALL;
GRANT CREATE SEQUENCE TO c##dbzuser CONTAINER=ALL;
GRANT EXECUTE ON DBMS_LOGMNR TO c##dbzuser CONTAINER=ALL;
GRANT EXECUTE ON DBMS_LOGMNR_D TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOG TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOG_HISTORY TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_LOGS TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_CONTENTS TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_PARAMETERS TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$LOGFILE TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVED_LOG TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVE_DEST_STATUS TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$TRANSACTION TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$MYSTAT TO c##dbzuser CONTAINER=ALL;
GRANT SELECT ON V_$STATNAME TO c##dbzuser CONTAINER=ALL;

-- ekos-cdc: the minimal set measured in spike P1.1.
CREATE USER c##ekoscdc IDENTIFIED BY ekoscdc DEFAULT TABLESPACE users QUOTA UNLIMITED ON users CONTAINER=ALL;
GRANT CREATE SESSION, SET CONTAINER, LOGMINING, CREATE TABLE TO c##ekoscdc CONTAINER=ALL;
GRANT EXECUTE ON SYS.DBMS_LOGMNR TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$DATABASE TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOG TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGFILE TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$ARCHIVED_LOG TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGMNR_CONTENTS TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$LOGMNR_LOGS TO c##ekoscdc CONTAINER=ALL;
GRANT SELECT ON SYS.V_$TRANSACTION TO c##ekoscdc CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE, SELECT ANY TABLE TO c##ekoscdc CONTAINER=ALL;

ALTER SESSION SET CONTAINER = FREEPDB1;
CREATE USER app IDENTIFIED BY app DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE TO app;
EXIT
SQL
echo "prepared: $(printf 'set heading off feedback off\nselect log_mode||'"' '"'||supplemental_log_data_min from v$database;\n' | sys | tr -s '[:space:]' ' ')"
