#!/usr/bin/env bash
# Prepares SQL Server in compose/sqlserver.yaml for the conformance harness (EKOS RFC 0305): databases
# `conf` and `conf2` (the second for `database.names` scenarios) with CDC enabled and snapshot isolation allowed, schema APP, and three logins — `dbzuser`
# (Debezium: db_owner, its documented simple setup), `ekoscdc` (ekos-cdc: SELECT on APP and cdc, VIEW
# DATABASE STATE, VIEW SERVER STATE for the Agent check) and `app` (the scenarios' sessions). Idempotent;
# `--fresh` drops and recreates the database. Local only: the passwords are the compose file's.
set -euo pipefail
container="${SQLSERVER_CONTAINER:-ekos-cdc-conf-mssql-sqlserver-1}"
sa_password="${SQLSERVER_SA_PASSWORD:-Ekos-local-only1}"
fresh="${1:-}"

sql() {
  docker exec -i "$container" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$sa_password" -b
  return $?
}

for _ in $(seq 1 60); do
  if echo "SELECT 1" | sql >/dev/null 2>&1; then break; fi
  sleep 2
done

for db in conf conf2; do
if [[ "$fresh" == "--fresh" ]]; then
  sql <<SQL
IF DB_ID('$db') IS NOT NULL BEGIN ALTER DATABASE $db SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE $db; END
SQL
fi

sql <<SQL
IF DB_ID('$db') IS NULL CREATE DATABASE $db;
GO
ALTER DATABASE $db SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
USE $db;
IF SCHEMA_ID('APP') IS NULL EXEC('CREATE SCHEMA APP');
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = '$db') = 0 EXEC sys.sp_cdc_enable_db;
GO
USE master;
IF SUSER_ID('dbzuser') IS NULL CREATE LOGIN dbzuser WITH PASSWORD = 'Dbz-local-only1', CHECK_POLICY = OFF;
IF SUSER_ID('ekoscdc') IS NULL CREATE LOGIN ekoscdc WITH PASSWORD = 'Ekoscdc-local-only1', CHECK_POLICY = OFF;
IF SUSER_ID('app') IS NULL CREATE LOGIN app WITH PASSWORD = 'App-local-only1', CHECK_POLICY = OFF;
GRANT VIEW SERVER STATE TO ekoscdc;
GO
USE $db;
IF USER_ID('dbzuser') IS NULL CREATE USER dbzuser FOR LOGIN dbzuser;
IF USER_ID('ekoscdc') IS NULL CREATE USER ekoscdc FOR LOGIN ekoscdc;
IF USER_ID('app') IS NULL CREATE USER app FOR LOGIN app WITH DEFAULT_SCHEMA = APP;
ALTER ROLE db_owner ADD MEMBER dbzuser;
ALTER ROLE db_owner ADD MEMBER app;
GRANT SELECT ON SCHEMA::APP TO ekoscdc;
GRANT SELECT ON SCHEMA::cdc TO ekoscdc;
GRANT VIEW DATABASE STATE TO ekoscdc;
GO
SQL
done
echo "SQL Server ready: databases conf and conf2, schema APP, logins dbzuser / ekoscdc / app"
