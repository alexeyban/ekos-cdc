#!/usr/bin/env bash
# Restores Microsoft's AdventureWorks2022 sample (OLTP) into the SQL Server of
# conformance/compose/sqlserver.yaml, with CDC still off: the demo starts from what a DBA hands over.
# The backup is Microsoft's public sample, downloaded once into ~/.cache (not redistributed here):
#   https://github.com/Microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorks2022.bak
set -euo pipefail
container="${SQLSERVER_CONTAINER:-ekos-cdc-conf-mssql-sqlserver-1}"
sa_password="${SQLSERVER_SA_PASSWORD:-Ekos-local-only1}"
cache="${HOME}/.cache/ekos-testbed/adventureworks"
bak="$cache/AdventureWorks2022.bak"
expected="d17567adb1521f972e1dc183a7216cea869c4580b5d75632425bcadbaf82ce5e"

mkdir -p "$cache"
if [[ ! -f "$bak" ]]; then
  curl -sSfL -o "$bak" https://github.com/Microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorks2022.bak
fi
actual="$(sha256sum "$bak" | cut -d' ' -f1)"
if [[ "$actual" != "$expected" ]]; then
  echo "AdventureWorks2022.bak: checksum $actual, expected $expected" >&2
  exit 1
fi
docker exec "$container" mkdir -p /var/opt/mssql/backup
docker cp "$bak" "$container:/var/opt/mssql/backup/AdventureWorks2022.bak"
docker exec -i "$container" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$sa_password" -b <<'SQL'
IF DB_ID('AdventureWorks2022') IS NOT NULL
BEGIN
  ALTER DATABASE AdventureWorks2022 SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
  DROP DATABASE AdventureWorks2022;
END
GO
RESTORE DATABASE AdventureWorks2022 FROM DISK = '/var/opt/mssql/backup/AdventureWorks2022.bak'
WITH MOVE 'AdventureWorks2022' TO '/var/opt/mssql/data/AdventureWorks2022.mdf',
     MOVE 'AdventureWorks2022_log' TO '/var/opt/mssql/data/AdventureWorks2022_log.ldf', REPLACE;
GO
USE AdventureWorks2022;
IF USER_ID('ekoscdc') IS NULL CREATE USER ekoscdc FOR LOGIN ekoscdc;
GO
SQL
echo "AdventureWorks2022 restored; CDC is off (run ekos-cdc preflight)"
