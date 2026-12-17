#!/usr/bin/env bash
# Prepares MySQL in compose/mysql.yaml for the conformance harness (EKOS RFC 0306): database `conf` and three
# users — `dbzuser` (Debezium's documented grants: SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE,
# REPLICATION CLIENT, LOCK TABLES), `ekoscdc` (ekos-cdc: the same capture grants) and `app` (the scenarios'
# sessions, all rights on `conf`). Idempotent; `--fresh` drops and recreates the database. Local only: the
# passwords are the compose file's.
set -euo pipefail
container="${MYSQL_CONTAINER:-ekos-cdc-conf-mysql-mysql-1}"
root_password="${MYSQL_ROOT_PASSWORD:-Ekos-local-only1}"
fresh="${1:-}"

sql() {
  docker exec -i "$container" "${MYSQL_CLIENT:-mysql}" -uroot -p"$root_password" -h127.0.0.1 --silent 2>/dev/null
  return $?
}

for _ in $(seq 1 60); do
  if echo "SELECT 1" | sql >/dev/null; then break; fi
  sleep 2
done

if [[ "$fresh" == "--fresh" ]]; then
  echo "DROP DATABASE IF EXISTS conf;" | sql
fi

sql <<'SQL'
CREATE DATABASE IF NOT EXISTS conf;
CREATE USER IF NOT EXISTS 'dbzuser'@'%' IDENTIFIED BY 'Dbz-local-only1';
CREATE USER IF NOT EXISTS 'ekoscdc'@'%' IDENTIFIED BY 'Ekoscdc-local-only1';
CREATE USER IF NOT EXISTS 'app'@'%' IDENTIFIED BY 'App-local-only1';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'dbzuser'@'%';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'ekoscdc'@'%';
GRANT ALL ON conf.* TO 'app'@'%';
FLUSH PRIVILEGES;
SQL
echo "mysql: database conf ready (app, dbzuser, ekoscdc)"
