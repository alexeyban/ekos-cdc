#!/usr/bin/env bash
# Prepares PostgreSQL in compose/postgres.yaml for the conformance harness (EKOS RFC 0307): database
# `conf` with schema `app`, and three roles — `app` (owns the scenarios' tables, runs their sessions),
# `dbzuser` (Debezium) and `ekoscdc` (ekos-cdc). Both capture roles have REPLICATION and are members of
# `app`: creating a publication for a table needs its ownership (Debezium's documented
# `publication.autocreate.mode=filtered` setup), and CREATE on the database for the publication itself.
# Idempotent; `--fresh` drops and recreates the database (and every replication slot on it).
# Local only: the passwords are the compose file's.
set -euo pipefail
container="${POSTGRES_CONTAINER:-ekos-cdc-conf-pg-postgres-1}"
fresh="${1:-}"

psql_as() {
  local db="$1"
  docker exec -i "$container" psql -v ON_ERROR_STOP=1 -q -U postgres -d "$db"
  return $?
}

for _ in $(seq 1 60); do
  if echo "SELECT 1" | psql_as postgres >/dev/null 2>&1; then break; fi
  sleep 2
done

if [[ "$fresh" == "--fresh" ]]; then
  psql_as postgres <<'SQL'
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = 'conf' AND NOT active;
DROP DATABASE IF EXISTS conf WITH (FORCE);
SQL
fi

psql_as postgres <<'SQL'
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app') THEN
    CREATE ROLE app LOGIN PASSWORD 'App-local-only1';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dbzuser') THEN
    CREATE ROLE dbzuser LOGIN REPLICATION PASSWORD 'Dbz-local-only1';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ekoscdc') THEN
    CREATE ROLE ekoscdc LOGIN REPLICATION PASSWORD 'Ekoscdc-local-only1';
  END IF;
END $$;
GRANT app TO dbzuser, ekoscdc;
SELECT 'CREATE DATABASE conf OWNER app' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'conf')
\gexec
GRANT CONNECT, CREATE ON DATABASE conf TO dbzuser, ekoscdc;
SQL

psql_as conf <<'SQL'
CREATE SCHEMA IF NOT EXISTS app AUTHORIZATION app;
GRANT USAGE ON SCHEMA app TO dbzuser, ekoscdc;
ALTER DEFAULT PRIVILEGES FOR ROLE app IN SCHEMA app GRANT SELECT ON TABLES TO dbzuser, ekoscdc;
SQL
echo "postgres: database conf ready (app, dbzuser, ekoscdc)"
