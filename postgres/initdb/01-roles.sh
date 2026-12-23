#!/bin/sh
# Least-privilege roles. POSTGRES_USER (superuser) is only used for administration.
#
#   app       -> the API: CRUD on products and nothing else.
#   debezium  -> Debezium: REPLICATION (read the WAL through a slot) + SELECT (initial snapshot).
#
# It is a .sh (not a .sql) so it can read the passwords from environment variables.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$POSTGRES_DB" \
  -v app_password="${APP_DB_PASSWORD:-app}" \
  -v debezium_password="${DEBEZIUM_DB_PASSWORD:-debezium}" <<'SQL'
CREATE ROLE app      LOGIN PASSWORD :'app_password';
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';

-- Only these roles (and the superuser) can connect to the database
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO app, debezium;
SQL
