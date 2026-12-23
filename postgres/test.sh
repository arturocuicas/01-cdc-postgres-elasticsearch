#!/usr/bin/env bash
# Starts ONLY a throwaway Postgres with the same configuration as the compose file, runs the
# schema tests (tests/schema_test.sql) and the API's SQL tests (cargo, #[ignore]), and
# removes it at the end. Does not need the rest of the stack.
#
#   ./postgres/test.sh            # schema + API
#   SKIP_API=1 ./postgres/test.sh # schema only
set -euo pipefail
cd "$(dirname "$0")"

NAME=sd01-pg-test
PORT=${PG_TEST_PORT:-55432}
IMAGE=${PG_IMAGE:-postgres:18}

docker rm -f "$NAME" >/dev/null 2>&1 || true
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT

echo "==> Starting $IMAGE on 127.0.0.1:$PORT"
docker run -d --name "$NAME" \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=catalog \
  -p "127.0.0.1:$PORT:5432" \
  -v "$PWD/initdb:/docker-entrypoint-initdb.d:ro" \
  -v "$PWD/postgresql.conf:/etc/postgresql/postgresql.conf:ro" \
  "$IMAGE" -c config_file=/etc/postgresql/postgresql.conf >/dev/null

# During initialization the temporary server does not listen on TCP: wait for the final one
for _ in $(seq 1 60); do
  docker exec "$NAME" pg_isready -q -h 127.0.0.1 -U postgres -d catalog && break
  sleep 1
done
docker exec "$NAME" pg_isready -q -h 127.0.0.1 -U postgres -d catalog || {
  docker logs "$NAME"; echo "Postgres did not start"; exit 1; }

echo "==> Schema tests"
docker exec -i "$NAME" psql -X -q -U postgres -d catalog < tests/schema_test.sql 2>&1 | sed 's/^NOTICE:  /  /'

if [[ -z "${SKIP_API:-}" ]]; then
  echo "==> API SQL tests (cargo test --test pg -- --ignored)"
  (cd ../api && DATABASE_URL="postgresql://app:app@127.0.0.1:$PORT/catalog" cargo test -q --test pg -- --ignored)
fi
