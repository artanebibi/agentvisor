#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && { pwd -W 2>/dev/null || pwd; })
name=agentvisor-test-$$
trap 'docker rm -f $name >/dev/null 2>&1 || true; docker network rm $name >/dev/null 2>&1 || true' EXIT

docker build -q -t agentvisor/migrate:dev "$root/sdk/python" >/dev/null
docker network create $name >/dev/null
docker run -d --name $name --network $name -e POSTGRES_PASSWORD=test postgres:17-alpine -c fsync=off >/dev/null
for _ in $(seq 60); do docker exec $name psql -h 127.0.0.1 -U postgres -c 'SELECT 1' >/dev/null 2>&1 && break; sleep 0.5; done
for db in east west; do
  docker exec $name createdb -U postgres $db
  docker run --rm --network $name -e DATABASE_URL="postgresql://postgres:test@$name/$db" agentvisor/migrate:dev
done
docker run --rm --network $name -e TEST_DATABASE_SERVER="postgresql://postgres:test@$name" \
  -v "$root/operator:/src" -v agentvisor-go:/go/pkg -v agentvisor-gocache:/root/.cache agentvisor/operator-tools:dev make test
