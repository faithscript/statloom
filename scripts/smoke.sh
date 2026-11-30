#!/usr/bin/env bash
# Container smoke test for Component 7, Phase A. Needs a running Docker daemon. Not part of pytest (it builds
# and starts containers); run it by hand: scripts/smoke.sh
#
# Checks: the API image builds and is non-root with no dev dependencies, tests, or secrets; the stack starts
# in order (Postgres, Kafka, topic setup, migrations, API); a submitted job's id reaches the real topic; a
# replay publishes nothing more; restarting the API does not re-run migrations; topic setup is idempotent; the
# host listener works; the API's logs are JSON and contain no secret.
#
# It uses its own compose project (statloom-smoke), a throwaway env file with generated values, and removes
# only that project's containers and volumes at the end. It uses host ports 18000, 19094, and 15433 (override with
# SMOKE_API_PORT, SMOKE_KAFKA_PORT, SMOKE_PG_PORT) and refuses to run if one is busy.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=statloom-smoke
PYTHON="${PYTHON:-python3}"
ENVFILE="$(mktemp)"
PASS=0
FAIL=0

pass() { echo "PASS  $1"; PASS=$((PASS+1)); }
fail() { echo "FAIL  $1"; FAIL=$((FAIL+1)); }
check() { local name="$1"; shift; if "$@" >/dev/null 2>&1; then pass "$name"; else fail "$name"; fi; }
dc() { docker compose -p "$PROJECT" --env-file "$ENVFILE" "$@"; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  rm -f "$ENVFILE"
}
trap cleanup EXIT

command -v docker >/dev/null || { echo "docker is not installed"; exit 2; }
docker info >/dev/null 2>&1 || { echo "the Docker daemon is not running"; exit 2; }
API_PORT="${SMOKE_API_PORT:-18000}"; KAFKA_PORT="${SMOKE_KAFKA_PORT:-19094}"; PG_PORT="${SMOKE_PG_PORT:-15433}"
for port in "$API_PORT" "$KAFKA_PORT" "$PG_PORT"; do
  if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "port $port is already in use; stop that service first"; exit 2; fi
done

PGPASS="$(openssl rand -hex 12)"
KEY="$(openssl rand -base64 32 | tr '+/' '-_')"        # 32 random bytes, url-safe base64: a valid Fernet key
cat > "$ENVFILE" <<EOF
POSTGRES_USER=statloom
POSTGRES_PASSWORD=$PGPASS
POSTGRES_DB=statloom
STATLOOM_SECRET_KEY=$KEY
API_PORT=$API_PORT
KAFKA_HOST_PORT=$KAFKA_PORT
POSTGRES_HOST_PORT=$PG_PORT
EOF

echo "== build"
dc build api
IMAGE=statloom-api:dev

echo "== image checks"
check "runs as a non-root user" bash -c "[ \"\$(docker run --rm --entrypoint id $IMAGE -u)\" != 0 ]"
check "contains no tests, private docs, or .env" docker run --rm --entrypoint sh $IMAGE -c 'test ! -e /app/tests && test ! -e /app/v1 && test ! -e /app/.env && test ! -e /app/review.md && test ! -e /app/learning.md'
check "contains no development dependencies" bash -c "! docker run --rm --entrypoint python $IMAGE -c 'import pytest'"
check "carries no secret in its configuration" bash -c "! docker image inspect $IMAGE --format '{{json .Config.Env}}' | grep -q -e '$KEY' -e '$PGPASS'"

echo "== start the stack"
# No worker (Phase B, PB7): this test checks the API's publishing in isolation, and its job's connection points at an
# address that can never answer, so a worker would claim it, retry it and republish it ("1 message" would no longer hold).
# Worker containers are tested separately (tests/deploy).
dc up -d --scale worker=0
ID="$($PYTHON scripts/smoke_client.py http://127.0.0.1:$API_PORT | tail -1)" && pass "register, submit (202), and replay through the running API" || fail "register, submit, replay through the running API"

echo "== the id reached the real topic"
MSG="$(dc exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic statloom.jobs \
      --from-beginning --max-messages 1 --timeout-ms 30000 --property print.key=true 2>/dev/null | head -1)" || true
[ "$MSG" = "$(printf '%s\t{"job_id":"%s"}' "$ID" "$ID")" ] && pass "key and value are exactly the job id" || { fail "key and value are exactly the job id (got: $MSG)"; }
COUNT="$(dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic statloom.jobs 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')" || true
[ "$COUNT" = "1" ] && pass "the replay published nothing more (1 message on the topic)" || fail "expected 1 message on the topic, found $COUNT"

echo "== setup steps"
BEFORE="$(docker inspect -f '{{.State.StartedAt}}' "${PROJECT}-migrate-1")"
dc restart api >/dev/null
AFTER="$(docker inspect -f '{{.State.StartedAt}}' "${PROJECT}-migrate-1")"
[ "$BEFORE" = "$AFTER" ] && pass "restarting the API did not re-run migrations" || fail "migrations ran again"
check "topic setup is idempotent (second run succeeds)" dc run --rm kafka-init
PARTS="$(dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic statloom.jobs 2>/dev/null | grep -c 'Partition:')" || true
[ "$PARTS" = "6" ] && pass "the jobs topic has 6 partitions" || fail "expected 6 partitions, found $PARTS"
check "the API is ready again after the restart" "$PYTHON" scripts/smoke_client.py http://127.0.0.1:$API_PORT --ready-only

echo "== host listener"
if "$PYTHON" -c "import confluent_kafka" 2>/dev/null; then
  check "the host reaches Kafka through the advertised 127.0.0.1 listener" "$PYTHON" -c "
from confluent_kafka.admin import AdminClient
t = AdminClient({'bootstrap.servers': '127.0.0.1:$KAFKA_PORT'}).list_topics('statloom.jobs', timeout=15).topics['statloom.jobs']
assert len(t.partitions) == 6"
else
  echo "SKIP  host listener check (set PYTHON to an interpreter with confluent_kafka)"
fi

echo "== logs"
LOGS="$(dc logs --no-log-prefix api 2>&1)"
echo "$LOGS" | "$PYTHON" -c "
import json, sys
lines = [l for l in sys.stdin.read().splitlines() if l.strip()]
bad = [l for l in lines if not l.startswith('{')]
[json.loads(l) for l in lines if l.startswith('{')]
assert lines and not bad, bad[:3]" >/dev/null 2>&1 && pass "every API log line is a JSON object" || fail "some API log lines are not JSON"
echo "$LOGS" | grep -q -e "$KEY" -e "$PGPASS" && fail "a secret appears in the API logs" || pass "no secret appears in the API logs"

echo
echo "$PASS passed, $FAIL failed"
[ "$FAIL" = "0" ]
