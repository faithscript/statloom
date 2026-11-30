#!/usr/bin/env bash
# Run one named query from ops/job_queries.sql in a READ ONLY transaction, through psql inside the Postgres container
# (Compose) or pod (Kubernetes). Nothing is installed on the host and nothing is written.
#
#   scripts/ops_query.sh compose <name>   uses `docker compose` in this directory (COMPOSE_PROJECT_NAME / --env-file
#                                         via COMPOSE_ARGS, e.g. COMPOSE_ARGS="-p statloom-c1 --env-file /tmp/x.env")
#   scripts/ops_query.sh k8s <name>       uses kubectl (KUBE_CONTEXT, default kind-statloom; namespace statloom)
#   scripts/ops_query.sh list             prints the query names
set -euo pipefail
cd "$(dirname "$0")/.."
FILE=ops/job_queries.sql
names() { sed -n 's/^-- name: \([a-z_]*\)$/\1/p' "$FILE"; }
[ "${1:-}" = list ] && { names; exit 0; }
[ $# -eq 2 ] || { echo "usage: $0 compose|k8s <query name>   ($0 list for the names)" >&2; exit 2; }
where="$1"; name="$2"
names | grep -qx "$name" || { echo "no query named '$name' in $FILE" >&2; exit 2; }
# the block: from its `-- name:` line to the first line that ends with a semicolon
sql="$(awk -v n="-- name: $name" '$0 == n {on=1} on {print} on && /;[[:space:]]*$/ {exit}' "$FILE")"
script="$(printf 'BEGIN TRANSACTION READ ONLY;\n%s\nROLLBACK;\n' "$sql")"
psql_in='psql -X -q -v ON_ERROR_STOP=1 -P footer=off -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
case "$where" in
  compose) printf '%s' "$script" | docker compose ${COMPOSE_ARGS:-} exec -T postgres sh -c "$psql_in" ;;
  k8s)     printf '%s' "$script" | kubectl --context "${KUBE_CONTEXT:-kind-statloom}" -n statloom exec -i postgres-0 -- sh -c "$psql_in" ;;
  *)       echo "unknown target '$where' (compose or k8s)" >&2; exit 2 ;;
esac
