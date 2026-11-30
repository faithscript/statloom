#!/usr/bin/env bash
# Deploy Statloom to the local kind cluster, in order (Component 7 Phase B, PB8 and amendment A5).
#
#   scripts/k8s/deploy.sh <overlay> [--skip-build]
#     overlay: kind | kind-test | a path to a kustomization directory (e.g. a test's own overlay)
#   env: STATLOOM_KIND_CLUSTER (default statloom), STATLOOM_DEPLOY_TIMEOUT seconds per stage (default 300)
#
# Stages (each object carries statloom.io/stage; the rendered overlay is applied one stage at a time):
#   1 config   namespace and the ConfigMap (named statloom-config-<content hash>, so old pods keep theirs); the Secret
#              statloom-secrets is created from freshly generated values if, and only if, it does not exist
#   2 backing  development Postgres and Kafka; wait until both StatefulSets are rolled out and Ready
#   3 setup    the migration and topic Jobs, named migrate-<deploy id> and topic-init-<deploy id> for THIS deploy and
#              running THIS build's image; wait until each is Complete. If either Fails or times out: print its logs,
#              exit 1, and do NOT apply stage 4 (a Job from an earlier deploy can never satisfy this wait)
#   4 app      the API and worker Deployments (rolling update, maxUnavailable 0); wait for both rollouts
# Then: finished setup Jobs of earlier deploys, and ConfigMaps no ReplicaSet, Job or Pod still references, are pruned.
#
# Fresh install and repeated deploy run the same steps. Every step is idempotent (apply; alembic at head does
# nothing; the topic job verifies an existing topic and fails on an incompatible one), so after ANY failure the safe
# retry is: fix the cause, run this script again. What a partial failure leaves behind is described in
# v1/component7plan.md (Phase B, "Deployment failure and retry").
set -euo pipefail
cd "$(dirname "$0")/../.."
ROOT="$(pwd -P)"
overlay="${1:-}"; shift || true
build=1
for a in "$@"; do case "$a" in --skip-build) build=0 ;; *) echo "unknown option $a" >&2; exit 2 ;; esac; done
case "$overlay" in
  kind|kind-test) odir="$ROOT/k8s/overlays/$overlay" ;;
  "") echo "usage: $0 kind|kind-test|<overlay dir> [--skip-build]" >&2; exit 2 ;;
  *) odir="$(cd "$overlay" && pwd -P)" ;;
esac
[ -f "$odir/kustomization.yaml" ] || { echo "no kustomization.yaml in $odir" >&2; exit 2; }
cluster="${STATLOOM_KIND_CLUSTER:-statloom}"
ctx="kind-$cluster"
T="${STATLOOM_DEPLOY_TIMEOUT:-300}"
k() { kubectl --context "$ctx" -n statloom "$@"; }
log() { printf '%s deploy: %s\n' "$(date -u +%H:%M:%S)" "$*"; }
kind get clusters 2>/dev/null | grep -qx "$cluster" || { echo "no kind cluster named $cluster (scripts/k8s/up.sh)" >&2; exit 2; }

# --- images: build, tag by content, load into the node --------------------------------------------------------------
sha="$(git rev-parse --short=12 HEAD 2>/dev/null || echo nogit)"
if [ "$build" = 1 ]; then
  log "building images"
  docker build -q -f docker/Dockerfile.api -t statloom-api:build . >/dev/null
  docker build -q -f docker/Dockerfile.worker -t statloom-worker:build . >/dev/null
fi
api_id="$(docker image inspect -f '{{.Id}}' statloom-api:build)"
wrk_id="$(docker image inspect -f '{{.Id}}' statloom-worker:build)"
# dev-<commit>-<image content id>: two different builds can never share a tag, even from a dirty tree
api_tag="dev-$sha-${api_id#sha256:}"; api_tag="${api_tag:0:33}"
wrk_tag="dev-$sha-${wrk_id#sha256:}"; wrk_tag="${wrk_tag:0:33}"
docker tag statloom-api:build "statloom-api:$api_tag"
docker tag statloom-worker:build "statloom-worker:$wrk_tag"
log "loading statloom-api:$api_tag and statloom-worker:$wrk_tag into $cluster"
kind load docker-image --name "$cluster" "statloom-api:$api_tag" "statloom-worker:$wrk_tag" >/dev/null

# --- render this deploy's manifests ------------------------------------------------------------------------------------
deploy_id="d$(date -u +%Y%m%d%H%M%S)-$(openssl rand -hex 2)"
gen="$(mktemp -d "${TMPDIR:-/tmp}/statloom-deploy.XXXXXX")"; gen="$(cd "$gen" && pwd -P)"
cleanup() { rm -f "$gen/kustomization.yaml" "$gen/rendered.yaml"; rmdir "$gen" 2>/dev/null || true; }
trap cleanup EXIT
rel="$(python3 -c 'import os,sys; print(os.path.relpath(sys.argv[1], sys.argv[2]))' "$odir" "$gen")"
cat > "$gen/kustomization.yaml" <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - $rel
images:
  - name: statloom-api
    newTag: $api_tag
  - name: statloom-worker
    newTag: $wrk_tag
labels:
  - pairs:
      statloom.io/deploy-id: $deploy_id
    includeSelectors: false
    includeTemplates: false
patches:
  - target: {kind: Job, name: migrate}
    patch: '[{"op":"replace","path":"/metadata/name","value":"migrate-$deploy_id"}]'
    options: {allowNameChange: true}
  - target: {kind: Job, name: topic-init}
    patch: '[{"op":"replace","path":"/metadata/name","value":"topic-init-$deploy_id"}]'
    options: {allowNameChange: true}
EOF
kubectl kustomize --load-restrictor=LoadRestrictionsNone "$gen" > "$gen/rendered.yaml"
log "deploy id $deploy_id (overlay $(basename "$odir"))"
apply_stage() { kubectl --context "$ctx" apply -l "statloom.io/stage=$1" -f "$gen/rendered.yaml" >/dev/null; }

# --- 1 config ----------------------------------------------------------------------------------------------------------
apply_stage config
if ! k get secret statloom-secrets >/dev/null 2>&1; then
  pw="$(openssl rand -hex 16)"                                    # hex: nothing to escape in the URL
  key="$(openssl rand -base64 32 | tr '+/' '-_')"                 # 32 random bytes, url-safe base64: a Fernet key
  k create secret generic statloom-secrets \
    --from-env-file=<(printf 'POSTGRES_PASSWORD=%s\nDATABASE_URL=postgresql+psycopg://statloom:%s@postgres.statloom.svc.cluster.local:5432/statloom\nSTATLOOM_SECRET_KEY=%s\n' "$pw" "$pw" "$key") >/dev/null
  unset pw key
  log "created Secret statloom-secrets from generated values"
else
  log "Secret statloom-secrets exists; left unchanged"
fi

# --- 2 backing ---------------------------------------------------------------------------------------------------------
apply_stage backing
log "waiting for Postgres and Kafka"
k rollout status statefulset/postgres --timeout="${T}s" >/dev/null
k rollout status statefulset/kafka --timeout="${T}s" >/dev/null

# --- 3 setup -----------------------------------------------------------------------------------------------------------
apply_stage setup
wait_job() {  # name -> 0 Complete, 1 Failed or timed out (prints the Job's logs)
  local j="$1" end=$((SECONDS + T)) conds
  while [ $SECONDS -lt $end ]; do
    conds="$(k get job "$j" -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}' 2>/dev/null || true)"
    case " $conds " in
      *" Complete "*) log "job $j complete"; return 0 ;;
      *" Failed "*)   log "job $j FAILED"; k logs "job/$j" --all-containers --tail=50 2>&1 | sed 's/^/    /' || true; return 1 ;;
    esac
    sleep 2
  done
  log "job $j did not finish within ${T}s"; k logs "job/$j" --all-containers --tail=50 2>&1 | sed 's/^/    /' || true
  return 1
}
ok=1
wait_job "migrate-$deploy_id" || ok=0
wait_job "topic-init-$deploy_id" || ok=0
if [ "$ok" != 1 ]; then
  log "setup failed: the API and worker were NOT changed (they keep running their previous version, if any)"
  exit 1
fi

# --- 4 app -------------------------------------------------------------------------------------------------------------
apply_stage app
log "waiting for the API and worker rollouts"
k rollout status deployment/api --timeout="${T}s" >/dev/null
k rollout status deployment/worker --timeout="${T}s" >/dev/null

# --- prune -------------------------------------------------------------------------------------------------------------
for j in $(k get jobs -l 'app.kubernetes.io/component in (migrate,topic-init)' -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
  case "$j" in *"-$deploy_id") ;; *) k delete job "$j" --ignore-not-found >/dev/null ;; esac
done
used="$(k get replicasets,jobs,pods -o jsonpath='{range .items[*]}{.spec.template.spec.containers[*].envFrom[*].configMapRef.name}{" "}{.spec.containers[*].envFrom[*].configMapRef.name}{"\n"}{end}' | tr ' ' '\n' | sort -u)"
for cm in $(k get configmaps -o name | sed -n 's|^configmap/\(statloom-config-.*\)$|\1|p'); do
  echo "$used" | grep -qx "$cm" || k delete configmap "$cm" >/dev/null
done
log "done: api $api_tag, worker $wrk_tag (deploy $deploy_id)"
