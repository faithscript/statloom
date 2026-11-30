#!/usr/bin/env bash
# Create the local kind cluster from k8s/kind/cluster.yaml (Component 7 Phase B). Development and testing only.
#   STATLOOM_KIND_CLUSTER   cluster name (default statloom; kubectl context kind-<name>)
#   STATLOOM_API_HOST_PORT  host port for the API, bound to 127.0.0.1 (default 18080)
# Refuses to run unless kind is exactly the pinned version, and if the cluster or the port already exists/is taken.
set -euo pipefail
cd "$(dirname "$0")/../.."
KIND_VERSION_PINNED="v0.33.0"
export STATLOOM_KIND_CLUSTER="${STATLOOM_KIND_CLUSTER:-statloom}"
export STATLOOM_API_HOST_PORT="${STATLOOM_API_HOST_PORT:-18080}"

command -v kind >/dev/null || { echo "kind is not installed (pinned: $KIND_VERSION_PINNED)" >&2; exit 2; }
command -v kubectl >/dev/null || { echo "kubectl is not installed" >&2; exit 2; }
docker info >/dev/null 2>&1 || { echo "the Docker daemon is not running" >&2; exit 2; }
have="$(kind version | awk '{print $2}')"
[ "$have" = "$KIND_VERSION_PINNED" ] || { echo "kind $have found; this cluster definition is pinned to $KIND_VERSION_PINNED" >&2; exit 2; }
if kind get clusters 2>/dev/null | grep -qx "$STATLOOM_KIND_CLUSTER"; then
  echo "a kind cluster named $STATLOOM_KIND_CLUSTER already exists (scripts/k8s/down.sh removes it)" >&2; exit 2
fi
if (echo > "/dev/tcp/127.0.0.1/$STATLOOM_API_HOST_PORT") 2>/dev/null; then
  echo "port $STATLOOM_API_HOST_PORT on 127.0.0.1 is already in use" >&2; exit 2
fi
cfg="$(mktemp)"; trap 'rm -f "$cfg"' EXIT
# Render the two variables (and nothing else) into a temporary copy of the cluster definition.
sed -e "s/\${STATLOOM_KIND_CLUSTER}/$STATLOOM_KIND_CLUSTER/" -e "s/\${STATLOOM_API_HOST_PORT}/$STATLOOM_API_HOST_PORT/" \
  k8s/kind/cluster.yaml > "$cfg"
kind create cluster --config "$cfg" --wait 180s
kubectl --context "kind-$STATLOOM_KIND_CLUSTER" wait --for=condition=Ready node --all --timeout=180s >/dev/null
echo "cluster $STATLOOM_KIND_CLUSTER is up (context kind-$STATLOOM_KIND_CLUSTER; API will be on 127.0.0.1:$STATLOOM_API_HOST_PORT)"
