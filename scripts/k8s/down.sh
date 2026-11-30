#!/usr/bin/env bash
# Delete the local kind cluster (Component 7 Phase B): its node container, the images loaded into it, every PVC and
# all development data go with it. With --images, also remove this project's locally built statloom-{api,worker}:dev-*
# images from the host. STATLOOM_KIND_CLUSTER selects the cluster (default statloom).
set -euo pipefail
name="${STATLOOM_KIND_CLUSTER:-statloom}"
if kind get clusters 2>/dev/null | grep -qx "$name"; then
  kind delete cluster --name "$name"
else
  echo "no kind cluster named $name"
fi
if [ "${1:-}" = "--images" ]; then
  imgs="$(docker image ls --format '{{.Repository}}:{{.Tag}}' | grep -E '^statloom-(api|worker):dev-' || true)"
  [ -n "$imgs" ] && echo "$imgs" | xargs docker image rm >/dev/null && echo "removed: $(echo "$imgs" | tr '\n' ' ')"
fi
exit 0
