#!/usr/bin/env bash
# Runs the object_storage integration tests (go test -tags integration)
# against SeaweedFS's S3 gateway, signed access only, in a container pinned
# by digest. (MinIO CE publishes no image any more and is not tested here.)
# Containers run through `agentq podman` on macOS and the host's own podman
# on Linux, where podman needs no VM (set PODMAN_CMD to override); they are
# removed on exit.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)

SEAWEEDFS_IMAGE="docker.io/chrislusf/seaweedfs:4.56@sha256:01e431db4f26c46be5c9a038e52931e7a067066b4d1fa3cbf08f720481f8466d"

if [[ -z "${PODMAN_CMD:-}" ]]; then
  if [[ "$(uname -s)" == Linux ]]; then
    PODMAN_CMD=podman
  else
    PODMAN_CMD="agentq podman"
  fi
fi
read -r -a podman_cmd <<<"$PODMAN_CMD"
pm() { "${podman_cmd[@]}" "$@"; }

access_key="dxlibtest"
secret_key="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
name="dxlib-s3-it-$$"

cleanup() {
  pm rm -f "${name}-seaweedfs" >/dev/null 2>&1 || true
}
trap cleanup EXIT

host_port() {
  local container=$1 container_port=$2
  pm port "$container" "$container_port" | head -n1 | sed 's/.*://'
}

wait_ready() {
  local label=$1 port=$2 i
  for i in $(seq 1 90); do
    if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then
      return 0
    fi
    sleep 1
  done
  echo "run.sh: $label did not answer on 127.0.0.1:$port within 90 s; its log:" >&2
  pm logs --tail 40 "${name}-$label" >&2 || true
  return 1
}

run_tests() {
  local label=$1 port=$2
  echo "== object_storage integration tests against $label (127.0.0.1:$port)"
  (cd "$root" && DXLIB_S3_NAME="$label" DXLIB_S3_ENDPOINT="127.0.0.1:$port" \
    DXLIB_S3_ACCESS_KEY="$access_key" DXLIB_S3_SECRET_KEY="$secret_key" \
    go test -tags integration -race -count=1 -v -run 'TestS3Integration' ./object_storage)
}

# SeaweedFS: an identity file turns on signature checks; without one its S3
# gateway accepts anonymous requests and a signing fault would go unseen.
seaweed_config="{\"identities\":[{\"name\":\"${access_key}\",\"credentials\":[{\"accessKey\":\"${access_key}\",\"secretKey\":\"${secret_key}\"}],\"actions\":[\"Admin\",\"Read\",\"Write\",\"List\",\"Tagging\"]}]}"
pm run -d --name "${name}-seaweedfs" -p 127.0.0.1::8333 -e "S3_CONFIG=${seaweed_config}" \
  --entrypoint sh "$SEAWEEDFS_IMAGE" -c \
  'printf "%s" "$S3_CONFIG" > /etc/s3.json && exec weed server -dir=/data -s3 -s3.port=8333 -s3.config=/etc/s3.json -master.volumeSizeLimitMB=64' >/dev/null

seaweed_port=$(host_port "${name}-seaweedfs" 8333)
wait_ready seaweedfs "$seaweed_port"

run_tests seaweedfs "$seaweed_port"
echo "== seaweedfs passed"
