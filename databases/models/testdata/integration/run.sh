#!/usr/bin/env bash
# Runs the models encryption integration tests (go test -tags integration)
# against PostgreSQL, MariaDB and SQL Server, each in a container pinned by
# digest. Containers run through `agentq podman` on macOS and the host's own
# podman on Linux, where podman needs no VM (set PODMAN_CMD to override); they
# are removed on exit. SQL Server publishes amd64 images only.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../../.." && pwd)

POSTGRES_IMAGE="docker.io/library/postgres:17.12@sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9"
MARIADB_IMAGE="docker.io/library/mariadb:11.4.13@sha256:a8992b5e5404d11e03c54a31d0c1bdea3fd116d283aa6d1a627551f29045309b"
SQLSERVER_IMAGE="mcr.microsoft.com/mssql/server:2022-CU28-ubuntu-22.04@sha256:4525e3efac9f3e241cb003bb2ff2a82818b502f37e12049d788b1a9fa7e13b7f"

if [[ -z "${PODMAN_CMD:-}" ]]; then
  if [[ "$(uname -s)" == Linux ]]; then
    PODMAN_CMD=podman
  else
    PODMAN_CMD="agentq podman"
  fi
fi
read -r -a podman_cmd <<<"$PODMAN_CMD"
pm() { "${podman_cmd[@]}" "$@"; }

password="Dx1-$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')"
name="dxlib-models-it-$$"

cleanup() {
  pm rm -f "${name}-postgres" "${name}-mariadb" "${name}-sqlserver" >/dev/null 2>&1 || true
}
trap cleanup EXIT

host_port() { # container, container port
  pm port "$1" "$2" | head -n1 | sed 's/.*://'
}

pm run -d --name "${name}-postgres" -p 127.0.0.1::5432 \
  -e POSTGRES_PASSWORD="$password" -e POSTGRES_DB=dxlibit "$POSTGRES_IMAGE" >/dev/null
pm run -d --name "${name}-mariadb" -p 127.0.0.1::3306 \
  -e MARIADB_ROOT_PASSWORD="$password" -e MARIADB_DATABASE=dxlibit "$MARIADB_IMAGE" >/dev/null
pm run -d --name "${name}-sqlserver" --platform linux/amd64 -p 127.0.0.1::1433 \
  -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD="$password" -e MSSQL_PID=Developer "$SQLSERVER_IMAGE" >/dev/null

pg_port=$(host_port "${name}-postgres" 5432)
maria_port=$(host_port "${name}-mariadb" 3306)
mssql_port=$(host_port "${name}-sqlserver" 1433)

# The test waits up to two minutes for each engine to accept a connection.
status=0
(cd "$root" &&
  DXLIB_MODELS_IT_POSTGRES_DSN="postgres://postgres:${password}@127.0.0.1:${pg_port}/dxlibit?sslmode=disable" \
  DXLIB_MODELS_IT_MARIADB_DSN="root:${password}@tcp(127.0.0.1:${maria_port})/dxlibit" \
  DXLIB_MODELS_IT_SQLSERVER_DSN="sqlserver://sa:${password}@127.0.0.1:${mssql_port}?database=master&encrypt=disable" \
  go test -tags integration -race -count=1 -v -run 'TestModelEncryption|TestModelReencrypt' ./databases/models) || status=$?

if [[ $status -ne 0 ]]; then
  for c in postgres mariadb sqlserver; do
    echo "== last lines of ${c}'s log" >&2
    pm logs --tail 20 "${name}-${c}" >&2 || true
  done
fi
exit "$status"
