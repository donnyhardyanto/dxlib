#!/usr/bin/env bash
# Runs the models integration tests (go test -tags integration: encryption,
# re-encryption and views), the SQL Server decrypt expressions of
# databases and databases/db and the limit of the encrypted select of
# databases, the Oracle tests of databases and tables, and the PostgreSQL and
# MariaDB tests of tables
# against PostgreSQL, MariaDB, SQL Server and Oracle, each in a container
# pinned by digest. Containers run through `agentq podman` on macOS and the
# host's own podman on Linux, where podman needs no VM (set PODMAN_CMD to
# override); they are removed on exit.
#
# ENGINES names the engines to start (default: postgres mariadb sqlserver
# oracle); the tests of an engine not started are skipped. SQL Server
# publishes amd64 images only, and under emulation on an arm64 Mac it exits
# with a segmentation fault, so run it on an amd64 host.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../../.." && pwd)

POSTGRES_IMAGE="docker.io/library/postgres:17.12@sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9"
MARIADB_IMAGE="docker.io/library/mariadb:11.4.13@sha256:a8992b5e5404d11e03c54a31d0c1bdea3fd116d283aa6d1a627551f29045309b"
SQLSERVER_IMAGE="mcr.microsoft.com/mssql/server:2022-CU27-GDR2-ubuntu-22.04@sha256:11927f5edc5122658e90b3a80ee36e8aef779310bf771415c1d89271859c73fd"
ORACLE_IMAGE="docker.io/gvenzl/oracle-free:23.26.4-slim-faststart@sha256:cebd977833411a42170777d8e9ccf616a028a2bb137ae96498354ab6c7510268"

read -r -a engines <<<"${ENGINES:-postgres mariadb sqlserver oracle}"
for e in "${engines[@]}"; do
  case "$e" in
  postgres | mariadb | sqlserver | oracle) ;;
  *)
    echo "run.sh: unknown engine '$e' in ENGINES; known: postgres mariadb sqlserver oracle" >&2
    exit 2
    ;;
  esac
done
wanted() {
  local engine=$1
  [[ " ${engines[*]} " == *" $engine "* ]]
}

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
oracle_password="${password//-/}" # letters and digits only: no quoting needed in Oracle
name="dxlib-models-it-$$"

cleanup() {
  for e in "${engines[@]}"; do
    pm rm -f "${name}-${e}" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

host_port() {
  local container=$1 container_port=$2
  pm port "$container" "$container_port" | head -n1 | sed 's/.*://'
}

dsn_env=()
if wanted postgres; then
  pm run -d --name "${name}-postgres" -p 127.0.0.1::5432 \
    -e POSTGRES_PASSWORD="$password" -e POSTGRES_DB=dxlibit "$POSTGRES_IMAGE" >/dev/null
  dsn_env+=("DXLIB_MODELS_IT_POSTGRES_DSN=postgres://postgres:${password}@127.0.0.1:$(host_port "${name}-postgres" 5432)/dxlibit?sslmode=disable")
fi
if wanted mariadb; then
  pm run -d --name "${name}-mariadb" -p 127.0.0.1::3306 \
    -e MARIADB_ROOT_PASSWORD="$password" -e MARIADB_DATABASE=dxlibit "$MARIADB_IMAGE" >/dev/null
  dsn_env+=("DXLIB_MODELS_IT_MARIADB_DSN=root:${password}@tcp(127.0.0.1:$(host_port "${name}-mariadb" 3306))/dxlibit")
fi
if wanted sqlserver; then
  pm run -d --name "${name}-sqlserver" --platform linux/amd64 -p 127.0.0.1::1433 \
    -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD="$password" -e MSSQL_PID=Developer "$SQLSERVER_IMAGE" >/dev/null
  dsn_env+=("DXLIB_MODELS_IT_SQLSERVER_DSN=sqlserver://sa:${password}@127.0.0.1:$(host_port "${name}-sqlserver" 1433)?database=master&encrypt=disable")
fi
if wanted oracle; then
  pm run -d --name "${name}-oracle" -p 127.0.0.1::1521 \
    -e ORACLE_PASSWORD="$oracle_password" "$ORACLE_IMAGE" >/dev/null
  oracle_addr="127.0.0.1:$(host_port "${name}-oracle" 1521)"
  dsn_env+=("DXLIB_MODELS_IT_ORACLE_DSN=oracle://system:${oracle_password}@${oracle_addr}/FREEPDB1")
  dsn_env+=("DXLIB_MODELS_IT_ORACLE_OWNER_DSN=oracle://dxcrypt:${oracle_password}@${oracle_addr}/FREEPDB1")
  dsn_env+=("DXLIB_MODELS_IT_ORACLE_APP_DSN=oracle://dxapp:${oracle_password}@${oracle_addr}/FREEPDB1")
  # DBMS_CRYPTO can be granted only by SYS: wait up to five minutes for the
  # database to open, then, in the pluggable database the tests use, make the
  # users with the grants the README names: dxcrypt owns the package
  # DXLIB_CRYPTO (the tests install it), dxapp is the application user (the
  # model's salted hash calls DBMS_CRYPTO itself), sales owns the tables and
  # views; SYSTEM runs the setup and the BUG-133 rehash test.
  ready=0
  for ((i = 0; i < 150; i++)); do
    if pm exec "${name}-oracle" healthcheck.sh >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 2
  done
  if [[ $ready -ne 1 ]]; then
    echo "run.sh: Oracle (${name}-oracle) did not open within five minutes; its log:" >&2
    pm logs --tail 30 "${name}-oracle" >&2 || true
    exit 1
  fi
  pm exec -i "${name}-oracle" sqlplus -s -L / as sysdba <<SQL
WHENEVER SQLERROR EXIT FAILURE
ALTER SESSION SET CONTAINER = FREEPDB1;
GRANT EXECUTE ON SYS.DBMS_CRYPTO TO SYSTEM;
CREATE USER dxcrypt IDENTIFIED BY "${oracle_password}";
GRANT CREATE SESSION, CREATE PROCEDURE, CREATE ANY CONTEXT TO dxcrypt;
GRANT EXECUTE ON SYS.DBMS_CRYPTO TO dxcrypt;
CREATE USER dxapp IDENTIFIED BY "${oracle_password}";
GRANT CREATE SESSION TO dxapp;
GRANT EXECUTE ON SYS.DBMS_CRYPTO TO dxapp;
CREATE USER sales NO AUTHENTICATION QUOTA UNLIMITED ON USERS;
EXIT
SQL
fi

# The test waits up to five minutes for each engine to accept a connection.
# -p 1: the packages' tests share the containers, and on Oracle each
# re-creates the package DXLIB_CRYPTO, so they run one package at a time.
status=0
(cd "$root" &&
  env "${dsn_env[@]}" \
    go test -tags integration -race -count=1 -p 1 -v -run 'TestModelEncryption|TestModelReencrypt|TestModelViews|TestSQLServerDecryptExpressions|TestSQLServerEncryptedSelect|TestDatabasesOracle|TestTablesOracle|TestTablesLive' ./databases/models ./databases ./tables) || status=$?

if [[ $status -ne 0 ]]; then
  for e in "${engines[@]}"; do
    echo "== last lines of ${e}'s log" >&2
    pm logs --tail 20 "${name}-${e}" >&2 || true
  done
fi
exit "$status"
