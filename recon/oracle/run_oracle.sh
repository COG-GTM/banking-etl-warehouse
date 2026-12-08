#!/usr/bin/env bash
# Kestrel Bank T-SQL oracle: SQL Server 2022 in Docker, sample.bak restored, Talend jobs replayed in T-SQL,
# procedures executed, outputs exported to recon/oracle/output/*.json (and sources to data_sources/extracted/).
# Usage: recon/oracle/run_oracle.sh [extract|replay|all]   (default: all)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
COMMAND="${1:-all}"
IMAGE="${ORACLE_IMAGE:-mcr.microsoft.com/mssql/server:2022-latest}"
export ORACLE_CONTAINER="${ORACLE_CONTAINER:-kestrel_oracle_mssql}"
export ORACLE_PORT="${ORACLE_PORT:-14333}"
# Throwaway local container password; generated per run, never stored, passed to docker/sqlcmd by
# environment name only (never on a command line).
export ORACLE_SA_PASSWORD="${ORACLE_SA_PASSWORD:-Kx$(openssl rand -hex 12)!a}"

mkdir -p "$HERE/output"
# extract-only runs keep their own record so they never replace the replay record/log
RUN_NAME=oracle_run; [ "$COMMAND" = extract ] && RUN_NAME=oracle_extract_run
rm -f "$HERE/output/$RUN_NAME.json"  # a run that dies before oracle.py writes its record must not leave the old one
exec > >(tee "$HERE/output/$RUN_NAME.log") 2>&1
echo "Kestrel Bank T-SQL oracle run: command=$COMMAND image=$IMAGE started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"

VENV="${ORACLE_VENV:-$HERE/.venv}"
if [ ! -x "$VENV/bin/python" ]; then
  python3 -m venv "$VENV"
  "$VENV/bin/pip" install -q pymssql==2.3.* openpyxl==3.1.* || { rm -rf "$VENV"; exit 1; }
fi

docker rm -f "$ORACLE_CONTAINER" >/dev/null 2>&1 || true
MSSQL_SA_PASSWORD="$ORACLE_SA_PASSWORD" docker run -d --name "$ORACLE_CONTAINER" \
  -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD \
  -p "127.0.0.1:${ORACLE_PORT}:1433" -v "$REPO:/repo:ro" "$IMAGE"
trap '[ "${KEEP_ORACLE:-0}" = 1 ] || docker rm -f "$ORACLE_CONTAINER" >/dev/null 2>&1' EXIT

echo "container $ORACLE_CONTAINER started from $IMAGE"
"$VENV/bin/python" -u "$HERE/oracle.py" "$COMMAND"
echo "finished=$(date -u +%Y-%m-%dT%H:%M:%SZ) record=recon/oracle/output/$RUN_NAME.json"
