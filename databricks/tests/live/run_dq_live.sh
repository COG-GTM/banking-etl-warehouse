#!/usr/bin/env bash
# MBA-4031 live check: upload the package + seed CSVs and submit ONE serverless run with 4 sequential tasks:
# seed clean scratch -> DQ (task fails on FAIL) -> inject defects -> DQ (task fails unless FAIL). Prints the run id.
# Requires DATABRICKS_HOST + DATABRICKS_AUTH_TYPE=oauth-m2m credentials. Usage: run_dq_live.sh <seed_csv_dir>
set -euo pipefail
SEED=${1:?seed csv dir}; HERE=$(cd "$(dirname "$0")/../.." && pwd)
PREFIX=${KESTREL_SCHEMA_PREFIX:-kestrel_fs_1796750899_}
# Upload under the caller's own home (for a service principal: its application id), not a shared folder.
ME=$(databricks current-user me --output json | python3 -c 'import json, sys; print(json.load(sys.stdin)["userName"])')
ROOT=/Workspace/Users/${ME}/${PREFIX}/mba-4031
SCRATCH=migration_demo.${PREFIX}scr_mba_4031
databricks workspace mkdirs "$ROOT/databricks"
databricks workspace import-dir --overwrite "$HERE/src" "$ROOT/databricks/src"
databricks workspace import-dir --overwrite "$HERE/entrypoints" "$ROOT/databricks/entrypoints"
databricks workspace import-dir --overwrite "$HERE/tests/live" "$ROOT/databricks/tests/live"
databricks workspace import-dir --overwrite "$SEED" "$ROOT/seed_data"
OV="\"--schema=bronze=$SCRATCH\", \"--schema=gold=$SCRATCH\", \"--schema=recon=$SCRATCH\""
task() { # key, depends_on, file, params
  local dep=""; [ -n "$2" ] && dep="\"depends_on\": [{\"task_key\": \"$2\"}],"
  echo "{\"task_key\": \"$1\", $dep \"environment_key\": \"default\", \"spark_python_task\": {\"python_file\": \"$ROOT/databricks/$3\", \"parameters\": [$4]}}"
}
JOB=$(mktemp); trap 'rm -f "$JOB"' EXIT
cat > "$JOB" <<JSON
{"run_name": "kestrel-mba-4031-dq-live",
 "environments": [{"environment_key": "default", "spec": {"client": "2"}}],
 "tasks": [
  $(task seed_clean "" tests/live/dq_seed_scratch.py "\"--scratch\", \"$SCRATCH\", \"--bronze-schema\", \"migration_demo.${PREFIX}bronze\", \"--source-dir\", \"$ROOT/seed_data\""),
  $(task dq_clean seed_clean entrypoints/dq.py "$OV, \"--fail-on-fail\""),
  $(task seed_corrupt dq_clean tests/live/dq_seed_scratch.py "\"--scratch\", \"$SCRATCH\", \"--mode\", \"corrupt\""),
  $(task dq_corrupt seed_corrupt entrypoints/dq.py "$OV, \"--expect-fail\"")
 ]}
JSON
databricks jobs submit --no-wait --json "@$JOB"
