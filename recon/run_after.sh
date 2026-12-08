#!/usr/bin/env bash
# AFTER system for the FS Demo 6 reconciliation: run the Kestrel pipeline (bronze -> 4 loaders -> 2 procs -> dq -> recon),
# save its summary to recon/sample/after_run_summary.json and render recon/sample/{fsdemo6-reconciliation-report.html,
# reconciliation.json} (also copied to dashboard/reconciliation.json for the dashboard).
#   recon/run_after.sh local       OSS Spark 4.0.1 + Delta 4.0.0 in a fresh temp warehouse (deleted afterwards)
#   recon/run_after.sh databricks  one serverless spark_python_task (service-principal OAuth; no bundle deploy)
set -euo pipefail
MODE=${1:-local}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
PY=${PYTHON:-python}
PREFIX=${KESTREL_PREFIX:-kestrel_fs_1796750899_}
SAMPLE=$ROOT/recon/sample
SUMMARY=$SAMPLE/after_run_summary.json
WORK=$(mktemp -d -t kestrel-after-XXXXXX)
trap 'rm -rf "$WORK"' EXIT
summary_from() {  # stdout / get-run-output JSON -> run_pipeline summary JSON
    "$PY" -c 'import json, sys; sys.path.insert(0, sys.argv[2]); import compare
print(json.dumps(compare.pipeline_summary(open(sys.argv[1], encoding="utf-8").read()), indent=1))' "$1" "$ROOT/recon"
}
REPORT_ARGS=()

case "$MODE" in
local)
    # cwd = temp dir: the default spark-warehouse/ and metastore_db/ land there and are removed by the trap
    (cd "$WORK" && KESTREL_SPARK_MODE=local "$PY" "$ROOT/databricks/entrypoints/run_pipeline.py" \
        --prefix "$PREFIX" --strict) > "$WORK/stdout.log"
    summary_from "$WORK/stdout.log" > "$SUMMARY"
    ;;
databricks)
    unset DATABRICKS_TOKEN
    export DATABRICKS_AUTH_TYPE=oauth-m2m
    : "${DATABRICKS_HOST:?}" "${DATABRICKS_CLIENT_ID:?}"
    [ -n "${DATABRICKS_CLIENT_SECRET:+set}" ] || { echo "DATABRICKS_CLIENT_SECRET is not set" >&2; exit 2; }  # never expand it
    SP=$(databricks current-user me -o json | "$PY" -c 'import json, sys; print(json.load(sys.stdin)["userName"])')
    DEST="/Workspace/Users/$SP/$PREFIX/$(date +%s)"
    # repo layout kept (bronze reads <repo root>/data_sources); only the code and sources are uploaded
    mkdir -p "$WORK/upload/databricks"
    cp -r "$ROOT/databricks/src" "$ROOT/databricks/entrypoints" "$WORK/upload/databricks/"
    cp -r "$ROOT/data_sources" "$WORK/upload/"
    rm -f "$WORK/upload/data_sources/"*.bak  # bronze reads extracted/ + the CSV/Excel feeds, never the backup
    find "$WORK/upload" -name __pycache__ -prune -exec rm -rf {} +
    databricks workspace mkdirs "$DEST"
    databricks workspace import-dir --overwrite "$WORK/upload" "$DEST"
    cat > "$WORK/submit.json" <<JSON
{"run_name": "kestrel-after-run-pipeline",
 "tasks": [{"task_key": "run_pipeline", "environment_key": "default",
            "spark_python_task": {"python_file": "$DEST/databricks/entrypoints/run_pipeline.py",
                                  "parameters": ["--prefix", "$PREFIX", "--strict", "--run-id", "{{job.run_id}}",
                                                 "--task-run-id", "{{task.run_id}}", "--task-key", "run_pipeline"]}}],
 "environments": [{"environment_key": "default", "spec": {"client": "2", "dependencies": ["openpyxl"]}}]}
JSON
    # one submit, never re-submitted on failure (serverless already retries once); the run id is printed before waiting
    databricks jobs submit --no-wait --json @"$WORK/submit.json" -o json > "$WORK/submitted.json"
    RUN_ID=$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["run_id"])' "$WORK/submitted.json")
    echo "Databricks run $RUN_ID submitted: $DATABRICKS_HOST/jobs/runs/$RUN_ID"
    for _ in $(seq 360); do  # up to 60 min
        databricks jobs get-run "$RUN_ID" -o json > "$WORK/run.json"
        "$PY" -c 'import json, sys; s = json.load(open(sys.argv[1]))["state"]["life_cycle_state"]
sys.exit(0 if s in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR") else 1)' "$WORK/run.json" && break
        sleep 10
    done
    "$PY" -c 'import json, sys; sys.exit(json.load(open(sys.argv[1]))["state"]["life_cycle_state"] not in
    ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"))' "$WORK/run.json" || { echo "run $RUN_ID still running after 60 min" >&2; exit 1; }
    TASK_RUN_ID=$("$PY" -c 'import json, sys; print(json.load(open(sys.argv[1]))["tasks"][-1]["run_id"])' "$WORK/run.json")
    echo "Databricks run $RUN_ID (task run $TASK_RUN_ID)"
    databricks jobs get-run-output "$TASK_RUN_ID" -o json > "$WORK/output.json"
    summary_from "$WORK/output.json" > "$SUMMARY"
    REPORT_ARGS=(--fetch-run "$RUN_ID" --host "$DATABRICKS_HOST")
    ;;
*)
    echo "usage: $0 [local|databricks]" >&2
    exit 2
    ;;
esac

# render into the temp dir and publish only what this run produced (a report error leaves the old samples untouched)
rc=0
"$PY" "$ROOT/recon/report.py" --databricks-json "$SUMMARY" --out-dir "$WORK/out" "${REPORT_ARGS[@]}" || rc=$?
[ -f "$WORK/out/reconciliation.json" ] || { echo "report.py produced no reconciliation.json" >&2; exit "$((rc ? rc : 1))"; }
cp "$WORK/out/fsdemo6-reconciliation-report.html" "$WORK/out/reconciliation.json" "$SAMPLE/"
cp "$WORK/out/reconciliation.json" "$ROOT/dashboard/reconciliation.json"
exit "$rc"
