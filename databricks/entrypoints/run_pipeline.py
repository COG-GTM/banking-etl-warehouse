"""spark_python_task running the Kestrel Bank pipeline stages in order (or a subset via --stages).

Every stage after bronze is imported lazily: a stage whose module is not on the branch yet is reported as
"missing" (overall status "incomplete") instead of failing, so the pipeline runs while the other workers'
modules land; --strict (used by databricks.yml) turns a missing stage into a failure. Prints one JSON summary
(stage results, row counts per table, Databricks run context) to stdout; exits non-zero on failure.
"""
import argparse
import datetime as dt
import importlib
import inspect
import json
import os
import sys
import time
import traceback
from pathlib import Path

_HERE = Path(inspect.currentframe().f_code.co_filename).resolve().parent
sys.path.insert(0, str(_HERE.parent / "src"))

from kestrel_etl import config, utils  # noqa: E402

# stage name -> candidate modules (first one that imports and exposes run(spark, prefix) is used)
ALLOWED_PREFIX = "kestrel_fs_"

STAGES = {
    "bronze": ("kestrel_etl.bronze",),
    "load_dim_branch": ("kestrel_etl.jobs.load_dim_branch",),
    "load_dim_account": ("kestrel_etl.jobs.load_dim_account",),
    "load_dim_customer": ("kestrel_etl.jobs.load_dim_customer",),
    "load_fact_transaction": ("kestrel_etl.jobs.load_fact_transaction",),
    "daily_transaction": ("kestrel_etl.procs.daily_transaction",),
    "balance_per_customer": ("kestrel_etl.procs.balance_per_customer",),
    "dq": ("kestrel_etl.dq.checks", "kestrel_etl.dq"),
    "recon": ("kestrel_etl.recon.reconcile", "kestrel_etl.recon"),
}


def load_stage(candidates):
    """Return (module, None) for the first candidate exposing run(), else (None, reason)."""
    reasons = []
    for name in candidates:
        try:
            module = importlib.import_module(name)
        except ModuleNotFoundError as exc:
            if exc.name and (name == exc.name or name.startswith(exc.name + ".")):
                reasons.append(f"{name}: not present")
                continue
            raise
        if callable(getattr(module, "run", None)):
            return module, None
        reasons.append(f"{name}: no run()")
    return None, "; ".join(reasons)


def describe_result(result):
    if isinstance(result, dict):
        return result
    if hasattr(result, "count") and hasattr(result, "schema"):
        return {"rows_returned": result.count()}
    return None if result is None else str(result)


def run_context(spark, args):
    """Databricks job/run ids (task parameters first, then the notebook context) and the run page URL."""
    ctx = {k: v for k, v in {"job_id": args.job_id, "run_id": args.run_id, "task_run_id": args.task_run_id,
                             "task_key": args.task_key}.items() if v and not v.startswith("{{")}
    ctx["on_databricks"] = utils.on_databricks()
    if ctx["on_databricks"]:
        ctx["runtime_version"] = os.environ.get("DATABRICKS_RUNTIME_VERSION")
        try:
            from databricks.sdk.runtime import dbutils

            tags = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()).get("tags", {})
            for key, tag in (("job_id", "jobId"), ("run_id", "multitaskParentRunId"), ("task_run_id", "runId")):
                if tag in tags and key not in ctx:
                    ctx[key] = str(tags[tag])
        except Exception as exc:  # serverless may not expose the notebook context; parameters still work
            ctx["context_note"] = f"notebook context unavailable: {type(exc).__name__}"
        host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
        if not host:
            try:
                host = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
            except Exception:
                host = ""
        if host and ctx.get("run_id"):
            job = ctx.get("job_id")
            ctx["run_page_url"] = f"{host}/jobs/{job}/runs/{ctx['run_id']}" if job else f"{host}/jobs/runs/{ctx['run_id']}"
    return ctx


def parse_args(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--prefix", default=None)
    p.add_argument("--catalog", default=None)
    p.add_argument("--stages", default=",".join(STAGES), help="comma-separated subset, run in pipeline order")
    p.add_argument("--job-id", default=None)
    p.add_argument("--run-id", default=None)
    p.add_argument("--task-run-id", default=None)
    p.add_argument("--task-key", default=None)
    p.add_argument("--strict", action="store_true", help="fail when a selected stage's module is missing")
    args, _ = p.parse_known_args(argv)
    return args


def main(argv=None, spark=None):
    args = parse_args(argv)
    saved_env = {k: os.environ.get(k) for k in ("KESTREL_CATALOG", "KESTREL_SCHEMA_PREFIX")}
    try:
        return _run(args, spark)
    finally:
        for key, value in saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _run(args, spark):
    # stage modules receive the prefix as an argument and the catalog via KESTREL_CATALOG
    if args.catalog:
        os.environ["KESTREL_CATALOG"] = config.resolve_catalog(args.catalog)
    prefix = config.resolve_prefix(args.prefix)
    if utils.on_databricks() and not (prefix.startswith(ALLOWED_PREFIX) and config.resolve_catalog() == config.DEFAULT_CATALOG):
        # run-as identity writes wherever prefix/catalog point; CAN_MANAGE_RUN users can override job parameters
        raise SystemExit(f"refusing to write outside {config.DEFAULT_CATALOG}.{ALLOWED_PREFIX}*: "
                         f"{config.resolve_catalog()}.{prefix}*")
    os.environ["KESTREL_SCHEMA_PREFIX"] = prefix
    wanted = {s.strip() for s in args.stages.split(",") if s.strip()}
    unknown = wanted - set(STAGES)
    if unknown:
        raise SystemExit(f"unknown stages: {sorted(unknown)}")

    spark = spark or utils.get_spark()
    summary = {"pipeline": "kestrel_etl", "prefix": prefix, "catalog": config.resolve_catalog(),
               "started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               "run_context": run_context(spark, args), "stages": []}
    utils.create_schemas(spark, prefix)
    failed = missing = False
    for stage, candidates in STAGES.items():
        if stage not in wanted:
            continue
        if failed:  # like the DAG: never run a stage on top of a failed upstream stage
            summary["stages"].append({"stage": stage, "status": "skipped", "detail": "an earlier stage failed"})
            continue
        entry = {"stage": stage, "started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
        t0 = time.perf_counter()
        try:
            module, reason = load_stage(candidates)
            if module is None:
                missing = True
                failed = failed or args.strict
                entry.update(status="failed" if args.strict else "missing", detail=reason)
            else:
                entry["module"] = module.__name__
                run_id = summary["run_context"].get("run_id")  # recon_results rows carry the job run id
                result = (module.run(spark, prefix, databricks_run_id=run_id) if stage == "recon" and run_id
                          else module.run(spark, prefix))
                entry["result"] = describe_result(result)
                entry["status"] = "ok"
        except Exception as exc:
            failed = True
            entry.update(status="failed", error=f"{type(exc).__name__}: {exc}", traceback=traceback.format_exc(limit=5))
        entry["duration_s"] = round(time.perf_counter() - t0, 2)
        summary["stages"].append(entry)

    try:
        summary["row_counts"] = utils.row_counts(spark, prefix)
    except Exception as exc:  # never lose the stage summary because a count failed
        summary["row_counts"] = {"error": f"{type(exc).__name__}: {exc}"}
    summary["ended_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    summary["status"] = "failed" if failed else "incomplete" if missing else "succeeded"
    print(json.dumps(summary, indent=2, default=str))
    if failed:
        raise SystemExit(1)
    return summary


if __name__ == "__main__":
    main(sys.argv[1:])
