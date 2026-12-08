"""Compare the SQL Server oracle (BEFORE) with the Databricks gold layer (AFTER) using the CONTRACT.md canonical hash.

Source side: the foundation's T-SQL oracle export recon/oracle/output/<DimBranch|...|sp_DailyTransaction>.json
(recon/oracle/README.md) is re-hashed in Python and asserted equal to the checksums it carries, including the one
SQL Server computed itself with HASHBYTES('SHA2_256') (`tsql_hashbytes`).
Target side: the JSON printed by databricks/entrypoints/recon.py (or `kestrel_etl.recon.run`).

    python recon/compare.py --databricks-json recon/sample/databricks_recon.json
"""
import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timezone
from urllib.parse import urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "databricks", "src"))

from kestrel_etl.recon.canonical import sha256_hex, table_metrics  # noqa: E402
from kestrel_etl.recon.spec import DATE, DECIMAL, INT, SPECS, SPECS_BY_NAME, STRING, TIMESTAMP, norm  # noqa: E402

ORACLE_DIR = os.path.join(HERE, "oracle", "output")
BEGIN, END = "KESTREL_RECON_JSON_BEGIN", "KESTREL_RECON_JSON_END"
LEGACY_ENGINE = "SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)"
MAX_DIFF_KEYS = 25
DATABRICKS_DOMAINS = (".cloud.databricks.com", ".azuredatabricks.net", ".gcp.databricks.com")
LOCAL_EXECUTION = {"mode": "local-oss-spark", "label": "Databricks runtime pending credential; executed on open-source "
                                                        "Spark/Delta (the Databricks runtime engine)"}
# gold column type families per contract type: the canonical text alone can't tell 3 from '3'
SPARK_TYPES = {INT: ("tinyint", "smallint", "int", "bigint"), DECIMAL: ("decimal",), DATE: ("date",),
               TIMESTAMP: ("timestamp", "timestamp_ntz"), STRING: ("string", "varchar", "char")}


class SourceEnginesDisagree(AssertionError):
    """Python re-hash of the oracle export != SQL Server HASHBYTES: the oracle itself is not trustworthy."""


def _load_json(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def param_rows(export, spec):
    """Rows of a per-parameter proc export, each with the parameter of its call in column ``spec.param[0]``."""
    col, name, _ = spec.param
    return [dict(r, **{col: call["parameters"][name]}) for call in export["calls"] for r in call["rows"]]


def load_source(oracle_dir=ORACLE_DIR):
    """{name: metrics} for every reconciled object, Python-hashed and checked against the oracle's T-SQL hashes."""
    run_path = os.path.join(oracle_dir, "oracle_run.json")
    replay_status = _load_json(run_path).get("status") if os.path.exists(run_path) else None
    if replay_status != "succeeded":  # run_oracle.sh clears only the run record: exports may be from an earlier run
        raise SourceEnginesDisagree(f"oracle replay status {replay_status!r} in {run_path}: exports may be stale")
    out = {}
    for spec in SPECS:
        path = os.path.join(oracle_dir, spec.source.split()[0].split(".")[-1] + ".json")
        if not os.path.exists(path):
            continue
        export = _load_json(path)
        by_norm = {norm(c["name"]): c["name"] for c in export["columns"]}
        param_col = spec.param[0] if spec.param else None
        # Per-parameter procs: the oracle's T-SQL hashes cover the proc columns of the rows in `calls`.
        checked = replace(spec, columns=tuple(c for c in spec.columns if c[0] != param_col)) if param_col else spec
        rows = param_rows(export, spec) if param_col else export["rows"]
        cols = [by_norm.get(norm(c), c) for c in checked.column_names]
        metrics = table_metrics([[r.get(c) for c in cols] for r in rows], checked)
        metrics["source_object"] = export.get("source") or spec.source
        tsql = export.get("tsql_hashbytes") or {}
        expected = {"row_count": export.get("row_count"), "checksum": export.get("table_checksum"),
                    "tsql_hashbytes": tsql.get("table_checksum"),
                    "columns": {c: export.get("column_checksums", {}).get(oc) for c, oc in zip(checked.column_names, cols)}}
        got = {"row_count": metrics["row_count"], "checksum": metrics["checksum"],
               "tsql_hashbytes": metrics["checksum"], "columns": metrics["columns"]}
        for field in expected:
            if expected[field] != got[field]:
                raise SourceEnginesDisagree(f"{spec.name}.{field}: python={got[field]!r} oracle={expected[field]!r}")
        if param_col:  # compare each row with the parameter of the oracle call that returned it
            metrics = dict(table_metrics([[r.get(by_norm.get(norm(c), c)) for c in spec.column_names] for r in rows],
                                         spec), source_object=metrics["source_object"])
        metrics["tsql_verified"] = True
        out[spec.name] = metrics
    return out


def load_target(path_or_text):
    """Databricks recon JSON from a file, raw JSON text, job stdout with the BEGIN/END markers, or get-run-output JSON."""
    text = path_or_text
    if os.path.exists(path_or_text):
        with open(path_or_text, encoding="utf-8") as fh:
            text = fh.read()
    return parse_target(text)


def last_json(text):
    """The whole text as JSON, else the last top-level JSON document in it (run_pipeline prints its summary last)."""
    try:
        return json.loads(text)
    except ValueError:
        for start in reversed([m.start() for m in re.finditer(r"^\{", text, flags=re.M)]):
            try:
                return json.JSONDecoder().raw_decode(text[start:])[0]
            except ValueError:
                continue
    raise ValueError("no JSON document found in the task output")


def pipeline_summary(text):
    """run_pipeline.py summary from its stdout or a `databricks jobs get-run-output` response."""
    doc = last_json(text)
    doc = last_json(doc["logs"]) if "stages" not in doc and doc.get("logs") else doc
    if "stages" not in doc:
        raise ValueError("no run_pipeline summary (with stages[]) found")
    return doc


def parse_target(text):
    m = re.search(re.escape(BEGIN) + r"\s*(.*?)\s*^" + re.escape(END) + r"\s*$", text, flags=re.S | re.M)
    if m:
        return json.loads(m.group(1))
    doc = last_json(text)
    if "tables" in doc:
        return doc
    if "stages" in doc:  # run_pipeline.py summary: the recon payload is stages[stage=recon].result
        rec = next((s["result"] for s in doc["stages"] if s.get("stage") == "recon"
                    and isinstance(s.get("result"), dict) and "tables" in s["result"]), None)
        if rec is None:
            raise ValueError("run_pipeline output has no successful recon stage: "
                             + json.dumps([(s.get("stage"), s.get("status")) for s in doc["stages"]]))
        ctx = doc.get("run_context") or {}
        pipeline = {k: doc.get(k) for k in ("status", "started_at", "ended_at", "row_counts")}
        pipeline["stages"] = [{k: v for k, v in s.items() if k in ("stage", "status", "started_at", "duration_s")}
                              for s in doc["stages"]]
        return {**rec, "databricks_run_id": rec.get("databricks_run_id") or ctx.get("run_id"), "run_context": ctx,
                "pipeline": pipeline}
    if doc.get("logs"):  # raw `databricks jobs get-run-output` response
        return parse_target(doc["logs"])
    raise ValueError("no recon JSON found: expected the recon document, entrypoint stdout, or get-run-output with logs "
                     "(otherwise read <prefix>recon.recon_results)")


def row_diffs(spec, src_rows, tgt_hashes, limit=MAX_DIFF_KEYS):
    """Business keys missing on either side or whose row hash differs (Databricks only ships per-key row hashes)."""
    if src_rows is None or tgt_hashes is None:
        return {"available": False, "reason": "row-level hashes not captured (table above row_limit or JSON cap)"}
    if not spec.key:  # keyless object: keyed by the row string, which Databricks hashes (hashing.table_metrics)
        src_rows = {sha256_hex(k): v for k, v in src_rows.items()}
    src_hashes = {k: sha256_hex(v) for k, v in src_rows.items()}
    only_src = sorted(set(src_hashes) - set(tgt_hashes))
    only_tgt = sorted(set(tgt_hashes) - set(src_hashes))
    changed = sorted(k for k in set(src_hashes) & set(tgt_hashes) if src_hashes[k] != tgt_hashes[k])
    return {
        "available": True,
        "missing_in_target": only_src[:limit],
        "extra_in_target": only_tgt[:limit],
        "changed": [{"key": k, "source": src_rows[k], "source_hash": src_hashes[k], "target_hash": tgt_hashes[k]}
                    for k in changed[:limit]],
        "counts": {"missing_in_target": len(only_src), "extra_in_target": len(only_tgt), "changed": len(changed)},
    }


def compare_table(spec, src, tgt):
    """One reconciliation.json `tables[]` entry."""
    src = src or {}
    tgt_ok = bool(tgt) and tgt.get("status", "ok") == "ok"
    tgt_error = None if tgt_ok else (tgt or {}).get("error") or "object absent from the Databricks recon JSON"
    tgt = tgt if tgt_ok else {}
    columns = []
    type_mismatches = []
    tgt_hashes = tgt.get("row_hashes")
    if tgt_hashes is None and tgt.get("rows") is not None:  # recon JSON saved before row_hashes replaced rows
        tgt_hashes = {(k if spec.key else sha256_hex(k)): sha256_hex(v) for k, v in tgt["rows"].items()}
    for name, ctype in spec.columns:
        s, t = src.get("columns", {}).get(name), tgt.get("columns", {}).get(name)
        target_type = ((tgt.get("target_columns") or {}).get(name) or {}).get("type")
        exact = "decimal(19,4)" if ctype == DECIMAL else None  # CONTRACT.md: MONEY -> DECIMAL(19,4)
        type_ok = target_type is None or (target_type.replace(" ", "") == exact if exact
                                          else target_type.split("(")[0] in SPARK_TYPES[ctype])
        if not type_ok:
            type_mismatches.append({"name": name, "expected": exact.upper() if exact else ctype,
                                    "target_type": target_type})
        columns.append({"name": name, "source_hash": s, "target_hash": t,
                        "status": "missing" if not s or not t else "mismatch" if s != t
                        else "match" if type_ok else "type_mismatch"})
    if not src or not tgt_ok:
        status = "missing"
    elif (src["row_count"] == tgt["row_count"] and src["checksum"] == tgt["checksum"]
          and all(c["status"] == "match" for c in columns)):
        status = "match"
    else:
        status = "mismatch"
    entry = {
        "name": spec.name,
        "kind": spec.kind,
        "source_object": src.get("source_object", spec.source),
        "target_object": tgt.get("fqn") or tgt.get("target_object"),
        "source_rows": src.get("row_count"),
        "target_rows": tgt.get("row_count"),
        "source_checksum": src.get("checksum"),
        "target_checksum": tgt.get("checksum"),
        "row_count_match": bool(src) and tgt_ok and src["row_count"] == tgt["row_count"],
        "checksum_match": bool(src) and tgt_ok and src["checksum"] == tgt["checksum"],
        "tsql_verified": src.get("tsql_verified", False),
        "status": status,
        "columns": columns,
        "type_mismatches": type_mismatches,
        "diffs": row_diffs(spec, src.get("rows"), tgt_hashes) if status == "mismatch" else {},
    }
    if type_mismatches and status == "mismatch":  # values may hash equal while the gold column type drifted
        entry["diffs"]["type_mismatches"] = type_mismatches
    if status == "missing":
        entry["diffs"] = {"available": False, "reason": "not found on " + ("source" if not src else f"target ({tgt_error})")}
    return entry


def legacy_block(oracle_dir=ORACLE_DIR):
    """BEFORE panel: the foundation's SQL Server container run record (recon/oracle/output/oracle_run.json)."""
    path = os.path.join(oracle_dir, "oracle_run.json")
    run = _load_json(path) if os.path.exists(path) else {}
    container = run.get("container") or {}
    steps = []
    for st in run.get("steps", []):
        step = {"name": st.get("name"), "kind": st.get("kind"), "status": st.get("status"),
                "started_at": st.get("started_at"), "finished_at": st.get("ended_at"),
                "duration_s": st.get("duration_s"), "rows": st.get("rows")}
        # one step per parameterised call (e.g. a customer name per sp_BalancePerCustomer EXEC): report the group only
        m = re.fullmatch(r"(EXEC \S+) '.*'", step["name"] or "", flags=re.S) if step["kind"] == "proc_exec" else None
        if m and steps and steps[-1].get("calls") and steps[-1]["name"].startswith(m.group(1) + " "):
            prev = steps[-1]
            prev["calls"] += 1
            prev["rows"] = (prev["rows"] or 0) + (step["rows"] or 0)
            prev["duration_s"] = round((prev["duration_s"] or 0) + (step["duration_s"] or 0), 3)
            prev["finished_at"] = step["finished_at"]
            prev["status"] = prev["status"] if step["status"] == "ok" else step["status"]
        else:
            steps.append(step | ({"name": f"{m.group(1)} (one call per parameter value)", "calls": 1} if m else {}))
    return {
        "engine": LEGACY_ENGINE,
        "version": run.get("engine"),
        "container_id": (container.get("id") or "")[:12] or None,
        "container_name": container.get("name"),
        "status": run.get("status"),
        "started_at": run.get("started_at"),
        "finished_at": run.get("ended_at"),
        "steps": steps,
    }


def fetch_run(run_id):
    """Run metadata from `databricks jobs get-run` (needs CLI auth); one entry per task."""
    out = subprocess.run(["databricks", "jobs", "get-run", str(run_id), "-o", "json"],
                         capture_output=True, text=True, check=True)
    run = json.loads(out.stdout)
    state = run.get("state", {})
    tasks = run.get("tasks") or [{"task_key": run.get("run_name"), **run}]
    return [{
        "run_id": str(run["run_id"]),
        "task_run_id": str(t.get("run_id", run["run_id"])),
        "run_url": run.get("run_page_url"),
        "task": t.get("task_key") or run.get("run_name"),
        "status": t.get("state", state).get("result_state") or t.get("state", state).get("life_cycle_state"),
        "started_at": datetime.fromtimestamp(t["start_time"] / 1000, timezone.utc).isoformat(timespec="seconds")
        if t.get("start_time") else None,
        "duration_s": round((t.get("execution_duration") or t.get("run_duration") or 0) / 1000, 1) or None,
    } for t in tasks]


def databricks_block(host, runs):
    """AFTER panel: Databricks workspace + pipeline runs; run_url must be on the workspace host, else derived."""
    base = host.rstrip("/") if host else None
    norm_runs = []
    for r in runs:
        r = dict(r)
        r["run_id"] = str(r["run_id"])
        url = str(r.get("run_url") or "")
        if base and not url.startswith(base + "/"):
            r["run_url"] = f"{base}/jobs/runs/{r['run_id']}" if r["run_id"].isdigit() else None
        elif not base:  # no host to check against: keep only plain https links on a Databricks domain, rebuilt
            try:
                p = urlparse(url)
                p.hostname  # noqa: B018 - raises on malformed hosts such as "https://[x/"
            except ValueError:
                p = urlparse("")
            plain = (p.scheme == "https" and "\\" not in url and "@" not in p.netloc and p.netloc == p.hostname
                     and (p.hostname or "").endswith(DATABRICKS_DOMAINS))
            r["run_url"] = p._replace(netloc=p.hostname).geturl() if plain else None
        norm_runs.append({k: r.get(k) for k in ("run_id", "run_url", "task", "status", "started_at", "duration_s")}
                         | {k: v for k, v in r.items() if k in ("task_run_id", "note")})
    return {"workspace_host": host, "runs": norm_runs}


def git_sha():
    out = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True)
    return out.stdout.strip() or None


def reconcile(target, source=None, oracle_dir=ORACLE_DIR, host=None, runs=(), commit_sha=None):
    """Full reconciliation.json document (schema: recon/README.md)."""
    source = load_source(oracle_dir) if source is None else source
    by_name = {}
    for t in target.get("tables", []):
        spec = SPECS_BY_NAME.get(t["name"]) or next((s for s in SPECS if norm(s.name) == norm(t["name"])), None)
        if spec:
            by_name[spec.name] = t
    tables = [compare_table(spec, source.get(spec.name), by_name.get(spec.name)) for spec in SPECS]
    statuses = {t["status"] for t in tables}
    ctx, pipeline = target.get("run_context") or {}, target.get("pipeline")
    # run_pipeline summary: one AFTER run entry per stage, under the job run id (or local-<started_at> off Databricks)
    runs = [{"run_id": ctx.get("run_id") or f"local-{pipeline.get('started_at')}", "run_url": ctx.get("run_page_url"),
             "task": s.get("stage"), "status": s.get("status"), "started_at": s.get("started_at"),
             "duration_s": s.get("duration_s")} for s in (pipeline or {}).get("stages", [])] + list(runs)
    if target.get("databricks_run_id") and not any(str(r["run_id"]) == str(target["databricks_run_id"]) for r in runs):
        runs.append({"run_id": target["databricks_run_id"], "run_url": ctx.get("run_page_url"),
                     "task": ctx.get("task_key") or "recon", "status": "SUCCESS"})
    if target.get("local_run") and not runs:
        runs.append({"run_id": "local", "task": "recon (local PySpark stand-in, not a Databricks run)", "status": "LOCAL"})
    dbx = databricks_block(host if host is not None else os.environ.get("DATABRICKS_HOST"), runs)
    local = bool(target.get("local_run")) or (pipeline is not None and not ctx.get("on_databricks"))
    dbx["execution"] = LOCAL_EXECUTION if local else {
        "mode": "databricks-serverless", "label": f"Databricks serverless (workspace {dbx['workspace_host'] or '—'})"}
    if pipeline:
        dbx["row_counts"] = pipeline.get("row_counts")
    sha_source = "argument" if commit_sha else "databricks_output" if target.get("commit_sha") else "report_checkout"
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "commit_sha": commit_sha or target.get("commit_sha") or git_sha(),
        "commit_sha_source": sha_source,
        "databricks_run_ids": list(dict.fromkeys(r["run_id"] for r in dbx["runs"] if r["run_id"].isdigit())),
        "overall_status": "pass" if statuses == {"match"} else ("fail" if "mismatch" in statuses else "incomplete"),
        "summary": {s: sum(t["status"] == s for t in tables) for s in ("match", "mismatch", "missing")},
        "target_engine": {k: target.get(k) for k in ("engine", "spark_version", "catalog", "gold_schema", "generated_at", "local_run")},
        "legacy": legacy_block(oracle_dir),
        "databricks": dbx,
        "tables": tables,
    }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--databricks-json", required=True, help="recon JSON file or job stdout with the JSON markers")
    p.add_argument("--oracle-dir", default=ORACLE_DIR)
    p.add_argument("--runs", default=None, help="JSON file: list of {run_id, task, status, started_at, duration_s}")
    p.add_argument("--fetch-run", action="append", default=[], help="Databricks run id to describe via the CLI")
    p.add_argument("--host", default=None, help="workspace host (default $DATABRICKS_HOST)")
    p.add_argument("--out", default=None, help="write reconciliation.json here")
    p.add_argument("--commit-sha", default=None, help="SHA of the code that produced the Databricks run")
    args = p.parse_args(argv)
    runs = _load_json(args.runs) if args.runs else []
    for rid in args.fetch_run:
        runs.extend(fetch_run(rid))
    doc = reconcile(load_target(args.databricks_json), oracle_dir=args.oracle_dir, host=args.host, runs=runs,
                    commit_sha=args.commit_sha)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, indent=1)
    for t in doc["tables"]:
        print(f"{t['status']:9} {t['name']:26} rows {t['source_rows']} -> {t['target_rows']}")
    print("overall:", doc["overall_status"])
    return 0 if doc["overall_status"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
