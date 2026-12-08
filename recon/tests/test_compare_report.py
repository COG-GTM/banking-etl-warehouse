"""compare.py / report.py against the committed SQL Server oracle export."""
import copy
import json

import pytest

import compare
import report
from kestrel_etl.recon.canonical import sha256_hex
from kestrel_etl.recon.spec import SPECS_BY_NAME


@pytest.fixture(scope="module")
def source():
    return compare.load_source()


def _target(source):
    """What the Spark side ships: metrics + per-key row hashes (keyless objects get hashed keys), no row text."""
    tables = []
    for n, m in source.items():
        m = copy.deepcopy(m)
        rows = m.pop("rows")
        m["row_hashes"] = {(k if SPECS_BY_NAME[n].key else sha256_hex(k)): sha256_hex(v) for k, v in rows.items()}
        tables.append({"name": n, "kind": "table", "status": "ok", "fqn": f"migration_demo.p_gold.{n}", **m})
    return {"engine": "databricks", "databricks_run_id": "987654321", "tables": tables}


def test_source_python_equals_tsql(source):
    assert len(source) == 6 and all(m["tsql_verified"] for m in source.values())


def test_source_rejects_tsql_disagreement(tmp_path):
    for f in compare.os.listdir(compare.ORACLE_DIR):
        (tmp_path / f).write_bytes(open(compare.os.path.join(compare.ORACLE_DIR, f), "rb").read())
    m = json.loads((tmp_path / "DimBranch.json").read_text())
    m["tsql_hashbytes"]["table_checksum"] = "0" * 64
    (tmp_path / "DimBranch.json").write_text(json.dumps(m))
    with pytest.raises(compare.SourceEnginesDisagree):
        compare.load_source(str(tmp_path))


def test_reconcile_pass(source):
    doc = compare.reconcile(_target(source), source=source, host="https://dbc-x.cloud.databricks.com",
                            runs=[{"run_id": 111, "task": "load_fact_transaction", "status": "SUCCESS"}])
    assert doc["overall_status"] == "pass"
    assert set(doc) >= {"generated_at", "commit_sha", "databricks_run_ids", "overall_status", "tables", "legacy",
                        "databricks"}
    assert doc["databricks_run_ids"] == ["111", "987654321"]
    assert doc["databricks"]["runs"][0]["run_url"] == "https://dbc-x.cloud.databricks.com/jobs/runs/111"
    assert doc["legacy"]["engine"].startswith("SQL Server 2022") and doc["legacy"]["steps"]
    assert doc["legacy"]["container_id"] and doc["legacy"]["finished_at"]
    t = doc["tables"][0]
    assert set(t) >= {"name", "kind", "source_rows", "target_rows", "source_checksum", "target_checksum", "status",
                      "columns", "diffs"}
    assert set(t["columns"][0]) == {"name", "source_hash", "target_hash", "status"}


def test_reconcile_reports_differing_keys(source):
    target = _target(source)
    fact = next(t for t in target["tables"] if t["name"] == "fact_transaction")
    key = sorted(fact["row_hashes"])[2]
    fact["row_hashes"][key] = "0" * 64
    fact["row_hashes"].pop(sorted(fact["row_hashes"])[0])
    fact["checksum"], fact["row_count"] = "f" * 64, fact["row_count"] - 1
    fact["columns"]["TransactionType"] = "e" * 64
    doc = compare.reconcile(target, source=source, host=None)
    t = next(t for t in doc["tables"] if t["name"] == "fact_transaction")
    assert doc["overall_status"] == "fail" and t["status"] == "mismatch" and not t["row_count_match"]
    assert [c["status"] for c in t["columns"] if c["name"] == "TransactionType"] == ["mismatch"]
    assert t["diffs"]["missing_in_target"] == [sorted(source["fact_transaction"]["rows"])[0]]
    assert [c["key"] for c in t["diffs"]["changed"]] == [key]
    assert t["diffs"]["changed"][0]["target_hash"] == "0" * 64 and t["diffs"]["changed"][0]["source"]


def test_keyless_balance_diff_uses_hashed_keys(source):
    target = _target(source)
    bal = next(t for t in target["tables"] if t["name"] == "rpt_balance_per_customer")
    gone = sorted(bal["row_hashes"])[0]
    bal["row_hashes"].pop(gone)
    bal["checksum"] = "f" * 64
    t = next(t for t in compare.reconcile(target, source=source)["tables"] if t["name"] == "rpt_balance_per_customer")
    assert t["diffs"]["missing_in_target"] == [gone] and t["diffs"]["counts"]["changed"] == 0


def _pipeline_summary(target, recon_status="ok"):
    stage = {"stage": "recon", "status": recon_status, "module": "kestrel_etl.recon"}
    if recon_status == "ok":
        stage["result"] = target
    return {"stages": [{"stage": "bronze", "status": "ok", "result": {"customer": 20}}, stage],
            "row_counts": {"gold.dim_branch": 5}, "status": "succeeded",
            "run_context": {"job_id": "7", "run_id": "555", "task_key": "recon",
                            "run_page_url": "https://dbc-x.cloud.databricks.com/jobs/7/runs/555"}}


def test_load_target_from_run_pipeline_output(source):
    target = _target(source)
    target["databricks_run_id"] = None
    summary = _pipeline_summary(target)
    logs = "WARN SparkSession: something {not json}\n" + json.dumps(summary, indent=2) + "\n"
    for text in (json.dumps(summary), logs, json.dumps({"logs": logs, "metadata": {}})):
        got = compare.load_target(text)
        assert got["tables"] == target["tables"] and got["databricks_run_id"] == "555"
    doc = compare.reconcile(compare.load_target(logs), source=source, host="https://dbc-x.cloud.databricks.com")
    assert doc["overall_status"] == "pass" and doc["databricks_run_ids"] == ["555"]
    assert doc["databricks"]["runs"][0]["run_url"] == "https://dbc-x.cloud.databricks.com/jobs/7/runs/555"


def test_run_pipeline_output_without_recon_stage_is_rejected(source):
    with pytest.raises(ValueError, match="no successful recon stage"):
        compare.load_target(json.dumps(_pipeline_summary(_target(source), recon_status="failed")))


def test_target_column_type_change_fails_table(source):
    target = _target(source)
    fact = next(t for t in target["tables"] if t["name"] == "fact_transaction")
    fact["target_columns"] = {"TransactionID": {"name": "transaction_id", "type": "string"},
                              "Amount": {"name": "amount", "type": "decimal(19,4)"}}
    t = next(t for t in compare.reconcile(target, source=source)["tables"] if t["name"] == "fact_transaction")
    assert t["checksum_match"] and t["status"] == "mismatch"
    assert t["type_mismatches"] == [{"name": "TransactionID", "expected": "INT", "target_type": "string"}]
    assert [c["status"] for c in t["columns"] if c["name"] == "TransactionID"] == ["type_mismatch"]
    assert t["diffs"]["type_mismatches"] == t["type_mismatches"] and t["diffs"]["counts"]["changed"] == 0
    assert "Databricks type string, contract type INT" in report.render_html(compare.reconcile(target, source=source))


def test_decimal_scale_change_fails_table(source):
    target = _target(source)
    fact = next(t for t in target["tables"] if t["name"] == "fact_transaction")
    fact["target_columns"] = {"Amount": {"name": "amount", "type": "decimal(19,0)"}}
    t = next(t for t in compare.reconcile(target, source=source)["tables"] if t["name"] == "fact_transaction")
    assert t["checksum_match"] and t["status"] == "mismatch"
    assert t["type_mismatches"] == [{"name": "Amount", "expected": "DECIMAL(19,4)", "target_type": "decimal(19,0)"}]
    assert "contract type DECIMAL(19,4)" in report.render_html(compare.reconcile(target, source=source))
    status = {}
    for typ in ("decimal(29,4)", "decimal(19,4)"):
        fact["target_columns"] = {"Amount": {"name": "amount", "type": typ}}
        status[typ] = next(t for t in compare.reconcile(target, source=source)["tables"]
                           if t["name"] == "fact_transaction")["status"]
    assert status == {"decimal(29,4)": "mismatch", "decimal(19,4)": "match"}


def test_source_rejects_stale_exports_after_failed_replay(tmp_path):
    for f in compare.os.listdir(compare.ORACLE_DIR):
        (tmp_path / f).write_bytes(open(compare.os.path.join(compare.ORACLE_DIR, f), "rb").read())
    run = json.loads((tmp_path / "oracle_run.json").read_text())
    run["status"] = "failed"
    (tmp_path / "oracle_run.json").write_text(json.dumps(run))
    with pytest.raises(compare.SourceEnginesDisagree, match="stale"):
        compare.load_source(str(tmp_path))
    (tmp_path / "oracle_run.json").unlink()
    with pytest.raises(compare.SourceEnginesDisagree, match="stale"):
        compare.load_source(str(tmp_path))


def test_legacy_steps_group_parameterised_calls():
    steps = compare.legacy_block()["steps"]
    bal = [s for s in steps if s["name"].startswith("EXEC sp_BalancePerCustomer")]
    assert len(bal) == 1 and bal[0]["calls"] == 20 and bal[0]["rows"] == 18
    assert not any(s["kind"] == "proc_exec" and "'" in s["name"] for s in steps)


def test_commit_sha_source_is_recorded(source):
    assert compare.reconcile(_target(source), source=source, commit_sha="abc")["commit_sha_source"] == "argument"
    target = _target(source)
    target["commit_sha"] = "def"
    assert compare.reconcile(target, source=source)["commit_sha_source"] == "databricks_output"
    assert compare.reconcile(_target(source), source=source)["commit_sha_source"] == "report_checkout"


def test_reconcile_missing_table_is_incomplete(source):
    target = _target(source)
    target["tables"] = [t for t in target["tables"] if t["name"] != "rpt_daily_transaction"]
    doc = compare.reconcile(target, source=source)
    assert doc["overall_status"] == "incomplete"


def test_load_target_from_job_stdout(source):
    stdout = "noise\n" + compare.BEGIN + "\n" + json.dumps(_target(source)) + "\n" + compare.END + "\nrecon summary"
    assert compare.load_target(stdout)["databricks_run_id"] == "987654321"


def test_report_html_self_contained_and_branded(source, tmp_path):
    doc = compare.reconcile(_target(source), source=source, host="https://dbc-x.cloud.databricks.com")
    html_path, json_path = report.write(doc, str(tmp_path))
    html = open(html_path, encoding="utf-8").read()
    for needle in ("#1B5E50", "#123F36", '<div class="mark">K</div>', "Kestrel Bank", "BEFORE", "AFTER",
                   "https://dbc-x.cloud.databricks.com/jobs/runs/987654321", "Column-hash matrix", doc["commit_sha"] or ""):
        assert needle in html
    assert "<script src" not in html and "<link" not in html and "http://" not in html
    assert json.load(open(json_path))["overall_status"] == "pass"


def test_column_hash_mismatch_fails_table(source):
    tgt = _target(source)
    tgt["tables"][0]["columns"][next(iter(tgt["tables"][0]["columns"]))] = "f" * 64
    t = compare.reconcile(tgt, source=source)["tables"][0]
    assert t["checksum_match"] and t["status"] == "mismatch"


def test_missing_target_column_is_not_a_match(source):
    tgt = _target(source)
    tgt["tables"][1]["columns"][next(iter(tgt["tables"][1]["columns"]))] = None
    doc = compare.reconcile(tgt, source=source)
    assert doc["tables"][1]["status"] == "mismatch" and doc["overall_status"] == "fail"


def test_missing_target_keeps_spark_error(source):
    tgt = _target(source)
    tgt["tables"][2] = {"name": tgt["tables"][2]["name"], "status": "missing", "error": "TABLE_OR_VIEW_NOT_FOUND x"}
    assert "TABLE_OR_VIEW_NOT_FOUND x" in compare.reconcile(tgt, source=source)["tables"][2]["diffs"]["reason"]


def test_load_target_robust_markers_and_run_output(source):
    tgt = _target(source)
    tgt["tables"][0]["row_hashes"] = {"1": "x KESTREL_RECON_JSON_END y"}
    stdout = f"noise\n{compare.BEGIN}\n{json.dumps(tgt)}\n{compare.END}\nrecon summary: {{}}\n"
    assert compare.load_target(stdout) == tgt
    assert compare.load_target(json.dumps({"logs": stdout, "metadata": {}})) == tgt


def test_report_escapes_untrusted_values(source):
    tgt = _target(source)
    tgt["tables"][0]["row_count"] = "<script>alert(1)</script>"
    doc = compare.reconcile(tgt, source=source, runs=[
        {"run_id": "<img src=x>", "run_url": "javascript:alert(1)", "duration_s": "<b>", "status": "SUCCESS"}])
    html = report.render_html(doc)
    assert "<script>alert" not in html and "<img src=x>" not in html and "javascript:" not in html and "<b><" not in html


def test_load_target_rejects_envelope_without_output(source, tmp_path):
    local = tmp_path / "other.json"
    local.write_text(json.dumps(_target(source)))
    with pytest.raises(ValueError):
        compare.load_target(json.dumps({"metadata": {"run_id": 1}}))
    with pytest.raises(Exception):
        compare.load_target(json.dumps({"logs": str(local)}))


def test_checksum_row_badge_tracks_checksum(source):
    tgt = _target(source)
    tgt["tables"][0]["columns"][next(iter(tgt["tables"][0]["columns"]))] = "f" * 64
    html = report.render_html(compare.reconcile(tgt, source=source))
    row = html.split("<b>table checksum</b>")[1].split("</tr>")[0]
    assert "MATCH" in row.upper() and "DIFF" not in row.upper()


def test_run_ids_deduplicated_and_missing_source_checksum(source):
    src = dict(source)
    src.pop("dim_branch")
    doc = compare.reconcile(_target(source), source=src, runs=[
        {"run_id": 42, "task": "a", "status": "SUCCESS"}, {"run_id": 42, "task": "b", "status": "SUCCESS"}])
    assert doc["databricks_run_ids"].count("42") == 1
    row = report.render_html(doc).split("<b>table checksum</b>")[1].split("</tr>")[0]
    assert "MISSING" in row and "DIFF" not in row


def test_untrusted_run_url_replaced_and_local_run_labelled(source):
    host = "https://dbc-x.cloud.databricks.com"
    doc = compare.reconcile(_target(source), source=source, host=host, runs=[
        {"run_id": 7, "run_url": "https://evil.example/login", "status": "SUCCESS"},
        {"run_id": 8, "run_url": host + "/?o=1#job/2/run/8", "status": "SUCCESS"}])
    assert [r["run_url"] for r in doc["databricks"]["runs"]][:2] == [host + "/jobs/runs/7", host + "/?o=1#job/2/run/8"]
    local = dict(_target(source), local_run={"warehouse": "local Delta (tmp)"}, databricks_run_id=None)
    doc = compare.reconcile(local, source=source)
    assert "stand-in" in report.render_html(doc) and doc["target_engine"]["local_run"]
    assert doc["databricks"]["execution"] == compare.LOCAL_EXECUTION


def test_databricks_block_keeps_fetched_run_url_without_host():
    runs = [{"run_id": "1", "run_url": "https://dbc-x.cloud.databricks.com/?o=1#job/7/run/1", "task": "recon"},
            {"run_id": "2", "run_url": "javascript:alert(1)", "task": "recon"},
            {"run_id": "3", "run_url": "https://evil.example.com/x.cloud.databricks.com", "task": "recon"},
            {"run_id": "4", "run_url": "https://evil.example.com\\@dbc-x.cloud.databricks.com/", "task": "recon"},
            {"run_id": "5", "run_url": "https://u:p@dbc-x.cloud.databricks.com/jobs/runs/5", "task": "recon"},
            {"run_id": "6", "run_url": "https://dbc-x.cloud.databricks.com:8443/jobs/runs/6", "task": "recon"},
            {"run_id": "7", "run_url": "https://DBC-X.cloud.databricks.com/jobs/runs/7", "task": "recon"},
            {"run_id": "8", "run_url": "http://[dbc-x.cloud.databricks.com/jobs/runs/8", "task": "recon"}]
    got = compare.databricks_block(None, runs)["runs"]
    assert [r["run_url"] for r in got] == ["https://dbc-x.cloud.databricks.com/?o=1#job/7/run/1", None, None,
                                           None, None, None, None, None]
    hosted = compare.databricks_block("https://dbc-y.cloud.databricks.com", runs)["runs"]
    assert hosted[0]["run_url"] == "https://dbc-y.cloud.databricks.com/jobs/runs/1"


def _get_run_output(target, on_databricks):
    target = {**target, "databricks_run_id": None}  # run_pipeline's recon stage only knows run_context.run_id
    ctx = {"on_databricks": on_databricks}
    if on_databricks:
        ctx.update(job_id="7", run_id="555", task_key="run_pipeline",
                   run_page_url="https://dbc-x.cloud.databricks.com/jobs/7/runs/555")
    stages = [{"stage": "bronze", "status": "ok", "started_at": "2026-12-08T19:00:00+00:00", "duration_s": 40.1,
               "result": {"customer": 20}},
              {"stage": "recon", "status": "ok", "started_at": "2026-12-08T19:02:00+00:00", "duration_s": 9.5,
               "result": target}]
    summary = {"pipeline": "kestrel_etl", "status": "succeeded", "started_at": "2026-12-08T19:00:00+00:00",
               "run_context": ctx, "stages": stages, "row_counts": {"gold.dim_branch": 5, "gold.fact_transaction": 22}}
    logs = "Using existing session\n" + json.dumps(summary, indent=2, default=str) + "\n"
    return json.dumps({"logs": logs, "logs_truncated": False, "metadata": {"run_id": 556, "job_id": 7}})


def test_after_from_fake_get_run_output_on_databricks(source):
    text = _get_run_output(_target(source), on_databricks=True)
    assert compare.pipeline_summary(text)["run_context"]["run_id"] == "555"
    doc = compare.reconcile(compare.load_target(text), source=source, host="https://dbc-x.cloud.databricks.com")
    dbx = doc["databricks"]
    assert doc["overall_status"] == "pass" and doc["databricks_run_ids"] == ["555"]
    assert dbx["execution"] == {"mode": "databricks-serverless",
                                "label": "Databricks serverless (workspace https://dbc-x.cloud.databricks.com)"}
    assert [(r["run_id"], r["task"], r["status"], r["duration_s"]) for r in dbx["runs"]] == [
        ("555", "bronze", "ok", 40.1), ("555", "recon", "ok", 9.5)]
    assert {r["run_url"] for r in dbx["runs"]} == {"https://dbc-x.cloud.databricks.com/jobs/7/runs/555"}
    assert dbx["row_counts"] == {"gold.dim_branch": 5, "gold.fact_transaction": 22}


def test_after_from_local_pipeline_summary(source, tmp_path):
    summary = compare.pipeline_summary(_get_run_output(_target(source), on_databricks=False))
    doc = compare.reconcile(compare.load_target(json.dumps(summary)), source=source, host="")
    dbx = doc["databricks"]
    assert dbx["execution"] == compare.LOCAL_EXECUTION and doc["databricks_run_ids"] == []
    assert {r["run_id"] for r in dbx["runs"]} == {"local-2026-12-08T19:00:00+00:00"}
    html, _ = report.write(doc, str(tmp_path))
    page = open(html, encoding="utf-8").read()
    assert ("Databricks runtime pending credential; executed on open-source Spark/Delta (the Databricks runtime "
            "engine)") in page and "gold.fact_transaction" in page


def test_run_after_script_is_valid_bash():
    import subprocess
    script = compare.os.path.join(compare.HERE, "run_after.sh")
    assert subprocess.run(["bash", "-n", script]).returncode == 0
    assert subprocess.run(["bash", script, "nope"], capture_output=True).returncode == 2


def test_balance_rows_carry_their_call_parameter(tmp_path, source):
    """Swapping ParamCustomerName between calls keeps the 4 proc columns identical but must fail reconciliation."""
    for f in compare.os.listdir(compare.ORACLE_DIR):
        (tmp_path / f).write_bytes(open(compare.os.path.join(compare.ORACLE_DIR, f), "rb").read())
    m = json.loads((tmp_path / "sp_BalancePerCustomer.json").read_text())
    a, b = [c for c in m["calls"] if c["rows"]][:2]
    a["parameters"], b["parameters"] = b["parameters"], a["parameters"]
    (tmp_path / "sp_BalancePerCustomer.json").write_text(json.dumps(m))
    swapped = compare.load_source(str(tmp_path))["rpt_balance_per_customer"]
    original = source["rpt_balance_per_customer"]
    assert swapped["row_count"] == original["row_count"] and swapped["checksum"] != original["checksum"]
    assert swapped["columns"]["CustomerName"] == original["columns"]["CustomerName"]
    assert swapped["columns"]["ParamCustomerName"] != original["columns"]["ParamCustomerName"]


def test_balance_call_rows_are_tsql_verified(tmp_path):
    for f in compare.os.listdir(compare.ORACLE_DIR):
        (tmp_path / f).write_bytes(open(compare.os.path.join(compare.ORACLE_DIR, f), "rb").read())
    m = json.loads((tmp_path / "sp_BalancePerCustomer.json").read_text())
    next(c for c in m["calls"] if c["rows"])["rows"][0]["CurrentBalance"] = "1.0000"
    (tmp_path / "sp_BalancePerCustomer.json").write_text(json.dumps(m))
    with pytest.raises(compare.SourceEnginesDisagree):
        compare.load_source(str(tmp_path))


def test_source_rows_keyed_by_business_key(source):
    assert sorted(source["fact_transaction"]["rows"], key=int)[:3] == ["1", "2", "3"]
