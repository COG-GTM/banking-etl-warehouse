"""compare.py / report.py against the committed SQL Server oracle export."""
import copy
import json

import pytest

import compare
import report


@pytest.fixture(scope="module")
def source():
    return compare.load_source()


def _target(source):
    return {"engine": "databricks", "databricks_run_id": "987654321", "tables": [
        {"name": n, "kind": "table", "status": "ok", "fqn": f"migration_demo.p_gold.{n}", **copy.deepcopy(m)}
        for n, m in source.items()]}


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
    key = sorted(fact["rows"])[2]
    fact["rows"][key] = fact["rows"][key] + "X"
    fact["rows"].pop(sorted(fact["rows"])[0])
    fact["checksum"], fact["row_count"] = "f" * 64, fact["row_count"] - 1
    fact["columns"]["TransactionType"] = "e" * 64
    doc = compare.reconcile(target, source=source, host=None)
    t = next(t for t in doc["tables"] if t["name"] == "fact_transaction")
    assert doc["overall_status"] == "fail" and t["status"] == "mismatch" and not t["row_count_match"]
    assert [c["status"] for c in t["columns"] if c["name"] == "TransactionType"] == ["mismatch"]
    assert t["diffs"]["missing_in_target"] == [sorted(source["fact_transaction"]["rows"])[0]]
    assert [c["key"] for c in t["diffs"]["changed"]] == [key]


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
    tgt["tables"][0]["rows"] = {"1": "x KESTREL_RECON_JSON_END y"}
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
