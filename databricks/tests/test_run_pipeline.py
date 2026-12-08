import json
import sys
import types

import pytest

import run_pipeline
from kestrel_etl import config

PREFIX = "kestrel_pipe_ut_"


def test_missing_stage_modules_are_reported():
    module, reason = run_pipeline.load_stage(("kestrel_etl.nope.missing",))
    assert module is None and "not present" in reason


def test_pipeline_runs_bronze_and_present_stages(spark, capsys, monkeypatch):
    fake = types.ModuleType("kestrel_etl.fake_stage")
    fake.run = lambda spark, prefix: {"fake_rows": 1}
    monkeypatch.setitem(sys.modules, "kestrel_etl.fake_stage", fake)
    monkeypatch.setitem(run_pipeline.STAGES, "dq", ("kestrel_etl.dq_absent", "kestrel_etl.fake_stage"))

    summary = run_pipeline.main(["--prefix", PREFIX, "--stages", "bronze,load_dim_branch,dq",
                                 "--run-id", "{{job.run_id}}"], spark=spark)
    printed = json.loads(capsys.readouterr().out)
    assert printed["status"] == summary["status"] in ("succeeded", "incomplete")
    by_stage = {s["stage"]: s for s in printed["stages"]}
    assert list(by_stage) == ["bronze", "load_dim_branch", "dq"]
    assert by_stage["bronze"]["result"]["transaction_csv"] == 12
    assert by_stage["dq"]["result"] == {"fake_rows": 1}
    assert by_stage["load_dim_branch"]["status"] in ("missing", "ok")
    assert printed["row_counts"]["bronze.customer"] == 20
    assert printed["run_context"] == {"on_databricks": False}  # unresolved {{...}} references are dropped
    assert all(spark.catalog.databaseExists(config.schema(layer, PREFIX)) for layer in config.LAYERS)


def test_failed_stage_exits_non_zero(spark, capsys, monkeypatch):
    boom = types.ModuleType("kestrel_etl.boom")
    boom.run = lambda spark, prefix: 1 / 0
    monkeypatch.setitem(sys.modules, "kestrel_etl.boom", boom)
    monkeypatch.setitem(run_pipeline.STAGES, "recon", ("kestrel_etl.boom",))
    with pytest.raises(SystemExit):
        run_pipeline.main(["--prefix", PREFIX, "--stages", "recon"], spark=spark)
    out = json.loads(capsys.readouterr().out)
    assert out["stages"][0]["status"] == "failed" and "ZeroDivisionError" in out["stages"][0]["error"]


def test_strict_fails_on_missing_stage_and_env_is_restored(spark, capsys, monkeypatch):
    monkeypatch.delenv("KESTREL_SCHEMA_PREFIX", raising=False)
    monkeypatch.setitem(run_pipeline.STAGES, "dq", ("kestrel_etl.dq_absent",))
    summary = run_pipeline.main(["--prefix", PREFIX, "--stages", "dq"], spark=spark)
    assert summary["status"] == "incomplete" and summary["stages"][0]["status"] == "missing"
    capsys.readouterr()
    with pytest.raises(SystemExit):
        run_pipeline.main(["--prefix", PREFIX, "--stages", "dq", "--strict"], spark=spark)
    assert json.loads(capsys.readouterr().out)["status"] == "failed"
    assert "KESTREL_SCHEMA_PREFIX" not in __import__("os").environ


def test_run_context_from_parameters():
    args = run_pipeline.parse_args(["--job-id", "11", "--run-id", "22", "--task-run-id", "33", "--task-key", "bronze"])
    ctx = run_pipeline.run_context(None, args)
    assert ctx["job_id"] == "11" and ctx["run_id"] == "22" and ctx["task_run_id"] == "33"


def test_recon_stage_receives_run_id(spark, capsys, monkeypatch):
    seen = {}
    fake = types.ModuleType("kestrel_etl.fake_recon")
    fake.run = lambda spark, prefix, databricks_run_id=None: seen.update(run_id=databricks_run_id) or {"tables": []}
    monkeypatch.setitem(sys.modules, "kestrel_etl.fake_recon", fake)
    monkeypatch.setitem(run_pipeline.STAGES, "recon", ("kestrel_etl.fake_recon",))
    run_pipeline.main(["--prefix", PREFIX, "--stages", "recon", "--run-id", "4242"], spark=spark)
    capsys.readouterr()
    assert seen == {"run_id": "4242"}


def test_stages_after_a_failure_are_skipped(spark, capsys, monkeypatch):
    monkeypatch.setitem(run_pipeline.STAGES, "dq", ("kestrel_etl.dq_absent",))
    with pytest.raises(SystemExit):
        run_pipeline.main(["--prefix", PREFIX, "--stages", "dq,recon", "--strict"], spark=spark)
    stages = {s["stage"]: s["status"] for s in json.loads(capsys.readouterr().out)["stages"]}
    assert stages == {"dq": "failed", "recon": "skipped"}


@pytest.mark.parametrize("args", [["--prefix", "other_"], ["--prefix", "kestrel_fs_x_", "--catalog", "main"]])
def test_databricks_runs_refuse_foreign_schemas(monkeypatch, args):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.2")
    with pytest.raises(SystemExit, match="refusing to write outside"):
        run_pipeline.main(args + ["--stages", "bronze"], spark=object())
