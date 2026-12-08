"""Spark canonical hash == pure-Python reference (CONTRACT.md 'Canonical row hash')."""
import hashlib
import json
import os

import pytest

from tricky_values import EXPECTED, ROWS, SPEC

from kestrel_etl import recon
from kestrel_etl.recon import canonical, hashing
from kestrel_etl.recon.spec import SPECS_BY_NAME


@pytest.fixture(scope="module")
def spark():
    """Get-or-create: other test modules stop their own sessions, so don't reuse a session-scoped one."""
    from kestrel_etl import utils

    had_catalog = "KESTREL_CATALOG" in os.environ
    session = utils.get_spark("local")
    if not had_catalog:
        os.environ.pop("KESTREL_CATALOG", None)  # get_spark sets it; other modules assert the default catalog
    return session


DDL = "id INT, amount DECIMAL(19,4), ts TIMESTAMP, d DATE, s STRING"


def test_python_canonical_row_strings():
    assert {r[0]: canonical.row_string(r, SPEC.column_types) for r in ROWS} == EXPECTED


def test_python_canonical_edge_inputs():
    assert canonical.canon("2022-01-01 09:10:00.1", "TIMESTAMP") == "2022-01-01 09:10:00.100"
    assert canonical.canon("2022-01-01T09:10", "TIMESTAMP") == "2022-01-01 09:10:00.000"
    assert canonical.canon("2022-01-01 09:10:00.9999999", "TIMESTAMP") == "2022-01-01 09:10:00.999"
    assert canonical.canon("12.34565", "DECIMAL") == "12.3457"
    assert canonical.canon(None, "STRING") != canonical.canon("\\N", "STRING")


def test_python_checksum_definition():
    rows = [canonical.row_string(r, SPEC.column_types) for r in ROWS]
    hashes = sorted(hashlib.sha256(s.encode("utf-8")).hexdigest() for s in rows)
    assert canonical.table_metrics(ROWS, SPEC)["checksum"] == hashlib.sha256("\n".join(hashes).encode()).hexdigest()


def test_spark_matches_python(spark):
    expected = canonical.table_metrics(ROWS, SPEC)
    got = hashing.table_metrics(spark.createDataFrame(ROWS, DDL), SPEC)
    assert got["row_hashes"] == {k: canonical.sha256_hex(v) for k, v in expected["rows"].items()}
    assert "rows" not in got and "Kestrel" not in json.dumps(got)
    assert {k: got[k] for k in ("row_count", "checksum", "columns")} == \
           {k: expected[k] for k in ("row_count", "checksum", "columns")}


def test_spark_resolves_snake_case_and_empty_table(spark):
    df = spark.createDataFrame([], "ID INT, Amount DECIMAL(19,4), TS TIMESTAMP, D DATE, S STRING")
    got = hashing.table_metrics(df, SPEC)
    assert got["row_count"] == 0 and got["checksum"] == canonical.aggregate([])
    assert got["target_columns"]["amount"]["name"] == "Amount"


def test_spark_missing_column_has_no_hash(spark):
    df = spark.createDataFrame([(1, None, None, None)], "ID INT, TS TIMESTAMP, D DATE, S STRING")
    got = hashing.table_metrics(df, SPEC)
    assert got["columns"]["amount"] is None and got["target_columns"]["amount"] is None


def test_run_writes_recon_results_and_flags_missing(spark):
    prefix = "kestrel_test_"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS spark_catalog.{prefix}gold")
    branch = [(1, "KESTREL CENTRAL", "Springfield"), (2, "Branch|2", None)]
    (spark.createDataFrame(branch, "branch_id INT, branch_name STRING, branch_location STRING")
     .write.format("delta").mode("overwrite").saveAsTable(f"spark_catalog.{prefix}gold.dim_branch"))
    spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
    result = recon.run(spark, prefix=prefix, catalog="spark_catalog", databricks_run_id=123)
    assert spark.conf.get("spark.sql.session.timeZone") == "America/Chicago"
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    by_name = {t["name"]: t for t in result["tables"]}
    assert by_name["dim_branch"]["checksum"] == canonical.table_metrics(branch, SPECS_BY_NAME["dim_branch"])["checksum"]
    assert by_name["fact_transaction"]["status"] == "missing"
    assert len(json.dumps(result)) < recon.MAX_JSON_BYTES
    rows = spark.table(f"spark_catalog.{prefix}recon.recon_results").collect()
    assert {(r.metric, r.column_name) for r in rows if r.table_name == "dim_branch"} >= {
        ("row_count", None), ("checksum", None), ("column_hash", "BranchName")}
    assert all(r.databricks_run_id == "123" for r in rows)


def test_run_rejects_non_identifier_schema(spark):
    import pytest
    with pytest.raises(ValueError):
        recon.run(spark, prefix="kestrel_test_", catalog="spark_catalog", recon_schema="x LOCATION '/tmp/evil'")


def test_run_restores_timezone_when_write_fails(spark, monkeypatch):
    import pytest

    def boom(*_):
        raise RuntimeError("write failed")
    monkeypatch.setattr(recon, "write_results", boom)
    spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
    try:
        with pytest.raises(RuntimeError):
            recon.run(spark, prefix="kestrel_test_", catalog="spark_catalog")
        assert spark.conf.get("spark.sql.session.timeZone") == "America/Chicago"
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
