import datetime
import importlib.util
import os
import sys

import pytest
from pyspark.sql import functions as F

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from kestrel_etl.jobs import load_dim_branch  # noqa: E402

# dbo.branch from data_sources/sample.bak (SELECT * FROM dbo.branch on SQL Server 2022)
SOURCE_ROWS = [
    ("1", "KC Jakarta", "Jl. Gatot Subroto No 13"),
    ("2", "KC Bogor", "Jl. Padjajaran No 43"),
    ("3", "KC Depok", "Jl. Raya Sawangan No 34"),
    ("4", "KC Tangerang", "Jl. Cisauk No 50"),
    ("5", "KC Bekas", "Jl. Ahmad Yani No 23"),
]
# Canonical table checksum (CONTRACT.md) of DWH.dbo.DimBranch after the Talend-equivalent
# INSERT ... SELECT on SQL Server 2022, computed with HASHBYTES('SHA2_256', ...) in T-SQL.
SQLSERVER_DIMBRANCH_CHECKSUM = "9cd1b76e960b755a0e9b65327fc9fe6d1ca88690196626a5bb41acf3bed98e86"
T0 = datetime.datetime(2026, 12, 1, 0, 0, 0)
T1 = datetime.datetime(2026, 12, 2, 0, 0, 0)
BRONZE_SCHEMA = "branch_id string, branch_name string, branch_location string, _source string, _ingested_at timestamp"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("kestrel-test-load-dim-branch")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


def bronze(spark, rows, ingested_at=T0):
    return spark.createDataFrame([(*r, "sample.bak:dbo.branch", ingested_at) for r in rows], BRONZE_SCHEMA)


def load_entrypoint():
    path = os.path.join(ROOT, "entrypoints", "load_dim_branch.py")
    spec = importlib.util.spec_from_file_location("entry_load_dim_branch", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_gold_matches_sqlserver_dimbranch(spark):
    silver, quarantine = load_dim_branch.split(bronze(spark, SOURCE_ROWS))
    assert quarantine.count() == 0
    gold = load_dim_branch.transform(bronze(spark, SOURCE_ROWS))
    assert tuple(gold.columns) == load_dim_branch.GOLD_COLUMNS
    assert [tuple(r) for r in gold.orderBy("BranchID").collect()] == [(int(a), b, c) for a, b, c in SOURCE_ROWS]
    assert gold.collect() == load_dim_branch.to_gold(silver).collect()


def test_gold_schema_matches_contract(spark):
    silver, _ = load_dim_branch.split(bronze(spark, SOURCE_ROWS))
    gold = load_dim_branch.to_gold(silver)
    assert tuple(gold.columns) == load_dim_branch.GOLD_COLUMNS
    assert [f.dataType.simpleString() for f in gold.schema.fields] == ["int", "string", "string"]


def test_strings_pass_through_untrimmed(spark):
    silver, _ = load_dim_branch.split(bronze(spark, [("7", "  KC Bandung ", None)]))
    row = load_dim_branch.to_gold(silver).first()
    assert (row.BranchID, row.BranchName, row.BranchLocation) == (7, "  KC Bandung ", None)


def test_rejected_rows_are_quarantined(spark):
    rows = SOURCE_ROWS + [
        ("abc", "KC Bad Id", "x"),
        (None, "KC No Id", "x"),
        ("", "KC Blank Id", "x"),
        ("9999999999", "KC Overflow", "x"),
        ("8", "N" * 101, "x"),
        ("9", "KC Long Loc", "L" * 256),
        ("10", "KC Dup A", "a"),
        ("10", "KC Dup B", "b"),
    ]
    silver, quarantine = load_dim_branch.split(bronze(spark, rows))
    assert sorted(r.branch_id for r in silver.collect()) == [1, 2, 3, 4, 5]
    reasons = sorted((r.branch_id, r.reject_reason) for r in quarantine.collect() if r.branch_id is not None)
    assert reasons == [
        ("", "branch_id_missing"),
        ("10", "duplicate_branch_id"),
        ("10", "duplicate_branch_id"),
        ("8", "branch_name_too_long"),
        ("9", "branch_location_too_long"),
        ("9999999999", "branch_id_not_int"),
        ("abc", "branch_id_not_int"),
    ]
    assert [r.reject_reason for r in quarantine.collect() if r.branch_id is None] == ["branch_id_missing"]


def test_latest_ingestion_wins_and_identical_redelivery_collapses(spark):
    df = bronze(spark, [("1", "KC Jakarta Old", "old"), ("6", "KC Closed", "gone")], T0).unionByName(
        bronze(spark, [("1", "KC Jakarta", "new"), ("1", "KC Jakarta", "new")], T1)
    )
    silver, quarantine = load_dim_branch.split(df)
    assert [(r.branch_id, r.branch_name, r.branch_location) for r in silver.collect()] == [(1, "KC Jakarta", "new")]
    assert quarantine.count() == 0


def test_rejected_newest_row_does_not_publish_stale_record(spark):
    df = bronze(spark, [("1", "KC Jakarta", "old"), ("2", "KC Bogor", "ok")], T0).unionByName(
        bronze(spark, [("1", "N" * 101, "new"), ("2", "KC Bogor", "ok")], T1)
    )
    silver, quarantine = load_dim_branch.split(df)
    assert [r.branch_id for r in silver.collect()] == [2]
    assert [(r.branch_id, r.reject_reason) for r in quarantine.collect()] == [("1", "branch_name_too_long")]


def test_run_writes_layers_and_matches_sqlserver_checksum(spark, monkeypatch):
    spark.sql("CREATE DATABASE IF NOT EXISTS scr")
    names = {
        "bronze": "scr.bronze_branch",
        "silver": "scr.silver_branch",
        "quarantine": "scr.silver_branch_quarantine",
        "gold": "scr.dim_branch",
    }
    monkeypatch.setattr(load_dim_branch, "tables", lambda prefix=None, scratch_schema=None: names)
    bronze(spark, SOURCE_ROWS + [("x1", "KC Bad", "x")]).write.format("delta").mode("overwrite").saveAsTable(
        names["bronze"]
    )

    counts = load_dim_branch.run(spark, "kestrel_test_")
    assert counts == {"bronze": 6, "silver": 5, "quarantine": 1, "gold": 5}
    gold = spark.table(names["gold"])
    assert [(f.name, f.dataType.simpleString(), f.nullable) for f in gold.schema.fields] == [
        ("BranchID", "int", False),
        ("BranchName", "string", True),
        ("BranchLocation", "string", True),
    ]
    rows, checksum = load_entrypoint().gold_canonical(spark, names["gold"])
    assert len(rows) == 5
    assert checksum == SQLSERVER_DIMBRANCH_CHECKSUM

    assert load_dim_branch.run(spark, "kestrel_test_") == counts


def test_table_names_follow_contract():
    assert load_dim_branch.tables("p_") == {
        "bronze": "migration_demo.p_bronze.branch",
        "silver": "migration_demo.p_silver.branch",
        "quarantine": "migration_demo.p_silver.branch_quarantine",
        "gold": "migration_demo.p_gold.dim_branch",
    }
    assert load_dim_branch.tables("p_", "p_scr_mba_4025")["gold"] == "migration_demo.p_scr_mba_4025.dim_branch"
    with pytest.raises(ValueError):
        load_dim_branch.tables("p_; DROP SCHEMA x")
    with pytest.raises(ValueError):
        load_dim_branch.tables("p_", "p_scr_x.evil")


def test_entrypoint_seeds_scratch_schema_and_runs(spark, tmp_path, monkeypatch, capsys):
    entry = load_entrypoint()
    monkeypatch.setattr(entry.config, "CATALOG", "spark_catalog")
    csv = tmp_path / "branch.csv"
    csv.write_text(
        "branch_id,branch_name,branch_location,extra\n"
        + "".join(f"{a},{b},{c},x\n" for a, b, c in SOURCE_ROWS)
        + '6,"KC ""Multi""\nLine",x,x\n'
        + '7,"",,x\n'
    )

    summary = entry.main(["--prefix", "p_", "--scratch-schema", "p_scr_mba_4025", "--seed-csv", str(csv)])
    assert summary["counts"] == {"bronze": 7, "silver": 7, "quarantine": 0, "gold": 7}
    rows = {r["BranchID"]: r for r in summary["gold_rows"]}
    assert rows[6]["BranchName"] == 'KC "Multi"\nLine'
    assert (rows[7]["BranchName"], rows[7]["BranchLocation"]) == ("", None)
    # re-seed with only the five sample.bak rows covered by the SQL Server oracle
    csv.write_text("branch_id,branch_name,branch_location\n" + "".join(f"{a},{b},{c}\n" for a, b, c in SOURCE_ROWS))
    summary = entry.main(["--prefix", "p_", "--scratch-schema", "p_scr_mba_4025", "--seed-csv", str(csv)])
    assert summary["counts"] == {"bronze": 5, "silver": 5, "quarantine": 0, "gold": 5}
    assert summary["tables"]["gold"] == "spark_catalog.p_scr_mba_4025.dim_branch"
    assert summary["table_checksum"] == SQLSERVER_DIMBRANCH_CHECKSUM
    assert spark.table("spark_catalog.p_scr_mba_4025.bronze_branch").columns == [
        "branch_id", "branch_name", "branch_location", "_source", "_ingested_at"
    ]
    assert "KESTREL_RESULT " in capsys.readouterr().out


@pytest.mark.parametrize(
    "argv",
    [
        ["--prefix", "p_", "--seed-csv", "/tmp/x.csv"],
        ["--prefix", "p_", "--scratch-schema", "p_scr_other;drop"],
        ["--prefix", "p_", "--scratch-schema", "p_gold"],
        ["--prefix", "p_", "--scratch-schema", "p_scr_mba_4026"],
        ["--prefix", "p_; DROP SCHEMA x --"],
    ],
)
def test_entrypoint_rejects_unsafe_targets(argv):
    with pytest.raises(SystemExit):
        load_entrypoint().main(argv)


def test_canonical_string_escapes_per_contract(spark):
    entry = load_entrypoint()
    df = spark.createDataFrame([("a\\b|c\nd\re",), ("\\N",), (None,)], "s string")
    got = [r[0] for r in df.select(entry.canonical_string(F.col("s"))).collect()]
    assert got == ["a\\\\b\\|c\\nd\\re", "\\\\N", "\\N"]
