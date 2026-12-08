"""Local tests for the Load_DimAccount port (pyspark==4.0.1, delta-spark==4.0.0)."""

import hashlib
import os
import sys
from decimal import Decimal

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from kestrel_etl.jobs import load_dim_account as job  # noqa: E402

# dbo.account restored from data_sources/sample.bak, as bronze strings (21 rows; CONTRACT bronze date text).
SAMPLE_ACCOUNT = [
    ("1", "1", "saving", "1500000", "2020-05-01 09:00:00.000", "active"),
    ("2", "2", "saving", "500000", "2020-06-01 10:00:00.000", "active"),
    ("3", "1", "checking", "25000000", "2020-06-21 09:00:00.000", "active"),
    ("4", "3", "checking", "4500000", "2021-06-24 11:00:00.000", "terminated"),
    ("5", "4", "saving", "75000000", "2020-06-29 13:00:00.000", "active"),
    ("6", "5", "checking", "1500000", "2020-07-01 09:00:00.000", "active"),
    ("7", "6", "saving", "15000000", "2020-07-14 09:00:00.000", "terminated"),
    ("8", "7", "checking", "25000000", "2020-07-15 09:00:00.000", "active"),
    ("9", "8", "saving", "80000000", "2020-07-15 11:00:00.000", "active"),
    ("10", "9", "checking", "25000000", "2020-07-16 10:00:00.000", "active"),
    ("11", "10", "saving", "75000000", "2020-07-24 11:00:00.000", "active"),
    ("12", "11", "checking", "25000000", "2020-08-08 10:00:00.000", "active"),
    ("13", "12", "saving", "55000000", "2020-08-15 11:00:00.000", "active"),
    ("14", "13", "checking", "25000000", "2020-08-15 14:00:00.000", "active"),
    ("15", "14", "saving", "45000000", "2020-09-25 08:00:00.000", "terminated"),
    ("16", "15", "checking", "25000000", "2020-09-26 09:00:00.000", "active"),
    ("17", "15", "saving", "10000000", "2020-10-19 09:00:00.000", "active"),
    ("18", "17", "checking", "25000000", "2020-10-21 10:00:00.000", "active"),
    ("19", "18", "saving", "55000000", "2020-11-11 09:00:00.000", "active"),
    ("20", "19", "checking", "25000000", "2020-11-19 08:00:00.000", "active"),
    ("21", "20", "checking", "6000000", "2020-11-29 08:00:00.000", "active"),
]
# Computed by SQL Server 2022 after running sql_scripts/01_create_tables.sql and the Talend job's
# INSERT INTO DimAccount SELECT ... FROM sample.dbo.account, hashed per CONTRACT.md in T-SQL.
SQLSERVER_DIM_ACCOUNT_ROWS = 21
SQLSERVER_DIM_ACCOUNT_CHECKSUM = "9e75918b3e238cf0b5849c7f7dcb557f08fed55e009f4533b7a226856d5ea3f4"
SQLSERVER_DIM_ACCOUNT_BALANCE_SUM = Decimal("624000000.0000")

BRONZE_SCHEMA = (
    "account_id STRING, customer_id STRING, account_type STRING, balance STRING, date_opened STRING, status STRING"
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("test_load_dim_account")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.ansi.enabled", "true")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


def _canonical(value):
    if value is None:
        return "\\N"
    if isinstance(value, Decimal):
        return f"{value:.4f}"
    if isinstance(value, str):
        return value.translate({ord("\\"): "\\\\", ord("|"): "\\|", ord("\n"): "\\n", ord("\r"): "\\r"})
    return str(value)


def _checksum(rows):
    hashes = sorted(hashlib.sha256("|".join(_canonical(v) for v in row).encode("utf-8")).hexdigest() for row in rows)
    return hashlib.sha256("\n".join(hashes).encode("utf-8")).hexdigest()


def test_transform_matches_sqlserver_dim_account(spark):
    gold = job.transform(spark.createDataFrame(SAMPLE_ACCOUNT, BRONZE_SCHEMA))

    assert [(f.name, f.dataType.simpleString()) for f in gold.schema.fields] == [
        ("AccountID", "int"),
        ("CustomerID", "int"),
        ("AccountType", "string"),
        ("Balance", "decimal(19,4)"),
        ("DateOpened", "date"),
        ("Status", "string"),
    ]
    rows = [tuple(r) for r in gold.collect()]
    assert len(rows) == SQLSERVER_DIM_ACCOUNT_ROWS
    assert sum(r[3] for r in rows) == SQLSERVER_DIM_ACCOUNT_BALANCE_SUM
    assert _checksum(rows) == SQLSERVER_DIM_ACCOUNT_CHECKSUM


def test_canonical_escapes_strings_per_contract():
    assert _canonical(None) == "\\N" and _canonical("\\N") == "\\\\N"
    assert _canonical("a\nb") == "a\\nb"
    assert _canonical("a\\nb") == "a\\\\nb"
    assert _canonical("a\rb") == "a\\rb"
    assert _canonical("a|b") == "a\\|b"


def test_datetime2_text_with_fraction_truncates_to_date(spark):
    df = spark.createDataFrame([("1", "1", "saving", "10", "2020-05-01 23:59:59.9999999", "active")], BRONZE_SCHEMA)
    assert str(job.transform(df).first()["DateOpened"]) == "2020-05-01"


def test_rows_dim_account_would_refuse_are_quarantined(spark):
    bad = [
        (None, "1", "saving", "10", "2020-01-01", "active"),
        ("x1", "1", "saving", "10", "2020-01-01", "active"),
        ("100", "1", "saving", "10", "2020-01-01", "active"),
        ("100", "2", "saving", "20", "2020-01-02", "active"),
        ("101", "abc", "saving", "10", "2020-01-01", "active"),
        ("102", "1", "saving", "ten", "2020-01-01", "active"),
        ("103", "1", "saving", "999999999999999", "2020-01-01", "active"),
        ("104", "1", "saving", "10", "2020-13-45", "active"),
        ("105", "1", "x" * 51, "10", "2020-01-01", "active"),
        ("106", "1", "saving", "10", "2020-01-01", "y" * 51),
        ("107", None, None, None, None, None),
        ("108", "1", "saving", "ten", "2020-01-01", "active"),
        ("108", "2", "saving", "10", "2020-01-01", "active"),
    ]
    df = spark.createDataFrame(SAMPLE_ACCOUNT + bad, BRONZE_SCHEMA)

    reasons = {(r["account_id"], r["customer_id"]): r["reject_reason"] for r in job.rejects(df).collect()}
    assert reasons == {
        (None, "1"): "account_id_null",
        ("x1", "1"): "account_id_not_int",
        ("100", "1"): "duplicate_account_id",
        ("100", "2"): "duplicate_account_id",
        ("101", "abc"): "customer_id_not_int",
        ("102", "1"): "balance_not_decimal",
        ("103", "1"): "balance_out_of_money_range",
        ("104", "1"): "date_opened_not_date",
        ("105", "1"): "account_type_too_long",
        ("106", "1"): "status_too_long",
        ("108", "1"): "balance_not_decimal",
    }
    gold = {r["AccountID"]: r["CustomerID"] for r in job.transform(df).collect()}
    assert sorted(gold) == list(range(1, 22)) + [107, 108]
    assert gold[108] == 2  # an invalid duplicate does not block the loadable row


def test_latest_snapshot_is_current(spark):
    rows = [
        ("1", "1", "saving", "10", "2020-01-01", "active", "2026-01-01 00:00:00"),
        ("2", "1", "saving", "20", "2020-01-01", "active", "2026-01-01 00:00:00"),
        ("1", "1", "saving", "99", "2020-01-01", "terminated", "2026-02-01 00:00:00"),
    ]
    from pyspark.sql import functions as F

    df = spark.createDataFrame(rows, BRONZE_SCHEMA + ", _ingested_at STRING")
    df = df.withColumn("_ingested_at", F.col("_ingested_at").cast("timestamp"))
    out = job.transform(df).collect()
    # Account 2 is absent from the newest snapshot, so it is dropped like a Talend full reload would.
    assert [(r["AccountID"], r["Balance"], r["Status"]) for r in out] == [(1, Decimal("99.0000"), "terminated")]
    assert job.rejects(df).count() == 0


@pytest.mark.parametrize("mode", ["prefix", "scratch"])
def test_run_writes_gold_silver_and_rejects(spark, mode, monkeypatch):
    monkeypatch.setenv("KESTREL_CATALOG", "spark_catalog")  # run_pipeline passes a nondefault catalog this way
    from pyspark.sql import functions as F

    bronze = spark.createDataFrame(
        SAMPLE_ACCOUNT + [("x1", "1", "saving", "10", "2020-01-01", "active")], BRONZE_SCHEMA
    )
    bronze = bronze.withColumn("_source", F.lit("sample.dbo.account")).withColumn("_ingested_at", F.current_timestamp())
    older = (
        bronze.withColumn("_ingested_at", F.expr("_ingested_at - INTERVAL 1 DAY"))
        .withColumn("status", F.lit("closed"))
        .unionByName(
            spark.createDataFrame([("99", "1", "saving", "10", "2019-01-01 00:00:00.000", "active")], BRONZE_SCHEMA)
            .withColumn("_source", F.lit("sample.dbo.account"))
            .withColumn("_ingested_at", F.expr("current_timestamp() - INTERVAL 1 DAY"))
        )
    )
    bronze = bronze.unionByName(older)  # a retained, different older snapshot must not count or load
    if mode == "prefix":
        prefix, scratch = "t_pfx_", None
        spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.t_pfx_bronze")
        bronze.write.format("delta").mode("overwrite").saveAsTable("spark_catalog.t_pfx_bronze.account")
        gold_table, rejects_table = "spark_catalog.t_pfx_gold.dim_account", "spark_catalog.t_pfx_silver.account_rejects"
        silver_table = "spark_catalog.t_pfx_silver.account"
    else:
        prefix, scratch = None, "t_scr_mba_4026"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS spark_catalog.{scratch}")
        bronze.write.format("delta").mode("overwrite").saveAsTable(f"spark_catalog.{scratch}.bronze_account")
        gold_table, rejects_table = (
            f"spark_catalog.{scratch}.gold_dim_account",
            f"spark_catalog.{scratch}.silver_account_rejects",
        )
        silver_table = f"spark_catalog.{scratch}.silver_account"

    for _ in range(2):  # idempotent full refresh
        counts = job.run(spark, prefix, scratch_schema=scratch)
    assert counts == {"source_rows": 22, "gold_rows": 21, "rejected_rows": 1}

    gold = spark.table(gold_table)
    assert [f.name for f in gold.schema.fields] == list(job.GOLD_COLUMNS)
    assert not gold.schema["AccountID"].nullable
    assert _checksum([tuple(r) for r in gold.collect()]) == SQLSERVER_DIM_ACCOUNT_CHECKSUM
    assert spark.table(rejects_table).first()["reject_reason"] == "account_id_not_int"

    silver = spark.table(silver_table)
    assert silver.columns == [*job.GOLD_COLUMNS, "_source", "_ingested_at"]
    assert silver.count() == 21
    assert silver.where("_source = 'sample.dbo.account'").count() == 21
