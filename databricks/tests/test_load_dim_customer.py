import hashlib
import json
import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from kestrel_etl.jobs import load_dim_customer as job  # noqa: E402

# DimCustomer canonical table checksum (CONTRACT.md, with string escaping) computed by SQL Server 2022 with HASHBYTES('SHA2_256', ...)
# after restoring data_sources/sample.bak and running the tMap as T-SQL into sql_scripts/01_create_tables.sql DWH.
SQLSERVER_DIMCUSTOMER_ROWS = 20
SQLSERVER_DIMCUSTOMER_CHECKSUM = "65edefdf42da78215c6db787414420a92f64d310725a9dda77108e6efa7a14a3"

CUSTOMER_COLS = ["customer_id", "customer_name", "address", "city_id", "age", "gender", "email"]
CITY_COLS = ["city_id", "city_name", "state_id"]
STATE_COLS = ["state_id", "state_name"]
T0, T1 = "2026-01-01 00:00:00", "2026-01-02 00:00:00"
T_OLD = "2025-12-31 00:00:00"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test_load_dim_customer")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session


def bronze(spark, cols, rows, ingested_at=T0):
    data = [tuple(None if v is None else str(v) for v in r) + ("sample.dbo", ingested_at) for r in rows]
    return spark.createDataFrame(data, ",".join(f"{c} string" for c in cols + ["_source"]) + ", _ingested_at string") \
        .withColumn("_ingested_at", F.to_timestamp("_ingested_at"))


def canonical_checksum(rows):
    def text(v):
        if v is None:
            return "\\N"
        if isinstance(v, str):
            return v.replace("\\", "\\\\").replace("|", "\\|").replace("\n", "\\n").replace("\r", "\\r")
        return str(v)
    hashes = sorted(hashlib.sha256("|".join(text(v) for v in r).encode("utf-8")).hexdigest() for r in rows)
    return hashlib.sha256("\n".join(hashes).encode("utf-8")).hexdigest()


@pytest.fixture
def lookups(spark):
    city = bronze(spark, CITY_COLS, [(1, "Harbor", 10), (2, "Ridge", 20), (3, "Nowhere", 99)])
    state = bronze(spark, STATE_COLS, [(10, "Coastal"), (20, "Highland")])
    return city, state


def test_schema_matches_contract(spark, lookups):
    customer = bronze(spark, CUSTOMER_COLS, [(1, "a", "b", 1, "30", "male", "a@kestrel.test")])
    out = job.transform(customer, *lookups)
    assert out.columns == job.GOLD_COLUMNS
    types = {f.name: f.dataType.simpleString() for f in out.schema.fields}
    assert types == {"CustomerID": "int", "CustomerName": "string", "Address": "string", "CityName": "string",
                     "StateName": "string", "Age": "int", "Gender": "string", "Email": "string"}


def test_left_outer_joins_keep_unmatched_customers(spark, lookups):
    customer = bronze(spark, CUSTOMER_COLS, [
        (1, "ann lee", "1 quay st", 1, "30", "female", "ann@kestrel.test"),
        (2, "bo ray", "2 hill rd", 3, "41", "male", "bo@kestrel.test"),     # city exists, state missing
        (3, "cy fox", "3 gap ln", 404, "52", "male", "cy@kestrel.test"),    # city missing
        (4, "di kim", "4 elm ct", None, "23", "female", "di@kestrel.test"),  # NULL city_id
    ])
    out = {r.CustomerID: r for r in job.transform(customer, *lookups).collect()}
    assert sorted(out) == [1, 2, 3, 4]
    assert (out[1].CityName, out[1].StateName) == ("Harbor", "Coastal")
    assert (out[2].CityName, out[2].StateName) == ("Nowhere", None)
    assert (out[3].CityName, out[3].StateName) == (None, None)
    assert (out[4].CityName, out[4].StateName) == (None, None)


def test_unique_match_never_multiplies_rows_and_last_loaded_wins(spark):
    city = bronze(spark, CITY_COLS, [(1, "Old Harbor", 10)], T0).unionByName(
        bronze(spark, CITY_COLS, [(1, "Harbor", 10)], T1))
    state = bronze(spark, STATE_COLS, [(10, "Coastal")], T0).unionByName(
        bronze(spark, STATE_COLS, [(10, "Coastal Region")], T1))
    customer = bronze(spark, CUSTOMER_COLS, [(1, "a", "b", 1, "30", "male", "x@kestrel.test")])
    rows = job.transform(customer, city, state).collect()
    assert len(rows) == 1
    assert (rows[0].CityName, rows[0].StateName) == ("Harbor", "Coastal Region")


def test_upcase_matches_java_to_upper_case(spark, lookups):
    names = ["mIxed 12", "stra\u00dfe", "\u00e9lodie \u00f1", "", None]
    customer = bronze(spark, CUSTOMER_COLS, [
        (i + 1, n, n, 1, "30", n, "Keep.Case@Kestrel.test") for i, n in enumerate(names)
    ])
    out = {r.CustomerID: r for r in job.transform(customer, *lookups).collect()}
    # Java: "straße".toUpperCase() == "STRASSE"; StringHandling.UPCASE(null) == null.
    expected = ["MIXED 12", "STRASSE", "\u00c9LODIE \u00d1", "", None]
    for i, e in enumerate(expected):
        r = out[i + 1]
        assert (r.CustomerName, r.Address, r.Gender) == (e, e, e)
        assert r.Email == "Keep.Case@Kestrel.test"


def test_sqlserver_insert_rejects_are_skipped(spark, lookups):
    customer = bronze(spark, CUSTOMER_COLS, [
        (1, "ok", "a", 1, " 30 ", "male", "e"),        # SQL Server trims before varchar->int
        (2, "bad age", "a", 1, "3x", "male", "e"),      # conversion error -> row rejected
        (3, "no age", "a", 1, None, "male", "e"),       # NULL is fine
        (6, "blank age", "a", 1, "  ", "male", "e"),    # CAST('  ' AS INT) = 0 in SQL Server
        (4, "long gender", "a", 1, "30", "g" * 11, "e"),  # > VARCHAR(10) -> truncation error
        (5, "long addr", "a" * 256, 1, "30", "male", "e"),  # > VARCHAR(255)
        (7, "pad addr", "a" * 250 + " " * 10, 1, "30", "male  " + " " * 6, "e"),  # only spaces overflow -> truncated
    ])
    out = {r.CustomerID: r for r in job.transform(customer, *lookups).collect()}
    assert {k: r.Age for k, r in out.items()} == {1: 30, 3: None, 6: 0, 7: 30}
    assert (out[7].Address, out[7].Gender) == ("A" * 250 + " " * 5, "MALE" + " " * 6)


def test_duplicate_customer_id_first_insert_wins(spark, lookups):
    customer = bronze(spark, CUSTOMER_COLS, [(1, "first", "a", 1, "30", "male", "e")], T0).unionByName(
        bronze(spark, CUSTOMER_COLS, [(1, "second", "a", 1, "30", "male", "e")], T1))
    rows = job.transform(customer, *lookups).collect()
    assert [r.CustomerName for r in rows] == ["FIRST"]


def test_run_overwrites_gold_and_reports_counts(spark, lookups, tmp_path):
    for db in ("kt_bronze", "kt_gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db} LOCATION '{tmp_path / db}'")
    customer = bronze(spark, CUSTOMER_COLS, [
        (1, "ann", "a", 1, "30", "female", "e"), (2, "bo", "b", 404, "41", "male", "e"),
        (3, "cy", "c", 3, "52", "male", "e")])
    city, state = lookups
    for name, df in (("customer", customer), ("city", city), ("state", state)):
        df.write.mode("overwrite").saveAsTable(f"kt_bronze.{name}")
    # Older append-only batches must be ignored: only the latest _ingested_at per table is read.
    bronze(spark, CUSTOMER_COLS, [(9, "stale", "a", 1, "30", "male", "e")], T_OLD).write.mode("append") \
        .saveAsTable("kt_bronze.customer")
    bronze(spark, CITY_COLS, [(404, "Stale City", 20)], T_OLD).write.mode("append").saveAsTable("kt_bronze.city")
    bronze(spark, STATE_COLS, [(99, "Stale State")], T_OLD).write.mode("append").saveAsTable("kt_bronze.state")
    for _ in range(2):  # idempotent: second run overwrites instead of appending
        result = job.run(spark, source_schema="spark_catalog.kt_bronze", target_schema="spark_catalog.kt_gold")
    assert result == {"source_customer": 3, "target": "spark_catalog.kt_gold.dim_customer", "rows_written": 3,
                      "rejected": 0, "null_city_name": 1, "null_state_name": 2}
    gold = spark.table("kt_gold.dim_customer")
    assert gold.columns == job.GOLD_COLUMNS
    assert sorted((r.CustomerID, r.CityName, r.StateName) for r in gold.collect()) == [
        (1, "Harbor", "Coastal"), (2, None, None), (3, "Nowhere", None)]


EXTRACT_DIR = os.environ.get("KESTREL_SAMPLE_EXTRACT_DIR")


@pytest.mark.skipif(not EXTRACT_DIR, reason="set KESTREL_SAMPLE_EXTRACT_DIR to SQL Server FOR JSON extracts of sample.bak")
def test_parity_with_sqlserver_dimcustomer(spark):
    def load(name, cols):
        with open(os.path.join(EXTRACT_DIR, f"{name}.json"), encoding="utf-8") as fh:
            return bronze(spark, cols, [tuple(r.get(c) for c in cols) for r in json.load(fh)])
    out = job.transform(load("customer", CUSTOMER_COLS), load("city", CITY_COLS), load("state", STATE_COLS))
    rows = [tuple(r) for r in out.collect()]
    assert len(rows) == SQLSERVER_DIMCUSTOMER_ROWS
    assert canonical_checksum(rows) == SQLSERVER_DIMCUSTOMER_CHECKSUM


def test_canonical_text_escapes_per_contract():
    assert canonical_checksum([("a|b", "c")]) != canonical_checksum([("a", "b|c")])
    assert canonical_checksum([("\\N",)]) != canonical_checksum([(None,)])
    assert canonical_checksum([("a\nb",)]) != canonical_checksum([("a\\nb",)])
