import datetime as dt
import os
import sys
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import fact_transaction_parity as parity  # noqa: E402
from kestrel_etl.jobs import load_fact_transaction as job  # noqa: E402

GOLD_DDL = [
    "TransactionID int", "AccountID int", "TransactionDate timestamp",
    "Amount decimal(19,4)", "TransactionType string", "BranchID int",
]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[2]").appName("kestrel-fact-transaction-tests")
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


def frames(spark, **overrides):
    rows = {**parity.bronze_sources(), **overrides}
    return {t: parity.bronze_frame(spark, t, r) for t, r in rows.items()}


def build(spark, **overrides):
    f = frames(spark, **overrides)
    return job.build(f["transaction_db"], f["transaction_excel"], f["transaction_csv"], f["account"], f["branch"])


def test_gold_matches_sql_server_oracle(spark):
    gold = build(spark).gold
    assert [f"{f.name} {f.dataType.simpleString()}" for f in gold.schema.fields] == GOLD_DDL
    parity_summary = parity.compare_with_oracle(gold.collect())
    assert parity_summary["match"], parity_summary
    assert parity_summary["row_hash_matches"] == parity_summary["sqlserver_rows"] == 22


def test_transform_returns_gold(spark):
    f = frames(spark)
    gold = job.transform(f["transaction_db"], f["transaction_excel"], f["transaction_csv"])
    assert gold.columns == list(job.GOLD_COLUMNS)
    # Without the RI check the 3 orphan-account CSV rows stay.
    assert gold.count() == 25


def test_first_occurrence_in_union_order_survives(spark):
    result = build(spark)
    winners = {r.transaction_id: r._source_table for r in result.silver.collect()}
    assert winners[6] == winners[7] == "transaction_db"
    assert winners[14] == winners[15] == "transaction_excel"
    dupes = sorted((int(r.transaction_id), r._source_table) for r in result.quarantine.collect()
                   if r._reject_reason == "duplicate_transaction_id")
    assert dupes == [(6, "transaction_excel"), (7, "transaction_excel"),
                     (14, "transaction_csv"), (15, "transaction_csv")]
    by_id = {r.TransactionID: r for r in result.gold.collect()}
    assert by_id[6].TransactionDate == dt.datetime(2022, 2, 21, 13, 10)
    assert by_id[6].Amount == Decimal("50000.0000")


def test_fk_orphans_quarantined_like_sql_server(spark):
    rejects = sorted(int(r.transaction_id) for r in build(spark).quarantine.collect()
                     if r._reject_reason == "fk_account_id")
    expected = sorted(r["transaction_id"] for r in parity.oracle()["rejects"] if "FK_" in r["reason"])
    assert rejects == expected == [23, 24, 25]


def test_unparseable_rows_quarantined_and_do_not_shadow_later_sources(spark):
    excel = [["30", "1", "not a date", "10", "Deposit", "1"]]
    csv_rows = [
        ["30", "1", "02-04-2024 10:00:00", "20", "Deposit", "1"],   # valid: wins because the Excel 30 was rejected
        ["31", "1", "31-02-2024 10:00:00", "10", "Deposit", "1"],   # impossible date
        ["32", "1", "2024-04-02 10:00:00", "10", "Deposit", "1"],   # wrong pattern for the CSV input
        ["abc", "1", "02-04-2024 10:00:00", "10", "Deposit", "1"],
        ["", "1", "02-04-2024 10:00:00", "10", "Deposit", "1"],
        ["33", "1", "02-04-2024 10:00:00", "12.5", "Deposit", "1"],
        ["34", "x", "02-04-2024 10:00:00", "10", "Deposit", "1"],
        ["35", "", "", "", "Deposit", ""],                          # empty values are NULLs, not rejects
        ["36", "1", "02-04-2024 10:00:00", "2000000.0000001", "Deposit", "1"],  # fraction is not rounded away
        ["37", "1", "02-04-2024 10:00:00", "50000.0", "Deposit", "1"],          # whole number as decimal text
    ]
    result = build(spark, transaction_excel=excel, transaction_csv=csv_rows)
    reasons = {r.transaction_id: r._reject_reason for r in result.quarantine.collect()}
    assert reasons == {"30": "invalid_transaction_date", "31": "invalid_transaction_date",
                       "32": "invalid_transaction_date", "abc": "invalid_transaction_id",
                       "": "invalid_transaction_id", "33": "invalid_amount", "34": "invalid_account_id",
                       "36": "invalid_amount"}
    gold = {r.TransactionID: r for r in result.gold.collect()}
    assert gold[30].Amount == Decimal("20.0000") and gold[30].TransactionDate == dt.datetime(2024, 4, 2, 10)
    assert gold[35].AccountID is None and gold[35].TransactionDate is None and gold[35].BranchID is None
    assert gold[37].Amount == Decimal("50000.0000")


def test_sql_server_column_limits_quarantined(spark):
    csv_rows = [
        ["60", "1", "31-12-1752 23:59:59", "10", "Deposit", "1"],   # before DATETIME's 1753-01-01 minimum
        ["61", "1", "01-01-1753 00:00:00", "10", "Deposit", "1"],
        ["62", "1", "02-04-2024 10:00:00", "10", "x" * 51, "1"],    # longer than VARCHAR(50)
        ["63", "1", "02-04-2024 10:00:00", "10", "x" * 50, "1"],
    ]
    result = build(spark, transaction_db=[], transaction_excel=[], transaction_csv=csv_rows)
    reasons = {r.transaction_id: r._reject_reason for r in result.quarantine.collect()}
    assert reasons == {"60": "out_of_range_transaction_date", "62": "transaction_type_too_long"}
    assert sorted(r.TransactionID for r in result.gold.collect()) == [61, 63]


def test_parity_rejects_duplicate_gold_rows(spark):
    rows = build(spark).gold.collect()
    summary = parity.compare_with_oracle(rows + rows[:1])
    assert not summary["match"]
    assert summary["duplicated_transaction_ids"] == [rows[0][0]]


def test_excel_serial_decoding_matches_bronze_text():
    assert parity.excel_date_text("45309.548611111109") == "2024-01-18 13:10:00"
    assert parity.excel_date_text("45311.416666666664") == "2024-01-20 10:00:00"


@pytest.mark.parametrize("raw,expected", [
    ("2024-01-18 13:10:00", dt.datetime(2024, 1, 18, 13, 10)),   # bronze-decoded date cell
    ("18-01-2024 13:10:00", dt.datetime(2024, 1, 18, 13, 10)),   # text cell, Talend pattern
    ("45309.548611111109", None),                                 # raw serial is not a bronze format
    ("2024", None),                                               # incomplete date is not filled in
])
def test_excel_date_inputs(spark, raw, expected):
    result = build(spark, transaction_excel=[["40", "1", raw, "10", "Deposit", "1"]], transaction_csv=[])
    gold = {r.TransactionID: r.TransactionDate for r in result.gold.collect()}
    if expected is None:
        assert 40 not in gold
        assert [r._reject_reason for r in result.quarantine.collect()] == ["invalid_transaction_date"]
    else:
        assert gold[40] == expected


def test_contract_edge_cases_match_sql_server(spark):
    """DATETIME .000/.003/.007 rounding and canonical string escaping (real newline vs literal backslash-n)."""
    f = frames(spark, transaction_db=parity.EDGE_ROWS, transaction_excel=[], transaction_csv=[])
    gold = job.transform(f["transaction_db"], f["transaction_excel"], f["transaction_csv"])
    edge = parity.oracle()["edge_rows"]
    summary = parity.compare_with_oracle(
        gold.collect(), {"rows": edge, "row_count": len(edge),
                         "table_checksum": parity.table_checksum(r["row_hash"] for r in edge)})
    assert summary["match"], summary
    assert summary["row_hash_matches"] == len(parity.EDGE_ROWS) == 15


def test_bronze_row_number_decides_within_file_duplicates(spark):
    old = parity.bronze_frame(spark, "transaction_csv", [["50", "1", "01-01-2020 00:00:00", "1", "Old", "1"]],
                              ingested_at="2026-12-01 00:00:00")
    # Scan order is the reverse of file order; bronze _row_number (CONTRACT, 1-based BIGINT) must win.
    new = parity.bronze_frame(spark, "transaction_csv", [
        ["50", "1", "01-01-2024 09:00:00", "1", "First", "1"],
        ["50", "1", "02-01-2024 09:00:00", "2", "Second", "1"],
    ]).orderBy(F.col("_row_number").desc()).coalesce(1)
    assert [r.transaction_type for r in new.collect()] == ["Second", "First"]
    f = frames(spark, transaction_db=[], transaction_excel=[])
    result = job.build(f["transaction_db"], f["transaction_excel"], new.unionByName(old))
    assert [(r.TransactionID, r.TransactionType) for r in result.gold.collect()] == [(50, "First")]
    assert [(r.transaction_type, r._row_order) for r in result.quarantine.collect()] == [("Second", 2)]


@pytest.mark.parametrize("tz", ["America/Chicago", "Asia/Kolkata"])
def test_parsing_ignores_session_time_zone(spark, tz):
    extra = [["70", "1", "10-03-2024 02:30:00", "1", "DstGap", "1"],
             ["71", "1", "01-01-1753 00:00:00", "1", "MinDate", "1"]]

    def loaded():
        gold = build(spark, transaction_csv=parity.csv_rows() + extra).gold
        return sorted(gold.selectExpr("TransactionID", "unix_micros(TransactionDate)").collect())

    expected = loaded()
    assert dict(expected)[70] == 1710037800000000  # 2024-03-10 02:30:00 wall clock, stored as UTC
    assert 71 in dict(expected)
    spark.conf.set("spark.sql.session.timeZone", tz)
    try:
        assert loaded() == expected
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


def test_run_writes_scratch_tables(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS kestrel_scr")
    for table, df in frames(spark).items():
        df.write.format("delta").mode("overwrite").saveAsTable(f"kestrel_scr.{table}")
    counts = job.run(spark, bronze_schema="kestrel_scr", silver_schema="kestrel_scr", gold_schema="kestrel_scr")
    assert counts["gold_fact_transaction"] == 22
    assert counts["silver_fact_transaction_typed"] == 22
    assert counts["quarantine_by_reason"] == {"duplicate_transaction_id": 4, "fk_account_id": 3}
    assert counts["fk_reference"] == {"account_id": "kestrel_scr.account", "branch_id": "kestrel_scr.branch"}
    gold = spark.table("kestrel_scr.fact_transaction")
    assert [f"{f.name} {f.dataType.simpleString()}" for f in gold.schema.fields] == GOLD_DDL
    assert parity.compare_with_oracle(gold.collect())["match"]

    # Older bronze batches must not widen the FK key set (utils.latest_batch).
    old_keys = parity.bronze_frame(spark, "account", [[str(i)] for i in range(1, 1001)], ingested_at="2026-12-01 00:00:00")
    old_keys.write.format("delta").mode("append").saveAsTable("kestrel_scr.account")
    counts = job.run(spark, bronze_schema="kestrel_scr", silver_schema="kestrel_scr", gold_schema="kestrel_scr")
    assert counts["quarantine_by_reason"] == {"duplicate_transaction_id": 4, "fk_account_id": 3}

    spark.sql("CREATE TABLE kestrel_scr.dim_account (AccountID INT) USING delta")
    spark.sql("INSERT INTO kestrel_scr.dim_account VALUES (1), (2)")
    counts = job.run(spark, bronze_schema="kestrel_scr", silver_schema="kestrel_scr", gold_schema="kestrel_scr")
    assert counts["fk_reference"]["account_id"] == "kestrel_scr.dim_account"
    assert counts["gold_fact_transaction"] == 2  # full reload, not append
