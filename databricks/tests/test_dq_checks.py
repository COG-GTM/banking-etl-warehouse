"""Local tests for kestrel_etl.dq.checks with passing and failing fixtures (synthetic, fictional data)."""
import json
import os
import sys
from datetime import date, datetime
from decimal import Decimal

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from kestrel_etl.dq import checks  # noqa: E402

GOLD_SCHEMAS = {
    "dim_branch": "BranchID INT, BranchName STRING, BranchLocation STRING",
    "dim_account": "AccountID INT, CustomerID INT, AccountType STRING, Balance DECIMAL(19,4), DateOpened DATE, Status STRING",
    "dim_customer": "CustomerID INT, CustomerName STRING, Address STRING, CityName STRING, StateName STRING, "
                    "Age INT, Gender STRING, Email STRING",
    "fact_transaction": "TransactionID INT, AccountID INT, TransactionDate TIMESTAMP, Amount DECIMAL(19,4), "
                        "TransactionType STRING, BranchID INT",
}
BRONZE_COLUMNS = {
    "branch": ["branch_id", "branch_name", "branch_location"],
    "account": ["account_id", "customer_id", "account_type", "balance", "date_opened", "status"],
    "customer": ["customer_id", "customer_name", "address", "city_id", "age", "gender", "email"],
    "transaction_db": ["transaction_id", "account_id", "transaction_date", "amount", "transaction_type", "branch_id"],
}
BRONZE_COLUMNS["transaction_csv"] = BRONZE_COLUMNS["transaction_excel"] = BRONZE_COLUMNS["transaction_db"]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")
    session = (SparkSession.builder.master("local[2]").appName("kestrel-dq-tests")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
               .getOrCreate())
    yield session
    session.stop()


def ts(day, hour=9):
    return datetime(2024, 1, day, hour, 0, 0)


def clean_rows():
    gold = {
        "dim_branch": [(1, "Kestrel Harbour", "1 Quay St"), (2, "Kestrel Ridge", "2 Hill Rd")],
        "dim_customer": [(1, "Customer A", "10 Elm", "Northvale", "Westshire", 30, "female", "a@example.test"),
                         (2, "Customer B", "11 Elm", "Northvale", "Westshire", 41, "male", "b@example.test"),
                         (3, "Customer C", "12 Elm", None, None, 52, "male", "c@example.test")],
        "dim_account": [(1, 1, "saving", Decimal("1500000.0000"), datetime(2020, 5, 1).date(), "active"),
                        (2, 2, "checking", Decimal("500000.0000"), datetime(2020, 6, 1).date(), "active"),
                        (3, 3, "saving", Decimal("750000.0000"), datetime(2021, 1, 1).date(), "terminated")],
        "fact_transaction": [(1, 1, ts(1), Decimal("100000.0000"), "Deposit", 1),
                             (2, 2, ts(2), Decimal("5000.0000"), "Withdrawal", 2),
                             (3, 3, ts(3), Decimal("20000.0000"), "Transfer", 1),
                             (4, 1, ts(4), Decimal("3000.0000"), "Payment", 2),
                             (5, 2, ts(5), Decimal("1000.0000"), "Deposit", 1)],
    }
    bronze = {
        "branch": [("1", "Kestrel Harbour", "1 Quay St"), ("2", "Kestrel Ridge", "2 Hill Rd")],
        "customer": [(str(i), f"Customer {c}", "x", "1", "30", "female", "x@example.test") for i, c in ((1, "A"), (2, "B"), (3, "C"))],
        "account": [("1", "1", "saving", "1500000", "2020-05-01 09:00:00", "active"),
                    ("2", "2", "checking", "500000", "2020-06-01 10:00:00", "active"),
                    ("3", "3", "saving", "750000", "2021-01-01 10:00:00", "terminated")],
        # ids 1-3 in the db, 3-4 in Excel (3 overlaps), 4-5 in CSV (4 overlaps): 6 rows -> 5 distinct
        "transaction_db": [("1", "1", "2024-01-01 09:00:00", "100000", "Deposit", "1"),
                           ("2", "2", "2024-01-02 09:00:00", "5000", "Withdrawal", "2"),
                           ("3", "3", "2024-01-03 09:00:00", "20000", "Transfer", "1")],
        "transaction_excel": [("3", "3", "2024-01-03 09:00:00", "20000", "Transfer", "1"),
                              ("4", "1", "2024-01-04 09:00:00", "3000", "Payment", "2")],
        "transaction_csv": [(" 4", "1", "04-01-2024 09:00:00", "3000", "Payment", "2"),
                            ("5", "2", "05-01-2024 09:00:00", "1000", "Deposit", "1")],
    }
    return gold, bronze


def frames(spark, gold_rows, bronze_rows):
    gold = {t: spark.createDataFrame(rows, GOLD_SCHEMAS[t]) for t, rows in gold_rows.items()}
    bronze = {t: spark.createDataFrame(rows, T.StructType([T.StructField(c, T.StringType()) for c in BRONZE_COLUMNS[t]]))
              for t, rows in bronze_rows.items()}
    return gold, bronze


def by_name(results):
    return {r["check_name"]: r for r in results}


def test_passing_fixture_all_checks_pass(spark):
    results = by_name(checks.evaluate(*frames(spark, *clean_rows())))
    assert len(results) == 20
    assert {n: r["status"] for n, r in results.items() if r["status"] != "PASS"} == {}
    fact = results["row_accounting_fact_transaction"]["details"]
    assert fact["union_rows"] == 7 and fact["expected_gold_rows"] == 5 and fact["gold_rows"] == 5
    assert fact["cross_source_duplicates"] == 2 and fact["within_source_duplicates"] == 0
    assert fact["sources"]["transaction_csv"] == {"rows": 2, "distinct_keys": 2, "unparseable_keys": 0}


def test_failing_fixture_flags_every_defect(spark):
    gold, bronze = clean_rows()
    gold["fact_transaction"] += [
        (1, 1, ts(1), Decimal("100000.0000"), "Deposit", 1),         # duplicate PK
        (6, 99, ts(6), Decimal("1.0000"), "deposit", 7),            # orphan account + branch, case-variant type
        (7, None, ts(7), Decimal("1.0000"), None, None),            # NULL FKs, NULL type
        (None, 1, ts(8), Decimal("1.0000"), "Payment", 1),          # NULL PK
    ]
    gold["dim_account"][1] = (2, 2, "checking", Decimal("500000.0000"), datetime(2020, 6, 1).date(), "Active")
    gold["dim_account"].append((4, 42, "saving", Decimal("1.0000"), None, "closed"))  # orphan customer, bad status
    gold["dim_branch"] = gold["dim_branch"][:1] + [(2, "Kestrel Ridge", "2 Hill Rd"), (2, "Dup", "dup")]
    gold["dim_customer"] = gold["dim_customer"][:2]                                     # customer 3 missing
    results = by_name(checks.evaluate(*frames(spark, gold, bronze)))

    statuses = {n: r["status"] for n, r in results.items()}
    assert statuses == {
        "pk_unique_dim_branch": "FAIL", "pk_unique_dim_account": "PASS", "pk_unique_dim_customer": "PASS",
        "pk_unique_fact_transaction": "FAIL",
        "not_null_dim_branch_BranchID": "PASS", "not_null_dim_account_AccountID": "PASS",
        "not_null_dim_customer_CustomerID": "PASS", "not_null_fact_transaction_TransactionID": "FAIL",
        "not_null_fact_transaction_AccountID": "WARN", "not_null_fact_transaction_BranchID": "WARN",
        "not_null_dim_account_CustomerID": "PASS",
        "fk_fact_transaction_AccountID_dim_account": "FAIL", "fk_fact_transaction_BranchID_dim_branch": "FAIL",
        "fk_dim_account_CustomerID_dim_customer": "FAIL",
        "domain_fact_transaction_TransactionType": "FAIL", "domain_dim_account_Status": "FAIL",
        "row_accounting_dim_branch": "FAIL", "row_accounting_dim_account": "FAIL",
        "row_accounting_dim_customer": "FAIL", "row_accounting_fact_transaction": "FAIL",
    }
    assert results["pk_unique_fact_transaction"]["failing_rows"] == 2
    assert results["pk_unique_fact_transaction"]["details"]["sample_keys"] == [1]
    assert results["pk_unique_dim_branch"]["details"]["sample_keys"] == [2]
    fk_acct = results["fk_fact_transaction_AccountID_dim_account"]
    assert fk_acct["failing_rows"] == 1 and fk_acct["details"]["orphan_values"] == [99]
    assert fk_acct["details"]["orphan_row_keys"] == [6]
    assert results["fk_dim_account_CustomerID_dim_customer"]["details"]["orphan_values"] == [3, 42]
    domain = results["domain_fact_transaction_TransactionType"]["details"]
    assert domain["invalid_values"] == ["deposit"] and domain["null_rows"] == 1
    assert results["domain_dim_account_Status"]["details"]["invalid_values"] == ["Active", "closed"]
    assert results["row_accounting_dim_customer"]["details"]["missing_keys"] == [3]
    assert results["row_accounting_dim_account"]["details"]["extra_keys"] == [4]
    assert results["row_accounting_dim_branch"]["details"]["gold_rows"] == 3
    fact = results["row_accounting_fact_transaction"]["details"]
    assert fact["extra_keys"] == [6, 7] and fact["missing_in_gold"] == 0


def test_fact_accounting_warns_when_gap_is_fk_rejections(spark):
    gold, bronze = clean_rows()
    bronze["transaction_csv"].append(("6", "77", "06-01-2024 09:00:00", "1", "Deposit", "1"))  # unknown account
    results = by_name(checks.evaluate(*frames(spark, gold, bronze)))
    fact = results["row_accounting_fact_transaction"]
    assert fact["status"] == "WARN" and fact["details"]["fk_rejected_keys"] == [6]
    assert fact["details"]["unexplained_missing"] == 0

    gold["fact_transaction"] = gold["fact_transaction"][:-1]  # drop id 5, which has valid keys
    fact = by_name(checks.evaluate(*frames(spark, gold, bronze)))["row_accounting_fact_transaction"]
    assert fact["status"] == "FAIL" and fact["details"]["unexplained_missing_keys"] == [5]


def test_fact_accounting_judges_the_kept_copy_and_allows_null_refs(spark):
    gold, bronze = clean_rows()
    bronze["transaction_csv"] += [("2", "77", "02-01-2024 09:00:00", "5000", "Withdrawal", "2"),  # orphan later dup
                                  ("6", None, "06-01-2024 09:00:00", "1", "Deposit", "1")]      # NULL account is loadable
    gold["fact_transaction"] = [r for r in gold["fact_transaction"] if r[0] != 2]
    fact = by_name(checks.evaluate(*frames(spark, gold, bronze)))["row_accounting_fact_transaction"]
    assert fact["status"] == "FAIL" and fact["details"]["unexplained_missing_keys"] == [2, 6]

    gold, bronze = clean_rows()
    bronze["transaction_db"].append(("7", "77", "2024-01-07 09:00:00", "1", "Deposit", "1"))   # kept copy is orphan
    bronze["transaction_csv"].append(("7", "1", "07-01-2024 09:00:00", "1", "Deposit", "1"))
    fact = by_name(checks.evaluate(*frames(spark, gold, bronze)))["row_accounting_fact_transaction"]
    assert fact["status"] == "WARN" and fact["details"]["fk_rejected_keys"] == [7]


def test_fact_accounting_mirrors_loader_parsing_and_rejects(spark):
    gold, bronze = clean_rows()
    bronze["transaction_csv"] += [
        ("42.0", "1", "06-01-2024 09:00:00", "1", "Deposit", "1"),   # whole-number decimal text: loaded
        ("43", "1", "not a date", "1", "Deposit", "1"),               # every copy fails parsing
        ("44", "1", "99-99-2024 09:00:00", "1", "Deposit", "1"),
        ("44", "1", "07-01-2024 09:00:00", "1", "Deposit", "77"),     # first usable copy has an orphan branch
    ]
    fact = by_name(checks.evaluate(*frames(spark, gold, bronze)))["row_accounting_fact_transaction"]
    assert fact["status"] == "FAIL"
    assert fact["details"]["unexplained_missing_keys"] == [42]
    assert fact["details"]["other_rejected_keys"] == [43]
    assert fact["details"]["fk_rejected_keys"] == [44]


def test_row_accounting_counts_duplicate_gold_rows(spark):
    gold, bronze = clean_rows()
    gold["fact_transaction"].append(gold["fact_transaction"][0])
    gold["dim_branch"].append(gold["dim_branch"][0])
    results = by_name(checks.evaluate(*frames(spark, gold, bronze)))
    for name in ("row_accounting_fact_transaction", "row_accounting_dim_branch"):
        assert results[name]["status"] == "FAIL" and results[name]["failing_rows"] == 1
        assert results[name]["details"]["duplicate_or_null_key_rows"] == 1


def test_bronze_append_history_and_bad_keys_do_not_inflate_expected(spark):
    gold, bronze = clean_rows()
    bronze["transaction_csv"] += bronze["transaction_csv"] + [("n/a", "1", "x", "1", "Deposit", "1")]
    bronze["branch"] += bronze["branch"]
    results = by_name(checks.evaluate(*frames(spark, gold, bronze)))
    fact = results["row_accounting_fact_transaction"]
    assert fact["status"] == "PASS"
    assert fact["details"]["within_source_duplicates"] == 2
    assert fact["details"]["sources"]["transaction_csv"]["unparseable_keys"] == 1
    assert results["row_accounting_dim_branch"]["status"] == "PASS"
    assert results["row_accounting_dim_branch"]["details"]["bronze_rows"] == 4


def test_row_accounting_reads_only_latest_bronze_batch(spark):
    gold, bronze = clean_rows()
    old = {"branch": [("99", "Old Branch", "Nowhere")],
           "transaction_csv": [("98", "1", "01-01-2023 09:00:00", "1", "Deposit", "1")]}
    gold_df, bronze_df = frames(spark, gold, bronze)
    _, old_df = frames(spark, {}, old)
    for name, df in bronze_df.items():
        df = df.withColumn("_ingested_at", F.lit("2026-12-08 10:00:00").cast("timestamp"))
        if name in old_df:
            df = df.unionByName(old_df[name].withColumn("_ingested_at", F.lit("2026-12-01 10:00:00").cast("timestamp")))
        bronze_df[name] = df
    results = by_name(checks.evaluate(gold_df, bronze_df))
    assert results["row_accounting_dim_branch"]["status"] == "PASS"
    assert results["row_accounting_fact_transaction"]["status"] == "PASS"


def test_missing_tables_fail(spark):
    gold, bronze = frames(spark, *clean_rows())
    gold["dim_branch"] = None
    del bronze["transaction_excel"]
    results = by_name(checks.evaluate(gold, bronze))
    assert results["pk_unique_dim_branch"]["status"] == "FAIL"
    assert results["fk_fact_transaction_BranchID_dim_branch"]["details"]["missing_tables"] == ["gold.dim_branch"]
    assert results["row_accounting_fact_transaction"]["details"]["missing_tables"] == ["bronze.transaction_excel"]
    assert results["pk_unique_dim_account"]["status"] == "PASS"


def test_fact_accounting_falls_back_to_bronze_keys_without_gold_dims(spark):
    gold, bronze = frames(spark, *clean_rows())
    gold["dim_account"] = gold["dim_branch"] = None
    assert by_name(checks.evaluate(gold, bronze))["row_accounting_fact_transaction"]["status"] == "PASS"
    del bronze["account"]
    fact = by_name(checks.evaluate(gold, bronze))["row_accounting_fact_transaction"]
    assert fact["details"]["missing_tables"] == ["gold.dim_account or bronze.account"]


def save(spark, schema, gold, bronze):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for name, df in {**gold, **bronze}.items():
        df.write.mode("overwrite").saveAsTable(f"{schema}.{name}")


def test_run_writes_dq_results_and_returns_json(spark, monkeypatch):
    gold, bronze = frames(spark, *clean_rows())
    save(spark, "spark_catalog.kdqt_gold", gold, {})
    save(spark, "spark_catalog.kdqt_bronze", {}, bronze)
    out = checks.run(spark, "kdqt_", catalog="spark_catalog")
    assert out["overall_status"] == "PASS" and out["summary"] == {"PASS": 20, "WARN": 0, "FAIL": 0}
    assert out["results_table"] == "spark_catalog.kdqt_recon.dq_results"
    json.dumps(out)

    spark.sql("INSERT INTO spark_catalog.kdqt_gold.fact_transaction VALUES (1, 1, NULL, 1, 'Deposit', 1)")
    monkeypatch.setenv("KESTREL_CATALOG", "spark_catalog")  # how run_pipeline passes --catalog to stages
    out = checks.run(spark, "kdqt_")
    assert out["overall_status"] == "FAIL" and out["summary"]["FAIL"] == 2

    res = spark.table(out["results_table"])
    assert res.columns == ["check_name", "table", "status", "failing_rows", "details", "run_ts"]
    assert res.count() == 40 and res.select("run_ts").distinct().count() == 2
    row = res.where("status = 'FAIL' AND check_name = 'pk_unique_fact_transaction'").first()
    assert row["table"] == "fact_transaction" and row["failing_rows"] == 2
    assert json.loads(row["details"])["sample_keys"] == [1]


def test_run_rejects_unknown_schema_override(spark):
    with pytest.raises(ValueError, match="recn"):
        checks.run(spark, "kdqt_", catalog="spark_catalog", schemas={"recn": "spark_catalog.kdqt_scratch"})


def test_entrypoint_with_schema_overrides(spark, capsys):
    import importlib.util

    gold, bronze = frames(spark, *clean_rows())
    save(spark, "spark_catalog.kdqt_scr", gold, bronze)
    spec = importlib.util.spec_from_file_location("dq_entry", os.path.join(ROOT, "entrypoints", "dq.py"))
    entry = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(entry)
    args = ["--catalog", "spark_catalog"] + [f"--schema={layer}=spark_catalog.kdqt_scr" for layer in ("bronze", "gold", "recon")]
    out = entry.main(args)
    assert out["overall_status"] == "PASS"
    assert json.loads(capsys.readouterr().out)["results_table"] == "spark_catalog.kdqt_scr.dq_results"
    with pytest.raises(SystemExit):
        entry.main(args + ["--expect-fail"])

    spark.sql("INSERT INTO spark_catalog.kdqt_scr.dim_account VALUES (9, 99, 'saving', 1, NULL, 'active')")
    with pytest.raises(SystemExit):
        entry.main(args + ["--fail-on-fail"])
    assert entry.main(args + ["--expect-fail"])["overall_status"] == "FAIL"


SEED_DIR = os.environ.get("KESTREL_DQ_SEED_DIR")


@pytest.mark.skipif(not SEED_DIR, reason="set KESTREL_DQ_SEED_DIR to CSV extracts of sample.bak + transaction files")
def test_seed_scratch_real_extracts_clean_then_corrupt(spark):
    import importlib.util

    spec = importlib.util.spec_from_file_location("dq_seed", os.path.join(ROOT, "tests", "live", "dq_seed_scratch.py"))
    seed = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(seed)
    scratch = "spark_catalog.kdqt_real"
    schemas = {layer: scratch for layer in ("bronze", "gold", "recon")}

    seed.main(["--scratch", scratch, "--source-dir", SEED_DIR])
    clean = by_name(checks.run(spark, catalog="spark_catalog", schemas=schemas)["checks"])
    assert {n: r["status"] for n, r in clean.items() if r["status"] != "PASS"} == {"row_accounting_fact_transaction": "WARN"}
    fact = clean["row_accounting_fact_transaction"]["details"]
    assert (fact["union_rows"], fact["cross_source_duplicates"], fact["expected_gold_rows"], fact["gold_rows"]) == (29, 4, 25, 22)
    assert fact["fk_rejected_keys"] == [23, 24, 25]
    assert spark.table(f"{scratch}.dim_account").where("DateOpened IS NULL").count() == 0
    assert spark.table(f"{scratch}.fact_transaction").where("TransactionDate IS NULL").count() == 0
    assert spark.table(f"{scratch}.dim_account").where("AccountID = 1").first()["DateOpened"] == date(2020, 5, 1)
    dates = {r[0]: r[1] for r in spark.table(f"{scratch}.fact_transaction").where("TransactionID IN (1, 14, 16)")
             .selectExpr("TransactionID", "date_format(TransactionDate, 'yyyy-MM-dd HH:mm:ss.SSS')").collect()}
    assert dates == {1: "2022-01-01 09:10:00.000", 14: "2024-01-21 14:00:00.000", 16: "2024-01-22 09:00:00.000"}

    seed.main(["--scratch", scratch, "--mode", "corrupt"])
    bad = {n: r["status"] for n, r in by_name(checks.run(spark, catalog="spark_catalog", schemas=schemas)["checks"]).items()}
    assert {n for n, s in bad.items() if s == "FAIL"} == {
        "pk_unique_fact_transaction", "not_null_dim_account_AccountID", "fk_fact_transaction_AccountID_dim_account",
        "fk_dim_account_CustomerID_dim_customer", "domain_fact_transaction_TransactionType",
        "domain_dim_account_Status", "row_accounting_dim_account", "row_accounting_dim_customer",
        "row_accounting_fact_transaction"}
