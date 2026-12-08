import datetime
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "src"))
sys.path.insert(0, HERE)


from daily_transaction_fixture import canonical, fact_frame, load_oracle  # noqa: E402
from kestrel_etl import config  # noqa: E402
from kestrel_etl.procs import daily_transaction  # noqa: E402

ORACLE = load_oracle()
CASES = [(s["name"], c) for s in ORACLE["scenarios"] for c in s["cases"]]


@pytest.fixture(scope="module")
def gold(spark):
    """One local schema per oracle scenario, each with the exact FactTransaction rows SQL Server held."""
    schemas = {}
    for i, scenario in enumerate(ORACLE["scenarios"]):
        schema = f"kestrel_dt_gold_{i}"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        fact_frame(spark, scenario["fact_transaction"]).write.format("delta").mode("overwrite") \
            .saveAsTable(f"{schema}.fact_transaction")
        schemas[scenario["name"]] = schema
    return schemas


@pytest.mark.parametrize("scenario,case", CASES, ids=[f"{s}-{c['name']}" for s, c in CASES])
def test_run_matches_sql_server(spark, gold, scenario, case):
    df = daily_transaction.run(spark, start_date=case["start_date"], end_date=case["end_date"],
                               gold_schema=gold[scenario], register_function=False)
    assert canonical(df.collect()) == case["rows"]


@pytest.mark.parametrize("scenario,case", CASES, ids=[f"{s}-{c['name']}" for s, c in CASES])
def test_function_body_matches_sql_server(spark, gold, scenario, case):
    query = daily_transaction.function_query(
        gold[scenario], f"DATE'{case['oracle_start_date']}'", f"DATE'{case['oracle_end_date']}'")
    assert canonical(spark.sql(query).collect()) == case["rows"]


def test_report_table_is_full_range(spark, gold):
    for scenario in ORACLE["scenarios"]:
        schema = gold[scenario["name"]]
        daily_transaction.run(spark, start_date="2022-01-11", end_date="2022-01-11",
                              gold_schema=schema, register_function=False)
        full = next(c for c in scenario["cases"] if c["name"] == "defaults_full_range")
        rpt = spark.table(f"{schema}.{daily_transaction.REPORT_TABLE}").orderBy("Date").collect()
        assert canonical(rpt) == full["rows"]


@pytest.mark.parametrize("tz", ["America/Chicago", "Asia/Kolkata"])
def test_non_utc_session_matches_sql_server(spark, gold, tz):
    spark.conf.set("spark.sql.session.timeZone", tz)
    try:
        for scenario, case in CASES:
            df = daily_transaction.run(spark, start_date=case["start_date"], end_date=case["end_date"],
                                       gold_schema=gold[scenario], register_function=False)
            assert canonical(df.collect()) == case["rows"], (tz, scenario, case["name"])
            query = daily_transaction.function_query(
                gold[scenario], f"DATE'{case['oracle_start_date']}'", f"DATE'{case['oracle_end_date']}'")
            assert canonical(spark.sql(query).collect()) == case["rows"], (tz, scenario, case["name"])
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


def test_result_schema_matches_contract(spark, gold):
    df = daily_transaction.run(spark, gold_schema=gold["transaction_db"], register_function=False)
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("Date", "date"), ("TotalTransactions", "int"), ("TotalAmount", "decimal(19,4)")]
    assert tuple(df.columns) == daily_transaction.RESULT_COLUMNS


def test_accepts_date_objects_and_single_default(spark, gold):
    schema = gold["transaction_db"]
    by_date = daily_transaction.run(spark, start_date=datetime.date(2022, 2, 21), gold_schema=schema,
                                    register_function=False)
    assert canonical(by_date.collect()) == [
        ["2022-02-21", 3, "350000.0000"], ["2022-03-05", 1, "5000000.0000"],
        ["2022-03-15", 1, "300000.0000"], ["2022-03-24", 1, "2000000.0000"]]
    with pytest.raises(ValueError):
        daily_transaction.run(spark, start_date="2022-13-01", end_date="2022-12-31", gold_schema=schema,
                              register_function=False)


def test_empty_fact_returns_no_rows(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS kestrel_dt_empty")
    fact_frame(spark, []).write.format("delta").mode("overwrite").saveAsTable("kestrel_dt_empty.fact_transaction")
    assert daily_transaction.run(spark, gold_schema="kestrel_dt_empty", register_function=False).collect() == []
    assert spark.table(f"kestrel_dt_empty.{daily_transaction.REPORT_TABLE}").count() == 0


@pytest.mark.parametrize("qualify", [False, True])
def test_local_spark_catalog_skips_uc_function(spark, gold, qualify):
    schema = gold["transaction_db"]
    if qualify:
        schema = f"{spark.catalog.currentCatalog()}.{schema}"
    rows = daily_transaction.run(spark, gold_schema=schema).collect()
    assert rows == daily_transaction.run(spark, gold_schema=schema, register_function=False).collect()
    assert not spark.catalog.functionExists(f"{gold['transaction_db']}.{daily_transaction.PROC_NAME}")


def test_default_gold_schema_and_function_ddl():
    gold = config.schema("gold", "kestrel_fs_1796750899_", catalog="migration_demo")
    assert gold == "migration_demo.kestrel_fs_1796750899_gold"
    ddl = daily_transaction.function_ddl(gold)
    assert ddl.startswith(
        "CREATE OR REPLACE FUNCTION migration_demo.kestrel_fs_1796750899_gold.sp_daily_transaction"
        "(start_date DATE, end_date DATE)\nRETURNS TABLE (`Date` DATE, TotalTransactions INT, TotalAmount DECIMAL(19,4))")
    assert "FROM migration_demo.kestrel_fs_1796750899_gold.fact_transaction" in ddl
    assert "BETWEEN sp_daily_transaction.start_date AND sp_daily_transaction.end_date" in ddl
