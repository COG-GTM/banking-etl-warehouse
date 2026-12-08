"""Local tests for the sp_BalancePerCustomer port, checked against SQL Server 2022 oracle output."""
import json
import os
import sys
import time
from decimal import Decimal

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(os.path.dirname(HERE), "src"), HERE]

import balance_per_customer_fixture as fx  # noqa: E402
from kestrel_etl.procs import balance_per_customer as proc  # noqa: E402

SCHEMA = "kestrel_test_mba_4030_gold"
with open(os.path.join(HERE, "parity", "balance_per_customer_expected.json"), encoding="utf-8") as _h:
    EXPECTED = json.load(_h)


@pytest.fixture(scope="module")
def spark():
    session = fx.local_spark()
    fx.write_gold(session, SCHEMA, fx.gold_rows())
    yield session
    session.stop()


def _run(spark, name):
    return proc.run(spark, customer_name=name, catalog="spark_catalog", gold_schema=SCHEMA)


@pytest.mark.parametrize("case", EXPECTED["params"], ids=lambda c: repr(c["param"])[:40])
def test_run_matches_sqlserver(spark, case):
    assert fx.canonical_rows(_run(spark, case["param"]).collect()) == sorted(case["rows"])


def test_oracle_covers_case_variants_and_partial_matches():
    hits = {c["param"]: len(c["rows"]) for c in EXPECTED["params"]}
    assert hits["Kestrel Tester"] == hits["kestrel tester"] > 0
    assert hits["estrel T"] >= hits["Kestrel Tester"] and hits["KESTREL"] > hits["Kestrel Tester"]
    assert hits[None] == 0 and hits["zzz"] == 0


def test_report_matches_sqlserver(spark):
    counts = proc.materialise(spark, catalog="spark_catalog", gold_schema=SCHEMA, create_function=False)
    report = spark.table(f"{SCHEMA}.{proc.REPORT_TABLE}")
    assert report.columns == ["ParamCustomerName", *proc.OUTPUT_COLUMNS]
    assert counts[proc.REPORT_TABLE] == len(EXPECTED["report"])
    assert fx.canonical_rows(report.collect()) == sorted(EXPECTED["report"])


def test_output_schema(spark):
    df = _run(spark, "Kestrel")
    assert tuple(df.columns) == proc.OUTPUT_COLUMNS
    types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    assert types == {"CustomerName": "string", "AccountType": "string",
                     "InitialBalance": "decimal(19,4)", "CurrentBalance": "decimal(19,4)"}


def test_balance_arithmetic(spark):
    rows = {(r.AccountType, r.InitialBalance): r.CurrentBalance
            for r in _run(spark, "Wren Holloway").collect()}
    assert rows[("saving", Decimal("1500000.0000"))] == Decimal("1600000.0000")
    assert rows[("checking", Decimal("2500.1234"))] == Decimal("2600.1232")


def test_many_percent_parameter_is_fast(spark):
    start = time.monotonic()
    assert _run(spark, "%a" * 50).count() == 0
    assert _run(spark, "%" * 100).count() > 0
    assert time.monotonic() - start < 60


@pytest.mark.parametrize("left,right,equal", [
    ("'active'", "'ACTIVE  '", True), ("'active'", "' active'", False),
    ("'active'", "'actíve'", False), ("'Æ'", "'æ'", True), ("'a'", "'Ä'", False),
])
def test_collation_equality(spark, left, right, equal):
    assert spark.sql(f"SELECT {proc.equals_ci_sql(left, right)}").first()[0] is equal


def test_function_ddl_shape():
    ddl = proc.function_ddl("migration_demo", "kestrel_fs_1796750899_gold")
    assert ddl.startswith("CREATE OR REPLACE FUNCTION `migration_demo`.`kestrel_fs_1796750899_gold`."
                          "`sp_balance_per_customer`(customer_name STRING)")
    assert "RETURNS TABLE (CustomerName STRING, AccountType STRING, InitialBalance DECIMAL(19,4), " \
           "CurrentBalance DECIMAL(19,4))" in ddl
    assert "sp_balance_per_customer.customer_name" in ddl and ":customer_name" not in ddl


def test_function_body_runs_as_plain_sql(spark):
    body = proc.function_ddl("spark_catalog", SCHEMA).split("\nRETURN ", 1)[1]
    query = body.replace("sp_balance_per_customer.customer_name", "'kestrel tester'")
    expected = next(c["rows"] for c in EXPECTED["params"] if c["param"] == "kestrel tester")
    assert fx.canonical_rows(spark.sql(query).collect()) == sorted(expected)


def test_ranks_table_shape():
    assert len(proc._RANKS) == 255
    assert proc._RANKS[ord("a") - 1] == proc._RANKS[ord("A") - 1]
    assert proc._RANKS[ord("a") - 1] != proc._RANKS[0xE4 - 1]
