"""Local tests for the sp_BalancePerCustomer port, checked against SQL Server 2022 oracle output."""
import json
import os
import time
from decimal import Decimal

import pytest

import balance_per_customer_fixture as fx
from kestrel_etl.procs import balance_per_customer as proc
from parity.balance_per_customer_sqlserver import checksum

HERE = os.path.dirname(os.path.abspath(__file__))
GOLD = "spark_catalog.kestrel_test_mba_4030_gold"
ORACLE_GOLD = "spark_catalog.kestrel_test_mba_4030_oracle_gold"
with open(os.path.join(HERE, "parity", "balance_per_customer_expected.json"), encoding="utf-8") as _h:
    EXPECTED = json.load(_h)
with open(os.path.join(os.path.dirname(os.path.dirname(HERE)), "recon", "oracle", "output",
                       "sp_BalancePerCustomer.json"), encoding="utf-8") as _h:
    RECON_ORACLE = json.load(_h)


@pytest.fixture(scope="module")
def gold(spark):
    fx.write_gold(spark, GOLD, fx.edge_tables())
    return GOLD


def _run(spark, name, gold_schema=GOLD):
    return proc.run(spark, customer_name=name, gold_schema=gold_schema, materialise_outputs=False)


@pytest.mark.parametrize("case", EXPECTED["params"], ids=lambda c: repr(c["param"])[:40])
def test_run_matches_sqlserver(spark, gold, case):
    assert fx.canonical_rows(_run(spark, case["param"]).collect()) == sorted(case["rows"])


def test_oracle_covers_case_variants_and_partial_matches():
    hits = {c["param"]: len(c["rows"]) for c in EXPECTED["params"]}
    assert hits["Kestrel Tester"] == hits["kestrel tester"] == hits["Ｋestrel Tester"] > 0
    assert hits["estrel T"] >= hits["Kestrel Tester"] and hits["KESTREL"] > hits["Kestrel Tester"]
    assert hits[None] == 0 and hits["zzz"] == 0


def test_report_matches_sqlserver(spark, gold):
    assert proc.run(spark, gold_schema=GOLD).count() == 0  # pipeline call: NULL lookup, local: no UC function
    report = spark.table(f"{GOLD}.{proc.REPORT_TABLE}")
    assert report.columns == ["ParamCustomerName", *proc.OUTPUT_COLUMNS]
    assert fx.canonical_rows(report.collect()) == sorted(EXPECTED["report"])


def test_report_matches_recon_oracle(spark):
    fx.write_gold(spark, ORACLE_GOLD, fx.oracle_tables())
    counts = proc.materialise(spark, gold_schema=ORACLE_GOLD, register_function=False)
    rows = spark.table(f"{ORACLE_GOLD}.{proc.REPORT_TABLE}").collect()
    assert counts[proc.REPORT_TABLE] == RECON_ORACLE["row_count"]
    assert checksum([r[1:] for r in rows]) == RECON_ORACLE["table_checksum"]
    for call in RECON_ORACLE["calls"]:
        got = _run(spark, call["parameters"]["customer_name"], ORACLE_GOLD).collect()
        assert checksum(got) == call["table_checksum"], call["parameters"]


def test_output_schema(spark, gold):
    df = _run(spark, "Kestrel")
    assert tuple(df.columns) == proc.OUTPUT_COLUMNS
    types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    assert types == {"CustomerName": "string", "AccountType": "string",
                     "InitialBalance": "decimal(19,4)", "CurrentBalance": "decimal(19,4)"}


def test_balance_arithmetic(spark, gold):
    rows = {(r.AccountType, r.InitialBalance): r.CurrentBalance for r in _run(spark, "Wren Holloway").collect()}
    assert rows[("saving", Decimal("1500000.0000"))] == Decimal("1600000.0000")
    assert rows[("checking", Decimal("2500.1234"))] == Decimal("2600.1232")


def test_many_percent_parameter_is_fast(spark, gold):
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


@pytest.mark.parametrize("text,converted", [("Ｋestrel", "Kestrel"), ("łódź", "lódz"), ("中", "?"),
                                            ("K😀x", "K??x"), ("Œuvre€", "Œuvre€"), (None, None)])
def test_varchar_conversion(spark, text, converted):
    """Values observed from SQL Server 2022: CAST(N'...' AS VARCHAR(20))."""
    assert spark.sql(f"SELECT {proc.varchar_sql(':t')}", args={"t": text}).first()[0] == converted


def test_gold_schema_resolution(monkeypatch):
    monkeypatch.setenv("KESTREL_CATALOG", "migration_demo")
    assert proc.gold_schema_name("kestrel_fs_1796750899_") == "`migration_demo`.`kestrel_fs_1796750899_gold`"
    assert proc.gold_schema_name(catalog="other_cat", gold_schema="s1") == "`other_cat`.`s1`"
    assert proc.gold_schema_name("2026_") == "`migration_demo`.`2026_gold`"  # config.schema accepts digit prefixes
    assert proc.gold_schema_name(gold_schema="`c`.`s`") == "`c`.`s`"
    for bad in ("a`b", "x.y.z", "cat.sch` WHERE 1=1", "cat.", "a-b"):
        with pytest.raises(ValueError):
            proc.gold_schema_name(gold_schema=bad)


def test_function_ddl_shape():
    ddl = proc.function_ddl("migration_demo.kestrel_fs_1796750899_gold")
    assert ddl.startswith("CREATE OR REPLACE FUNCTION migration_demo.kestrel_fs_1796750899_gold."
                          "sp_balance_per_customer(customer_name STRING)")
    assert "RETURNS TABLE (CustomerName STRING, AccountType STRING, InitialBalance DECIMAL(19,4), " \
           "CurrentBalance DECIMAL(19,4))" in ddl
    assert "sp_balance_per_customer.customer_name" in ddl and ":customer_name" not in ddl


def test_function_body_runs_as_plain_sql(spark, gold):
    body = proc.function_ddl(GOLD).split("\nRETURN ", 1)[1]
    query = body.replace("sp_balance_per_customer.customer_name", "'kestrel tester'")
    expected = next(c["rows"] for c in EXPECTED["params"] if c["param"] == "kestrel tester")
    assert fx.canonical_rows(spark.sql(query).collect()) == sorted(expected)


def test_ranks_table_shape():
    assert len(proc._RANKS) == 255
    assert proc._RANKS[ord("a") - 1] == proc._RANKS[ord("A") - 1]
    assert proc._RANKS[ord("a") - 1] != proc._RANKS[0xE4 - 1]


def test_pipeline_stage_materialises_report_locally(spark, monkeypatch):
    import run_pipeline

    prefix = "kestrel_test_mba_4030_pipe_"
    fx.write_gold(spark, f"spark_catalog.{prefix}gold", fx.edge_tables())
    summary = run_pipeline.main(["--prefix", prefix, "--stages", "balance_per_customer", "--strict"], spark=spark)
    assert summary["status"] == "succeeded" and summary["stages"][0]["status"] == "ok", summary["stages"]
    report = spark.table(f"spark_catalog.{prefix}gold.{proc.REPORT_TABLE}").collect()
    assert fx.canonical_rows(report) == sorted(EXPECTED["report"])


def test_non_1252_gold_names_compare_as_varchar(spark):
    """U+0191 is not in code page 1252; SQL Server would store its best fit (U+0192), so both spellings match."""
    name = "'\u0191lorin Kestrel'"
    for param in ("ƒlorin", "Ƒlorin", "ƑLORIN K"):
        assert spark.sql(f"SELECT {proc.like_sql(name, ':p')}", args={"p": param}).first()[0] is True


@pytest.mark.parametrize("expr", ["CAST(922337203685477.5808 AS DECIMAL(19,4))",
                                  "CAST(-922337203685477.5809 AS DECIMAL(19,4))"])
def test_money_overflow_raises(spark, expr):
    with pytest.raises(Exception, match="Arithmetic overflow"):
        spark.sql(f"SELECT {proc._money(expr)}").collect()
    for limit in (proc.MONEY_MAX, proc.MONEY_MIN):  # both MONEY bounds are valid
        assert str(spark.sql(f"SELECT {proc._money(f'CAST({limit} AS DECIMAL(19,4))')}").first()[0]) == limit


def test_digit_leading_schema_works(spark):
    gold = "spark_catalog.2026_kestrel_test_mba_4030_gold"
    fx.write_gold(spark, "`spark_catalog`.`2026_kestrel_test_mba_4030_gold`", fx.edge_tables())
    assert proc.materialise(spark, gold_schema=gold)[proc.REPORT_TABLE] == len(EXPECTED["report"])
