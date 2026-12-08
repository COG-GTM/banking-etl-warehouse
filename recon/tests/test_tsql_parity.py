"""SQL Server HASHBYTES('SHA2_256') canonical hash == Python reference == Spark, on real SQL Server 2022 types."""
import pytest
from tricky_values import EXPECTED, ROWS, SPEC

import tsql
from kestrel_etl.recon import canonical, hashing

DDL = "id INT, amount MONEY, ts DATETIME, d DATE, s NVARCHAR(200)"


@pytest.fixture()
def tricky(mssql):
    cur = mssql.cursor()
    cur.execute(f"IF OBJECT_ID('tempdb..#tricky') IS NOT NULL DROP TABLE #tricky; CREATE TABLE #tricky ({DDL})")
    cur.executemany("INSERT INTO #tricky VALUES (%d, %s, %s, %s, %s)", ROWS)
    return mssql


def test_tsql_canonical_row_strings(tricky):
    cur = tricky.cursor()
    cur.execute(tsql.canonical_select("#tricky", SPEC))
    got = {int(r[1].split("|")[0]): r[0] for r in cur.fetchall()}
    assert got == EXPECTED


def test_tsql_matches_python_and_spark(tricky, spark):
    t = tsql.tsql_metrics(tricky, SPEC, source="#tricky")
    p = canonical.table_metrics(ROWS, SPEC)
    s = hashing.table_metrics(spark.createDataFrame(ROWS, "id INT, amount DECIMAL(19,4), ts TIMESTAMP, d DATE, s STRING"),
                              SPEC)
    for field in ("row_count", "checksum", "columns"):
        assert t[field] == p[field] == s[field], field
    assert t["rows"] == p["rows"]
    assert s["row_hashes"] == {(k if SPEC.key else canonical.sha256_hex(k)): canonical.sha256_hex(v)
                               for k, v in p["rows"].items()}


def test_tsql_datetime2_truncates_not_rounds(mssql):
    cur = mssql.cursor()
    cur.execute("SELECT " + tsql.canonical_expr("v", "TIMESTAMP") +
                " FROM (VALUES (CAST('2024-01-31 23:59:59.9999999' AS DATETIME2(7)))) x(v)")
    assert cur.fetchone()[0] == canonical.canon("2024-01-31 23:59:59.9999999", "TIMESTAMP") == "2024-01-31 23:59:59.999"
    cur.execute("SELECT " + tsql.canonical_expr("v", "TIMESTAMP") +
                " FROM (VALUES (CAST('2024-01-31 23:59:59' AS DATETIME2(0)))) x(v)")
    assert cur.fetchone()[0] == "2024-01-31 23:59:59.000"


def test_tsql_empty_table_checksum(mssql):
    cur = mssql.cursor()
    cur.execute(f"IF OBJECT_ID('tempdb..#empty') IS NOT NULL DROP TABLE #empty; CREATE TABLE #empty ({DDL})")
    assert tsql.tsql_metrics(mssql, SPEC, source="#empty")["checksum"] == canonical.aggregate([])


def test_tsql_datetime_rounding_is_hashed_as_stored(mssql):
    """DATETIME stores .000/.003/.007; the hash uses the stored value, so .002 -> .003 and .005 -> .007."""
    cur = mssql.cursor()
    cur.execute("SELECT " + ", ".join(tsql.canonical_expr(c, "TIMESTAMP") for c in ("a", "b")) +
                " FROM (VALUES (CAST('2023-06-30 08:15:30.002' AS DATETIME), CAST('2023-06-30 08:15:30.005' AS DATETIME)))"
                " x(a, b)")
    assert cur.fetchone() == ("2023-06-30 08:15:30.003", "2023-06-30 08:15:30.007")
