"""Capture the real T-SQL sp_DailyTransaction output from SQL Server 2022 as a parity fixture.

Restores data_sources/sample.bak, runs sql_scripts/01_create_tables.sql and the sp_DailyTransaction
batch from sql_scripts/02_create_procedures.sql unchanged, seeds DWH.dbo.FactTransaction from
sample.dbo.transaction_db (plus an edge-case scenario), EXECs the procedure for every case and writes
tests/fixtures/sp_daily_transaction_oracle.json.

    docker run -d --name kestrel-mssql -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=... \
        mcr.microsoft.com/mssql/server:2022-latest
    MSSQL_SA_PASSWORD=... python databricks/tests/sp_daily_transaction_oracle.py --container kestrel-mssql
"""
import argparse
import json
import os
import re
import subprocess
import tempfile
from decimal import Decimal
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "sp_daily_transaction_oracle.json"
SQLCMD = "/opt/mssql-tools18/bin/sqlcmd"

SEED_TRANSACTION_DB = """
INSERT INTO DWH.dbo.FactTransaction (TransactionID, AccountID, TransactionDate, Amount, TransactionType, BranchID)
SELECT transaction_id, account_id, CAST(transaction_date AS DATETIME), CAST(amount AS MONEY), transaction_type, branch_id
FROM sample.dbo.transaction_db;
"""

# Edge cases on top of transaction_db. TransactionDate literals go through the DATETIME column, so
# SQL Server's own rounding applies (23:59:59.999 rounds up to the next day; the stored value is exported).
EDGE_ROWS = [
    (9001, 3, "2022-01-11T23:59:59.997", "0.0001", "Deposit", 1),
    (9002, 3, "2022-01-12T00:00:00.000", "12345.6789", "Deposit", 1),
    (9003, 2, "2022-01-10T23:59:59.997", "0.3333", "Payment", 2),
    (9004, 9, "2022-03-24T23:59:59.997", "99999999999.9999", "Deposit", 1),
    (9005, 9, "2022-03-24T00:00:00.000", "99999999999.9999", "Deposit", 1),
    (9006, 9, "2022-03-24T12:00:00.000", "-0.0001", "Withdrawal", 1),
    (9007, 4, "2022-04-01T08:00:00.000", None, "Deposit", 3),
    (9008, 4, None, "500.0000", "Deposit", 3),
    (9009, 5, "2022-02-21T00:00:00.003", "0.0001", "Deposit", 1),
    (9010, 5, "2022-02-21T00:00:00.007", "0.0001", "Deposit", 1),
    (9011, 5, "2022-02-21T23:59:59.993", "0.0001", "Deposit", 1),
    (9012, 6, "2022-01-31T23:59:59.999", "1.2345", "Transfer", 4),
    (9013, 7, "2021-12-31T23:59:59.997", "3.3333", "Payment", 5),
    (9014, 7, "2022-02-28T15:30:00.000", "0.0000", "Payment", 5),
]

CASES = [
    ("defaults_full_range", None, None),
    ("single_day_inclusive_end", "2022-01-11", "2022-01-11"),
    ("inclusive_end_date", "2022-01-01", "2022-01-11"),
    ("mid_range", "2022-02-01", "2022-03-15"),
    ("month_boundary_day", "2022-02-01", "2022-02-01"),
    ("gap_days_only", "2022-01-02", "2022-01-09"),
    ("big_money_day", "2022-03-24", "2022-03-24"),
    ("null_amount_day", "2022-04-01", "2022-04-01"),
    ("year_boundary", "2021-12-31", "2022-01-01"),
    ("empty_future_range", "2023-01-01", "2023-12-31"),
    ("reversed_range", "2022-03-31", "2022-01-01"),
]


def sqlcmd(container, password, script, database="master"):
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        f.write(script)
    os.chmod(f.name, 0o644)
    try:
        subprocess.run(["docker", "cp", f.name, f"{container}:/tmp/kestrel_oracle.sql"], check=True)
    finally:
        os.unlink(f.name)
    out = subprocess.run(
        ["docker", "exec", "-e", "SQLCMDPASSWORD", container, SQLCMD, "-C", "-b", "-S", "localhost", "-U", "sa",
         "-d", database, "-h", "-1", "-W", "-s", "|", "-i", "/tmp/kestrel_oracle.sql"],
        capture_output=True, text=True, env={**os.environ, "SQLCMDPASSWORD": password},
    )
    if out.returncode:
        raise RuntimeError(f"sqlcmd failed ({out.returncode}):\n{out.stdout}\n{out.stderr}")
    return out.stdout


def rows(stdout):
    return [line.split("|") for line in stdout.splitlines() if "|" in line]


def nullable(v):
    return None if v == "NULL" else v


def money(v):
    # sqlcmd prints MONEY without a leading zero (.3333); store the contract's canonical 4-decimal text.
    return None if v == "NULL" else f"{Decimal(v):.4f}"


def setup(container, password):
    subprocess.run(["docker", "cp", str(REPO / "data_sources" / "sample.bak"), f"{container}:/tmp/sample.bak"], check=True)
    sqlcmd(container, password, """
IF DB_ID('DWH') IS NOT NULL BEGIN ALTER DATABASE DWH SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE DWH; END
IF DB_ID('sample') IS NOT NULL BEGIN ALTER DATABASE sample SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE sample; END
RESTORE DATABASE sample FROM DISK='/tmp/sample.bak'
  WITH MOVE 'sample' TO '/var/opt/mssql/data/kestrel_sample.mdf', MOVE 'sample_log' TO '/var/opt/mssql/data/kestrel_sample_log.ldf';
""")
    sqlcmd(container, password, (REPO / "sql_scripts" / "01_create_tables.sql").read_text())
    procs = (REPO / "sql_scripts" / "02_create_procedures.sql").read_text()
    proc = re.search(r"CREATE PROCEDURE sp_DailyTransaction.*?\nEND;", procs, re.S).group(0)
    sqlcmd(container, password, proc, database="DWH")
    sqlcmd(container, password, """
SET NOCOUNT ON;
INSERT INTO DimBranch (BranchID, BranchName, BranchLocation) SELECT branch_id, branch_name, branch_location FROM sample.dbo.branch;
INSERT INTO DimAccount (AccountID, CustomerID, AccountType, Balance, DateOpened, Status)
SELECT account_id, customer_id, account_type, CAST(balance AS MONEY), CAST(date_opened AS DATE), status FROM sample.dbo.account;
""", database="DWH")


def seed(container, password, edge):
    script = "SET NOCOUNT ON;\nDELETE FROM DWH.dbo.FactTransaction;\n" + SEED_TRANSACTION_DB
    if edge:
        lit = lambda v: "NULL" if v is None else f"'{v}'"
        script += "INSERT INTO DWH.dbo.FactTransaction VALUES\n" + ",\n".join(
            f"({i}, {a}, {lit(d)}, {lit(m)}, '{t}', {b})" for i, a, d, m, t, b in EDGE_ROWS) + ";\n"
    sqlcmd(container, password, script, database="DWH")
    out = sqlcmd(container, password, """SET NOCOUNT ON;
SELECT TransactionID, AccountID, ISNULL(CONVERT(varchar(23), TransactionDate, 121), 'NULL'),
       ISNULL(CONVERT(varchar(30), Amount, 2), 'NULL'), TransactionType, BranchID
FROM FactTransaction ORDER BY TransactionID;""", database="DWH")
    return [[int(r[0]), int(r[1]), nullable(r[2]), nullable(r[3]), r[4], int(r[5])] for r in rows(out)]


def exec_case(container, password, start, end):
    if start is None:
        bounds = rows(sqlcmd(container, password, """SET NOCOUNT ON;
SELECT CONVERT(varchar(10), MIN(CAST(TransactionDate AS DATE)), 23), CONVERT(varchar(10), MAX(CAST(TransactionDate AS DATE)), 23)
FROM FactTransaction;""", database="DWH"))[0]
        start, end = bounds
    out = sqlcmd(container, password, f"EXEC sp_DailyTransaction @start_date = '{start}', @end_date = '{end}';", database="DWH")
    return start, end, [[r[0], int(r[1]), money(r[2])] for r in rows(out)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--container", default="kestrel-mssql")
    args = ap.parse_args()
    password = os.environ["MSSQL_SA_PASSWORD"]
    setup(args.container, password)
    version = rows(sqlcmd(args.container, password,
                          "SET NOCOUNT ON; SELECT CAST(SERVERPROPERTY('ProductVersion') AS varchar(30)), "
                          "CAST(SERVERPROPERTY('Edition') AS varchar(60));"))[0]
    scenarios = []
    for name, edge in (("transaction_db", False), ("transaction_db_plus_edge_cases", True)):
        fact_rows = seed(args.container, password, edge)
        cases = []
        for case, start, end in CASES:
            s, e, result = exec_case(args.container, password, start, end)
            cases.append({"name": case, "start_date": start, "end_date": end,
                          "oracle_start_date": s, "oracle_end_date": e, "rows": result})
        scenarios.append({"name": name, "fact_transaction": fact_rows, "cases": cases})
    FIXTURE.write_text(json.dumps({
        "source": "SQL Server EXEC sp_DailyTransaction (sql_scripts/02_create_procedures.sql)",
        "sql_server": {"product_version": version[0], "edition": version[1]},
        "fact_transaction_columns": ["TransactionID", "AccountID", "TransactionDate", "Amount", "TransactionType", "BranchID"],
        "result_columns": ["Date", "TotalTransactions", "TotalAmount"],
        "scenarios": scenarios,
    }, indent=1) + "\n")
    print(f"wrote {FIXTURE} ({sum(len(c['cases']) for c in scenarios)} cases)")


if __name__ == "__main__":
    main()
