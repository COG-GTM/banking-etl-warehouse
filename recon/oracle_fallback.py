"""Fallback SQL Server oracle (used until the foundation harness in recon/oracle/ lands).

Restores data_sources/sample.bak into SQL Server 2022, builds the DWH star schema with the repo's own
sql_scripts, loads it with T-SQL equivalents of the four Talend jobs, creates each stored procedure as its
own batch, then exports every table and procedure result set to recon/oracle/output/<name>.json and the
SQL Server-computed canonical hashes to recon/oracle/output/tsql_metrics.json.

    export MSSQL_SA_PASSWORD=<pick one>
    python recon/oracle_fallback.py --start-container --build --export
"""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "databricks", "src"))
sys.path.insert(0, HERE)

from kestrel_etl.recon.spec import SPECS  # noqa: E402
from tsql import connect, proc_into_temp_sql, tsql_metrics  # noqa: E402

CONTAINER = os.environ.get("KESTREL_MSSQL_CONTAINER", "kestrel-mssql-recon")
IMAGE = "mcr.microsoft.com/mssql/server:2022-latest"
OUT = os.path.join(HERE, "oracle", "output")
RUN_FILE = os.path.join(OUT, "oracle_run.json")
STEPS = []


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def step(name, fn, *args):
    """Run one legacy step and record it for oracle_run.json (the BEFORE panel of the report)."""
    started = _now()
    t0 = time.monotonic()
    out = fn(*args)
    STEPS.append({"name": name, "status": "succeeded", "started_at": started, "finished_at": _now(),
                  "duration_s": round(time.monotonic() - t0, 3), **({"rows": out} if isinstance(out, int) else {})})
    return out

TALEND_LOADS = """
-- @@JOB@@ Load_DimBranch: tMSSqlInput(branch) -> tMap (1:1) -> DimBranch
INSERT INTO dbo.DimBranch (BranchID, BranchName, BranchLocation)
SELECT branch_id, branch_name, branch_location FROM sample.dbo.branch;
-- @@JOB@@ Load_DimAccount: tMSSqlInput(account) -> tMap (1:1) -> DimAccount (MONEY, DATE targets)
INSERT INTO dbo.DimAccount (AccountID, CustomerID, AccountType, Balance, DateOpened, Status)
SELECT account_id, customer_id, account_type, balance, CAST(date_opened AS DATE), status FROM sample.dbo.account;
-- @@JOB@@ Load_DimCustomer: customer -> tMap (lookups city, state; left outer, unique match) with UPCASE on name/address/gender
INSERT INTO dbo.DimCustomer (CustomerID, CustomerName, Address, CityName, StateName, Age, Gender, Email)
SELECT c.customer_id, UPPER(c.customer_name), UPPER(c.address), ci.city_name, s.state_name,
       CAST(c.age AS INT), UPPER(c.gender), c.email
FROM sample.dbo.customer c
LEFT JOIN sample.dbo.city ci ON ci.city_id = c.city_id
LEFT JOIN sample.dbo.state s ON s.state_id = ci.state_id;
-- @@JOB@@ Load_FactTransaction: tUnite(transaction_db, transaction_excel.xlsx, transaction_csv.csv in merge order)
--   -> tUniqRow(key transaction_id, first occurrence wins) -> tMap (1:1) -> FactTransaction
--   tMSSqlOutput has DIE_ON_ERROR=false, so rows violating the FK constraints are rejected and skipped.
WITH u AS (
    SELECT transaction_id, account_id, CAST(transaction_date AS DATETIME) AS transaction_date, amount,
           transaction_type, branch_id, 1 AS merge_order, transaction_id AS ord FROM sample.dbo.transaction_db
    UNION ALL
    SELECT CAST(transaction_id AS INT), CAST(account_id AS INT), CONVERT(DATETIME, transaction_date, 120),
           CAST(amount AS INT), transaction_type, CAST(branch_id AS INT), 2, ord FROM dbo.stg_transaction_excel
    UNION ALL
    SELECT CAST(transaction_id AS INT), CAST(account_id AS INT), CONVERT(DATETIME, transaction_date, 105),
           CAST(amount AS INT), transaction_type, CAST(branch_id AS INT), 3, ord FROM dbo.stg_transaction_csv
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY merge_order, ord) AS rn FROM u
)
INSERT INTO dbo.FactTransaction (TransactionID, AccountID, TransactionDate, Amount, TransactionType, BranchID)
SELECT transaction_id, account_id, transaction_date, amount, transaction_type, branch_id FROM ranked r
WHERE rn = 1
  AND (account_id IS NULL OR EXISTS (SELECT 1 FROM dbo.DimAccount a WHERE a.AccountID = r.account_id))
  AND (branch_id IS NULL OR EXISTS (SELECT 1 FROM dbo.DimBranch b WHERE b.BranchID = r.branch_id));
"""


def start_container():
    if os.environ.get("KESTREL_MSSQL_HOST", "127.0.0.1") not in ("127.0.0.1", "localhost"):
        raise SystemExit("--start-container targets the local container; unset KESTREL_MSSQL_HOST")
    os.environ["MSSQL_SA_PASSWORD"]  # fail fast; docker reads the value from this process's env
    port = os.environ.get("KESTREL_MSSQL_PORT", "14332")
    subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", CONTAINER, "-e", "ACCEPT_EULA=Y", "-e", "MSSQL_SA_PASSWORD",
                    "-p", f"127.0.0.1:{port}:1433", "-v", f"{os.path.join(ROOT, 'data_sources')}:/data:ro", IMAGE], check=True)
    for _ in range(60):
        try:
            connect("master").close()
            return
        except Exception:  # noqa: BLE001 - server still starting
            time.sleep(2)
    raise RuntimeError("SQL Server did not become ready")


def _batches(path):
    with open(path, encoding="utf-8") as fh:
        return [b.strip() for b in re.split(r"^\s*GO\s*$", fh.read(), flags=re.M | re.I) if b.strip()]


def _read_excel_rows():
    import openpyxl

    ws = openpyxl.load_workbook(os.path.join(ROOT, "data_sources", "transaction_excel.xlsx"), read_only=True)["Sheet1"]
    rows = list(ws.iter_rows(values_only=True))[1:]
    return [tuple(v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, datetime) else (None if v is None else str(v))
                  for v in r) for r in rows if any(v is not None for v in r)]


def _exec(cur, sql):
    cur.execute(sql)
    rows = cur.rowcount
    while cur.nextset():
        pass
    return rows if rows >= 0 else None


def build():
    conn = connect("master")
    cur = conn.cursor()
    cur.execute("RESTORE FILELISTONLY FROM DISK = '/data/sample.bak'")
    files = cur.fetchall()
    moves = ", ".join(f"MOVE '{f[0]}' TO '/var/opt/mssql/data/{f[0]}{'.ldf' if f[2] == 'L' else '.mdf'}'" for f in files)
    step("RESTORE DATABASE sample FROM data_sources/sample.bak", _exec, cur,
         f"RESTORE DATABASE sample FROM DISK = '/data/sample.bak' WITH {moves}, REPLACE")
    _exec(cur, "IF DB_ID('DWH') IS NOT NULL BEGIN ALTER DATABASE DWH SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
               "DROP DATABASE DWH; END")
    batches = _batches(os.path.join(ROOT, "sql_scripts", "01_create_tables.sql"))
    step("sql_scripts/01_create_tables.sql (DWH star schema)", lambda: [_exec(cur, b) for b in batches] and None)
    conn.close()

    conn = connect("DWH")
    cur = conn.cursor()
    # 02_create_procedures.sql prints before each CREATE PROCEDURE (Msg 111 as one batch): one batch per procedure.
    with open(os.path.join(ROOT, "sql_scripts", "02_create_procedures.sql"), encoding="utf-8") as fh:
        procs_sql = fh.read()
    for m in re.finditer(r"CREATE PROCEDURE\s+(\w+).*?^END;", procs_sql, flags=re.S | re.M):
        step(f"02_create_procedures.sql: CREATE PROCEDURE {m.group(1)}", _exec, cur, m.group(0))
    cols = "ord INT, transaction_id VARCHAR(50), account_id VARCHAR(50), transaction_date VARCHAR(50), " \
           "amount VARCHAR(50), transaction_type VARCHAR(50), branch_id VARCHAR(50)"
    for stg, src, rows in (("stg_transaction_excel", "transaction_excel.xlsx", _read_excel_rows()),
                           ("stg_transaction_csv", "transaction_csv.csv", _read_csv_rows())):
        _exec(cur, f"IF OBJECT_ID('dbo.{stg}') IS NOT NULL DROP TABLE dbo.{stg}; CREATE TABLE dbo.{stg} ({cols})")
        step(f"stage data_sources/{src} -> dbo.{stg}", lambda r=rows, t=stg: cur.executemany(
            f"INSERT INTO dbo.{t} VALUES (%d, %s, %s, %s, %s, %s, %s)", [(i, *x) for i, x in enumerate(r, 1)])
             or len(r))
    for job_sql in TALEND_LOADS.split("-- @@JOB@@ ")[1:]:
        step(f"Talend {job_sql.split(':', 1)[0]} (T-SQL equivalent)", _exec, cur, "-- " + job_sql)
    conn.close()


def _read_csv_rows():
    with open(os.path.join(ROOT, "data_sources", "transaction_csv.csv"), newline="", encoding="utf-8") as fh:
        return [tuple(r) for r in list(csv.reader(fh))[1:] if r]


def _json_value(v):
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, datetime):
        return v.isoformat(sep=" ", timespec="milliseconds")
    if isinstance(v, date):
        return v.isoformat()
    return v


def export():
    os.makedirs(OUT, exist_ok=True)
    conn = connect("DWH")
    t_export = _now()
    cur = conn.cursor()
    tsql = {}
    for spec in SPECS:
        if spec.kind == "proc":
            step(f"EXEC {spec.source}", _exec, cur, proc_into_temp_sql(spec))
            cur.execute(f"SELECT {', '.join(f'[{c}]' for c in spec.column_names)} FROM #recon_proc")
        else:
            cur.execute(f"SELECT * FROM {spec.source} ORDER BY 1")
        names = [d[0] for d in cur.description]
        rows = [dict(zip(names, map(_json_value, r))) for r in cur.fetchall()]
        doc = {"name": spec.name, "kind": spec.kind, "source_object": spec.source, "engine": "sqlserver-2022",
               "columns": [{"name": c, "type": t} for c, t in spec.columns], "row_count": len(rows), "rows": rows}
        with open(os.path.join(OUT, f"{spec.name}.json"), "w", encoding="utf-8") as fh:
            json.dump(doc, fh, indent=1, ensure_ascii=False)
        tsql[spec.name] = tsql_metrics(conn, spec)
    cur.execute("SELECT @@VERSION")
    version = cur.fetchone()[0].splitlines()[0].strip()
    STEPS.append({"name": "export tables + proc results to recon/oracle/output/*.json, T-SQL HASHBYTES metrics",
                  "status": "succeeded", "started_at": t_export, "finished_at": _now()})
    meta = {"generated_at": _now(), "sqlserver_version": version, "tables": tsql}
    with open(os.path.join(OUT, "tsql_metrics.json"), "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=1, ensure_ascii=False)
    conn.close()
    print(json.dumps({k: v["row_count"] for k, v in tsql.items()}))
    return version


def write_run(version, started_at):
    cid = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", CONTAINER], capture_output=True, text=True)
    run = {"engine": "SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)", "version": version,
           "container_name": CONTAINER, "container_id": cid.stdout.strip()[:12] or None,
           "started_at": started_at, "finished_at": _now(), "producer": "recon/oracle_fallback.py", "steps": STEPS}
    with open(RUN_FILE, "w", encoding="utf-8") as fh:
        json.dump(run, fh, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-container", action="store_true")
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--export", action="store_true")
    a = ap.parse_args()
    started = _now()
    if a.start_container:
        step(f"docker run {IMAGE}", start_container)
    if a.build:
        build()
    if a.export:
        write_run(export(), started)
