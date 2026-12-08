"""Kestrel Bank T-SQL oracle: extract sample.bak sources and replay the Talend estate on SQL Server 2022.

Driven by run_oracle.sh, which starts the container and mounts the repo at /repo.
  extract : restore sample.bak, export the 6 source tables to data_sources/extracted/<table>.csv
  replay  : 01_create_tables.sql as-is, Talend job replays (sql/1x_*.sql), procedures from
            02_create_procedures.sql (one batch each), execute them, export recon/oracle/output/*.json
"""
import argparse
import contextlib
import csv
import datetime as dt
import decimal
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import openpyxl
import pymssql

REPO = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
OUT = HERE / "output"
EXTRACTED = REPO / "data_sources" / "extracted"
SOURCE_TABLES = ["customer", "city", "state", "account", "branch", "transaction_db"]
DWH_TABLES = ["DimBranch", "DimAccount", "DimCustomer", "FactTransaction"]
CONTAINER_REPO = "/repo"


def now_iso():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


class RunRecord:
    """Run record for recon/oracle/output/oracle_run.json: container, timestamps and every step."""

    def __init__(self, command, container, image):
        self.doc = {"command": command, "container": {"name": container, "image": image},
                    "started_at": now_iso(), "ended_at": None, "status": "running", "steps": []}

    @contextlib.contextmanager
    def step(self, name, kind):
        entry = {"name": name, "kind": kind, "started_at": now_iso()}
        t0 = time.perf_counter()
        print(f"[{entry['started_at']}] >>> {kind}: {name}", flush=True)
        try:
            yield entry
            entry["status"] = "ok"
        except BaseException as exc:
            entry["status"] = "failed"
            entry["error"] = str(exc)
            raise
        finally:
            entry["ended_at"] = now_iso()
            entry["duration_s"] = round(time.perf_counter() - t0, 3)
            self.doc["steps"].append(entry)
            print(f"[{entry['ended_at']}] <<< {kind}: {name} {entry['status']} in {entry['duration_s']}s "
                  f"rows={json.dumps(entry.get('rows'))}", flush=True)

    def finish(self, status):
        self.doc["ended_at"] = now_iso()
        self.doc["status"] = status
        OUT.mkdir(parents=True, exist_ok=True)
        name = "oracle_extract_run.json" if self.doc["command"] == "extract" else "oracle_run.json"
        (OUT / name).write_text(json.dumps(self.doc, indent=2) + "\n", encoding="utf-8")


def container_info(container):
    res = subprocess.run(["docker", "inspect", "--format",
                          "{{.Id}}|{{.Config.Image}}|{{.Image}}|{{.Created}}", container],
                         capture_output=True, text=True, check=True)
    cid, image, image_id, created = res.stdout.strip().split("|")
    return {"id": cid, "image": image, "image_id": image_id, "created": created}


class Oracle:
    def __init__(self, container, host, port, password):
        self.container, self.host, self.port, self.password = container, host, port, password

    def connect(self, database="master"):
        conn = pymssql.connect(server=self.host, port=self.port, user="sa", password=self.password,
                               database=database, autocommit=True)
        return conn

    def wait_ready(self, timeout=180):
        deadline = time.time() + timeout
        while True:
            try:
                self.connect().close()
                return
            except pymssql.Error:
                if time.time() > deadline:
                    raise
                time.sleep(2)

    def sqlcmd_file(self, path_in_container, database="master"):
        cmd = ["docker", "exec", "-e", "SQLCMDPASSWORD", self.container,
               "/opt/mssql-tools18/bin/sqlcmd", "-C", "-b", "-S", "localhost", "-U", "sa",
               "-d", database, "-i", path_in_container]
        res = subprocess.run(cmd, capture_output=True, text=True, env={**os.environ, "SQLCMDPASSWORD": self.password})
        print(res.stdout.strip())
        if res.returncode != 0:
            sys.exit(f"sqlcmd failed for {path_in_container}:\n{res.stdout}\n{res.stderr}")

    def restore_sample(self):
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute(f"RESTORE FILELISTONLY FROM DISK = '{CONTAINER_REPO}/data_sources/sample.bak'")
            # logical names come from the backup file: escape them as T-SQL string literals
            files = [(r[0].replace("'", "''"), r[2]) for r in cur.fetchall()]
            moves = ", ".join(
                f"MOVE N'{name}' TO N'/var/opt/mssql/data/{name}.{'ldf' if kind == 'L' else 'mdf'}'"
                for name, kind in files)
            cur.execute(f"RESTORE DATABASE sample FROM DISK = '{CONTAINER_REPO}/data_sources/sample.bak' "
                        f"WITH {moves}, REPLACE")
            while cur.nextset():
                pass


def column_types(cur, database, table):
    cur.execute(f"""
        SELECT c.name, t.name, c.max_length
        FROM {database}.sys.columns c
        JOIN {database}.sys.types t ON t.user_type_id = c.user_type_id
        WHERE c.object_id = OBJECT_ID('{database}.dbo.{table}')
        ORDER BY c.column_id""")
    return [(name, type_label(tname, length)) for name, tname, length in cur.fetchall()]


def type_label(tname, length=None):
    tname = tname.upper()
    if tname in ("VARCHAR", "NVARCHAR", "CHAR", "NCHAR"):
        n = "MAX" if length in (-1, None) else (length // 2 if tname.startswith("N") else length)
        return f"{tname}({n})"
    return tname


# ---------------------------------------------------------------- extract

def table_counts(oracle, database, tables):
    with oracle.connect(database) as conn:
        cur = conn.cursor()
        counts = {}
        for t in tables:
            cur.execute(f"SELECT COUNT(*) FROM dbo.[{t}]")
            counts[t] = cur.fetchone()[0]
        return counts


def restore_step(oracle, record):
    with record.step("restore sample.bak", "restore") as st:
        oracle.restore_sample()
        st["rows"] = table_counts(oracle, "sample", SOURCE_TABLES)


def extract_text(column, sql_type):
    """Exact source text per CONTRACT.md: DATE yyyy-MM-dd; DATETIME/DATETIME2 CONVERT(varchar, x, 121), i.e.
    yyyy-MM-dd HH:mm:ss.SSS for DATETIME and yyyy-MM-dd HH:mm:ss.fffffff for DATETIME2 (widened losslessly to
    DATETIME2(7) first: the source columns are DATETIME2(0), which 121 alone would print without a fraction); else CAST."""
    column = column.replace("]", "]]")  # names come from the restored backup: QUOTENAME-style escaping
    if sql_type == "DATE":
        return f"CONVERT(VARCHAR(10), [{column}], 23)"
    if sql_type == "DATETIME2":
        return f"CONVERT(VARCHAR(27), CAST([{column}] AS DATETIME2(7)), 121)"
    if sql_type in ("DATETIME", "SMALLDATETIME"):
        return f"CONVERT(VARCHAR(23), [{column}], 121)"
    return f"CAST([{column}] AS VARCHAR(MAX))"


def extract(oracle, record):
    restore_step(oracle, record)
    EXTRACTED.mkdir(parents=True, exist_ok=True)
    types = {}
    with oracle.connect("sample") as conn:
        cur = conn.cursor()
        for table in SOURCE_TABLES:
            cols = column_types(cur, "sample", table)
            types[table] = cols
            pk = cols[0][0].replace("]", "]]")
            select = ", ".join(f"{extract_text(c, t)} AS [{c.replace(']', ']]')}]" for c, t in cols)
            cur.execute(f"SELECT {select} FROM dbo.[{table}] AS src ORDER BY src.[{pk}]")
            with record.step(f"extract {table} -> data_sources/extracted/{table}.csv", "extract") as st:
                rows = cur.fetchall()
                with open(EXTRACTED / f"{table}.csv", "w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh, lineterminator="\n")
                    w.writerow([c for c, _ in cols])
                    for r in rows:
                        w.writerow(["" if v is None else v for v in r])
                st["rows"] = len(rows)
    (EXTRACTED / "_source_types.json").write_text(
        json.dumps({t: [{"name": c, "type": ty} for c, ty in cols] for t, cols in types.items()}, indent=2) + "\n")


# ---------------------------------------------------------------- replay

def load_flat_files(oracle):
    with oracle.connect("talend_stage") as conn:
        cur = conn.cursor()
        cur.execute(f"""
            BULK INSERT dbo.transaction_csv_load FROM '{CONTAINER_REPO}/data_sources/transaction_csv.csv'
            WITH (FIRSTROW = 2, FIELDTERMINATOR = ',', ROWTERMINATOR = '0x0a', MAXERRORS = 0)""")
        wb = openpyxl.load_workbook(REPO / "data_sources" / "transaction_excel.xlsx", data_only=True)
        ws = wb["Sheet1"]
        rows = []
        for idx, row in enumerate(ws.iter_rows(min_row=2, values_only=True), start=1):
            if all(v is None for v in row):
                continue
            tid, acct, tdate, amt, ttype, branch = row[:6]
            rows.append((idx, excel_int(tid), excel_int(acct), tdate, excel_int(amt),
                         None if ttype is None else str(ttype), excel_int(branch)))
        cur.executemany("INSERT INTO dbo.transaction_excel VALUES (%s, %s, %s, %s, %s, %s, %s)", rows)
        print(f"staged transaction_excel: {len(rows)} rows")


def excel_int(v):
    if v is None:
        return None
    if isinstance(v, float):
        if not v.is_integer():
            raise ValueError(f"non-integer numeric cell for id_Integer column: {v}")
        return int(v)
    return int(v)


def procedure_batches():
    text = (REPO / "sql_scripts" / "02_create_procedures.sql").read_text()
    batches = re.split(r"^\s*GO\s*$", text, flags=re.M | re.I)
    procs = []
    for b in batches:
        m = re.search(r"CREATE\s+PROCEDURE\s+(\w+)", b, flags=re.I)
        if m:
            procs.append((m.group(1), b[m.start():].strip()))
    return procs


STRING_ESCAPES = (("\\", "\\\\"), ("|", "\\|"), ("\n", "\\n"), ("\r", "\\r"))


def canonical(value, sql_type):
    """Canonical text per CONTRACT.md 'Canonical row hash'."""
    if value is None:
        return "\\N"
    if sql_type in ("MONEY", "DECIMAL", "NUMERIC", "SMALLMONEY"):
        return f"{decimal.Decimal(value):.4f}"
    if sql_type == "DATE":
        return value.strftime("%Y-%m-%d")
    if sql_type.startswith("DATETIME") or sql_type == "SMALLDATETIME":
        return value.strftime("%Y-%m-%d %H:%M:%S.") + f"{round(value.microsecond / 1000):03d}"
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, str):
        for a, b in STRING_ESCAPES:
            value = value.replace(a, b)
        return value
    return str(value)


def tsql_canonical(column, sql_type):
    """T-SQL expression producing the same canonical text as canonical() (used for the HASHBYTES cross-check)."""
    c = "[" + column.replace("]", "]]") + "]"
    if sql_type in ("MONEY", "DECIMAL", "NUMERIC", "SMALLMONEY"):
        expr = f"CONVERT(VARCHAR(48), CAST({c} AS DECIMAL(38, 4)))"
    elif sql_type == "DATE":
        expr = f"CONVERT(CHAR(10), {c}, 23)"
    elif sql_type.startswith("DATETIME") or sql_type == "SMALLDATETIME":
        expr = f"CONVERT(CHAR(23), CAST({c} AS DATETIME2(3)), 121)"
    elif sql_type in ("INT", "BIGINT", "SMALLINT", "TINYINT", "BIT"):
        expr = f"CONVERT(VARCHAR(20), {c})"
    else:
        expr = (f"REPLACE(REPLACE(REPLACE(REPLACE(CAST({c} AS NVARCHAR(MAX)), N'\\', N'\\\\'), N'|', N'\\|'), "
                f"NCHAR(10), N'\\n'), NCHAR(13), N'\\r')")
    return f"ISNULL(CAST({expr} AS NVARCHAR(MAX)), N'\\N')"


def tsql_hashes(cur, relation, columns):
    """(sorted row hashes, table checksum) computed inside SQL Server with HASHBYTES('SHA2_256') over UTF-8 text."""
    utf8 = "Latin1_General_100_BIN2_UTF8"
    row = " + N'|' + ".join(tsql_canonical(c, t) for c, t in columns)
    cur.execute(f"""
        SELECT LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256',
               CAST(({row}) COLLATE {utf8} AS VARCHAR(MAX))), 2)) AS h
        INTO #row_hashes FROM {relation}""")
    cur.execute("SELECT h FROM #row_hashes ORDER BY h")
    hashes = [r[0] for r in cur.fetchall()]
    cur.execute(f"""
        SELECT LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256',
               ISNULL(CAST(STRING_AGG(CAST(h AS VARCHAR(MAX)), CHAR(10)) WITHIN GROUP (ORDER BY h) AS VARCHAR(MAX)), '')), 2))
        FROM #row_hashes""")
    checksum = cur.fetchone()[0]
    cur.execute("DROP TABLE #row_hashes")
    return hashes, checksum


def tsql_crosscheck(cur, relation, columns, doc):
    hashes, checksum = tsql_hashes(cur, relation, columns)
    match = hashes == doc["row_hashes"] and checksum == doc["table_checksum"]
    doc["tsql_hashbytes"] = {"table_checksum": checksum, "matches_python_canonicalizer": match}
    if not match:
        raise AssertionError(f"HASHBYTES cross-check failed for {relation}")


def json_value(value, sql_type):
    if value is None:
        return None
    if isinstance(value, decimal.Decimal):
        return f"{value:.4f}"
    if isinstance(value, dt.datetime):
        return canonical(value, "DATETIME")
    if isinstance(value, dt.date):
        return value.isoformat()
    return value


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def result_doc(name, columns, rows, **extra):
    types = [t for _, t in columns]
    row_hashes = sorted(sha("|".join(canonical(v, t) for v, t in zip(r, types))) for r in rows)
    col_hashes = {
        c: sha("\n".join(sorted(sha(canonical(r[i], t)) for r in rows)))
        for i, (c, t) in enumerate(columns)
    }
    doc = {"name": name, **extra,
           "columns": [{"name": c, "type": t} for c, t in columns],
           "row_count": len(rows),
           "rows": [{c: json_value(v, t) for (c, t), v in zip(columns, r)} for r in rows],
           "table_checksum": sha("\n".join(row_hashes)),
           "column_checksums": col_hashes,
           "row_hashes": row_hashes}
    return doc


def first_result_set_types(cur, sql):
    cur.execute("SELECT name, system_type_name FROM sys.dm_exec_describe_first_result_set(%s, NULL, 0) "
                "ORDER BY column_ordinal", (sql,))
    return [(n, re.sub(r"\(.*\)", "", t).upper() if not t.lower().startswith("varchar") else t.upper())
            for n, t in cur.fetchall()]


def raw_result_types(cur, sql):
    cur.execute("SELECT system_type_name FROM sys.dm_exec_describe_first_result_set(%s, NULL, 0) "
                "ORDER BY column_ordinal", (sql,))
    return [r[0] for r in cur.fetchall()]


def write_json(name, doc):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


FIXTURE_COLUMNS = [("id", "INT"), ("s", "VARCHAR(50)"), ("d", "DATETIME"), ("m", "MONEY"), ("dt", "DATE")]
FIXTURE_ROWS = [  # T-SQL literals; covers DATETIME rounding and every string escape case
    "(1, 'a|b', '2024-01-01 10:00:00.003', 1500000, '2024-01-01')",
    "(2, 'line1' + CHAR(10) + 'line2', '2024-01-01 10:00:00.007', 0.5, '2024-02-29')",
    "(3, 'line1\\nline2', '2024-01-01 23:59:59.997', -1.25, NULL)",
    "(4, 'C:\\path\\N', NULL, 0, '1999-12-31')",
    "(5, NULL, '2024-01-01 00:00:00.000', NULL, '2024-01-01')",
    "(6, '\\N', '2024-01-01 10:00:00.002', 100.12345, '2024-01-01')",
    "(7, 'cr' + CHAR(13) + 'lf' + CHAR(10) + ' trailing  ', '2024-01-01 10:00:00.005', 7, '2024-01-01')",
    "(8, '', '2024-01-01 10:00:00.999', 12.3456, '2024-01-01')",
]


def canonical_fixtures(cur):
    """Shared parity fixture: SQL Server-stored values, their canonical row strings and hashes (both engines)."""
    cur.execute("CREATE TABLE #fx (" + ", ".join(f"[{c}] {t}" for c, t in FIXTURE_COLUMNS) + ")")
    cur.execute("INSERT INTO #fx VALUES " + ", ".join(FIXTURE_ROWS))
    cur.execute("SELECT * FROM #fx ORDER BY id")
    rows = cur.fetchall()
    types = [t for _, t in FIXTURE_COLUMNS]
    doc = result_doc("canonical_fixtures", FIXTURE_COLUMNS, rows,
                     note="T-SQL literals in recon/oracle/oracle.py FIXTURE_ROWS; values below are as stored by SQL Server "
                          "(DATETIME rounds to .000/.003/.007, MONEY to 4 decimals)",
                     inserted_literals=FIXTURE_ROWS)
    doc["canonical_rows"] = [{"id": r[0], "row_string": "|".join(canonical(v, t) for v, t in zip(r, types)),
                              "row_hash": sha("|".join(canonical(v, t) for v, t in zip(r, types)))} for r in rows]
    tsql_crosscheck(cur, "#fx", FIXTURE_COLUMNS, doc)
    cur.execute("DROP TABLE #fx")
    return doc


def replay(oracle, record):
    restore_step(oracle, record)
    with oracle.connect() as conn:
        conn.cursor().execute("IF DB_ID('DWH') IS NOT NULL BEGIN ALTER DATABASE DWH SET SINGLE_USER WITH ROLLBACK "
                              "IMMEDIATE; DROP DATABASE DWH; END")
    with record.step("sql_scripts/01_create_tables.sql (as-is)", "create_tables") as st:
        oracle.sqlcmd_file(f"{CONTAINER_REPO}/sql_scripts/01_create_tables.sql")
        st["rows"] = table_counts(oracle, "DWH", DWH_TABLES)
    with record.step("recon/oracle/sql/00_stage.sql", "stage") as st:
        oracle.sqlcmd_file(f"{CONTAINER_REPO}/recon/oracle/sql/00_stage.sql")
    with record.step("stage transaction_csv.csv + transaction_excel.xlsx", "stage") as st:
        load_flat_files(oracle)
        st["rows"] = table_counts(oracle, "talend_stage", ["transaction_csv_raw", "transaction_excel"])
    targets = {"10_load_dim_branch": "DimBranch", "11_load_dim_account": "DimAccount",
               "12_load_dim_customer": "DimCustomer", "13_load_fact_transaction": "FactTransaction"}
    for script in sorted((HERE / "sql").glob("1*_load_*.sql")):
        target = targets[script.stem]
        with record.step(f"Talend replay {script.name} -> DWH.dbo.{target}", "talend_load") as st:
            oracle.sqlcmd_file(f"{CONTAINER_REPO}/recon/oracle/sql/{script.name}")
            st["rows"] = table_counts(oracle, "DWH", [target])[target]
            with oracle.connect("talend_stage") as conn:
                cur = conn.cursor()
                # every reject the job logged (source REJECT flows and target INSERT errors), as in the export
                cur.execute("SELECT target_table, COUNT(*) FROM dbo.talend_rejects WHERE job = %s GROUP BY target_table",
                            (f"Load_{target}",))
                st["rejected_by_component"] = dict(cur.fetchall())
                st["rejected"] = sum(st["rejected_by_component"].values())

    summary = {"engine": None, "tables": {}, "procedures": {}, "rejects": 0}
    with oracle.connect("DWH") as conn:
        cur = conn.cursor()
        cur.execute("SELECT @@VERSION")
        summary["engine"] = cur.fetchone()[0].splitlines()[0].strip()
        for name, body in procedure_batches():
            with record.step(f"CREATE PROCEDURE {name} (own batch from 02_create_procedures.sql)", "proc_batch") as st:
                cur.execute(body)
                cur.execute("SELECT OBJECT_ID(%s, 'P')", (f"dbo.{name}",))
                st["object_id"] = cur.fetchone()[0]

        with record.step("canonical hash fixtures (Python vs HASHBYTES)", "canonical_fixtures") as st:
            fx = canonical_fixtures(cur)
            write_json("canonical_fixtures", fx)
            st["rows"] = fx["row_count"]

        for table in DWH_TABLES:
            cols = column_types(cur, "DWH", table)
            cur.execute(f"SELECT * FROM dbo.[{table}] ORDER BY [{cols[0][0].replace(']', ']]')}]")
            rows = cur.fetchall()
            doc = result_doc(table, cols, rows, source="DWH.dbo." + table)
            tsql_crosscheck(cur, f"dbo.[{table}]", cols, doc)
            write_json(table, doc)
            summary["tables"][table] = len(rows)

        cur.execute("SELECT MIN(CAST(TransactionDate AS DATE)), MAX(CAST(TransactionDate AS DATE)) FROM dbo.FactTransaction")
        start, end = cur.fetchone()
        daily_sql = f"EXEC dbo.sp_DailyTransaction @start_date = '{start}', @end_date = '{end}'"
        daily_cols = first_result_set_types(cur, daily_sql)
        with record.step(f"EXEC sp_DailyTransaction {start} .. {end}", "proc_exec") as st:
            cur.execute("EXEC dbo.sp_DailyTransaction @start_date = %s, @end_date = %s", (start, end))
            daily_rows = cur.fetchall()
            st["rows"] = len(daily_rows)
        daily_doc = result_doc("sp_DailyTransaction", daily_cols, daily_rows,
                               parameters={"start_date": str(start), "end_date": str(end)})
        cur.execute("CREATE TABLE #daily (" + ", ".join(
            f"[{c}] {t}" for (c, _), t in zip(daily_cols, raw_result_types(cur, daily_sql))) + ")")
        cur.execute("INSERT INTO #daily EXEC dbo.sp_DailyTransaction @start_date = %s, @end_date = %s", (start, end))
        tsql_crosscheck(cur, "#daily", daily_cols, daily_doc)
        cur.execute("DROP TABLE #daily")
        write_json("sp_DailyTransaction", daily_doc)
        summary["procedures"]["sp_DailyTransaction"] = {"start_date": str(start), "end_date": str(end),
                                                        "row_count": len(daily_rows)}

        cur.execute("SELECT DISTINCT CustomerName FROM dbo.DimCustomer ORDER BY CustomerName")
        names = [r[0] for r in cur.fetchall()]
        bal_cols = first_result_set_types(cur, f"EXEC dbo.sp_BalancePerCustomer @customer_name = '{names[0]}'")
        calls, all_rows = [], []
        for n in names:
            with record.step(f"EXEC sp_BalancePerCustomer '{n}'", "proc_exec") as st:
                cur.execute("EXEC dbo.sp_BalancePerCustomer @customer_name = %s", (n,))
                fetched = cur.fetchall()
                st["rows"] = len(fetched)
            rows = sorted(fetched, key=lambda r: tuple(canonical(v, t) for v, (_, t) in zip(r, bal_cols)))
            call = result_doc("sp_BalancePerCustomer", bal_cols, rows, parameters={"customer_name": n})
            calls.append({k: call[k] for k in ("parameters", "row_count", "rows", "table_checksum")})
            all_rows.extend(rows)
        bal = result_doc("sp_BalancePerCustomer", bal_cols, all_rows,
                         note="union of one call per distinct DimCustomer.CustomerName; rows within a call sorted")
        bal["calls"] = calls
        bal_sql = f"EXEC dbo.sp_BalancePerCustomer @customer_name = '{names[0]}'"
        cur.execute("CREATE TABLE #bal (" + ", ".join(
            f"[{c}] {t}" for (c, _), t in zip(bal_cols, raw_result_types(cur, bal_sql))) + ")")
        for n in names:
            cur.execute("INSERT INTO #bal EXEC dbo.sp_BalancePerCustomer @customer_name = %s", (n,))
        tsql_crosscheck(cur, "#bal", bal_cols, bal)
        cur.execute("DROP TABLE #bal")
        write_json("sp_BalancePerCustomer", bal)
        summary["procedures"]["sp_BalancePerCustomer"] = {"calls": len(names), "row_count": len(all_rows)}

        cur.execute("SELECT job, target_table, key_value, error_number, error_message FROM talend_stage.dbo.talend_rejects "
                    "ORDER BY job, TRY_CAST(key_value AS INT), key_value")
        rejects = [dict(zip(["job", "target_table", "key_value", "error_number", "error_message"], r))
                   for r in cur.fetchall()]
        write_json("talend_rejects", {"name": "talend_rejects", "row_count": len(rejects), "rows": rejects})
        summary["rejects"] = len(rejects)

    write_json("summary", summary)
    print(json.dumps(summary, indent=2))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["extract", "replay", "all"])
    ap.add_argument("--container", default=os.environ.get("ORACLE_CONTAINER", "kestrel_oracle_mssql"))
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("ORACLE_PORT", "14333")))
    args = ap.parse_args()
    oracle = Oracle(args.container, args.host, args.port, os.environ["ORACLE_SA_PASSWORD"])
    info = container_info(args.container)
    record = RunRecord(args.command, args.container, info["image"])
    record.doc["container"].update(info)
    status = "failed"
    try:
        with record.step("wait for SQL Server", "startup") as st:
            oracle.wait_ready()
            with oracle.connect() as conn:
                cur = conn.cursor()
                cur.execute("SELECT @@VERSION")
                record.doc["engine"] = cur.fetchone()[0].splitlines()[0].strip()
        if args.command in ("extract", "all"):
            extract(oracle, record)
        if args.command in ("replay", "all"):
            replay(oracle, record)
        status = "succeeded"
    finally:
        record.finish(status)


if __name__ == "__main__":
    main()
