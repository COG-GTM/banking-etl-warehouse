"""SQL Server 2022 oracle for the sp_BalancePerCustomer port (MBA-4030).

Runs the repo's own sql_scripts/01_create_tables.sql + 02_create_procedures.sql in a
mcr.microsoft.com/mssql/server:2022-latest container (default collation
SQL_Latin1_General_CP1_CI_AS) and proves the Databricks port returns identical results:

1. collation ranks: the committed ``_RANKS`` table equals SQL Server's ordering of CHAR(1..255);
2. fuzz: ``name LIKE '%' + p + '%'``, bare ``name LIKE p`` and ``name = p`` on random
   Windows-1252 strings (wildcards, brackets, ranges, accents, case, trailing spaces);
3. procedure parity on two datasets loaded identically into SQL Server and local Spark:
   ``edge`` (tests/balance_per_customer_fixture.py) and ``sample`` (data_sources/sample.bak +
   transaction_csv.csv + transaction_excel.xlsx), comparing ``EXEC sp_BalancePerCustomer`` with
   ``run()`` per parameter and a cursor over every distinct CustomerName with
   ``rpt_balance_per_customer``, using the CONTRACT.md canonical row hash.

Writes tests/parity/balance_per_customer_expected.json (edge dataset oracle output used by the
local pytest suite) and tests/parity/balance_per_customer_report.{json,md}.

Usage (container named mssql2022, SA password in $MSSQL_SA_PASSWORD):
  python databricks/tests/parity/balance_per_customer_sqlserver.py --container mssql2022
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import random
import re
import subprocess
import sys
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
TESTS = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(TESTS))
sys.path[:0] = [os.path.join(os.path.dirname(TESTS), "src"), TESTS]

import balance_per_customer_fixture as fx  # noqa: E402
from kestrel_etl.procs import balance_per_customer as proc  # noqa: E402

COLLATION = "SQL_Latin1_General_CP1_CI_AS"
SAMPLE_PARAMS = [
    "Shelly", "shelly", "SHELLY JUWITA", "juwita", "Malik", "MALIKA", "malika c", "a", "A", "rio ",
    "Rio W", "wijaya ", "an", "[A-C]%", "_i_", "[^a-z]", "Ratna Sariasih", "ratna  sariasih", "", None,
    "nobody",
]
FUZZ_ALPHABET = list("aAáÁbBcCeEéÉzZ-^[]%_ '\\ßÿŸæÆ!,0")


# ---------------------------------------------------------------- canonical hash (CONTRACT.md)
STRING_ESCAPES = str.maketrans({"\\": "\\\\", "|": "\\|", "\n": "\\n", "\r": "\\r"})


def canonical(value):
    if value is None:
        return "\\N"
    if isinstance(value, Decimal):
        return f"{value.quantize(Decimal('0.0001')):f}"
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.") + f"{value.microsecond // 1000:03d}"
    if isinstance(value, dt.date):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, str):
        return value.translate(STRING_ESCAPES)
    return str(value)


def row_hash(row):
    return hashlib.sha256("|".join(canonical(v) for v in row).encode("utf-8")).hexdigest()


def checksum(rows):
    return hashlib.sha256("\n".join(sorted(row_hash(r) for r in rows)).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- SQL Server
def connect(args, database="master"):
    import pymssql

    return pymssql.connect(args.host, args.user, args.password, database, port=args.port, autocommit=True)


def script_batches(path):
    """GO-separated batches; drop USE/CREATE DATABASE and PRINTs in front of CREATE PROCEDURE (Msg 111)."""
    text = open(path, encoding="utf-8").read()
    for batch in re.split(r"(?im)^\s*GO\s*$", text):
        if re.search(r"(?i)\bCREATE\s+DATABASE\b|^\s*USE\s+\w+", batch, re.M) and "CREATE TABLE" not in batch:
            continue
        if re.search(r"(?i)\bCREATE\s+PROCEDURE\b", batch):
            batch = batch[re.search(r"(?i)\bCREATE\s+PROCEDURE\b", batch).start():]
        if batch.strip():
            yield batch


def build_dwh(args, database, tables):
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute(f"IF DB_ID('{database}') IS NOT NULL BEGIN ALTER DATABASE [{database}] SET SINGLE_USER "
                    f"WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}]; END")
        cur.execute(f"CREATE DATABASE [{database}]")
        cur.execute("SELECT collation_name FROM sys.databases WHERE name = %s", (database,))
        assert cur.fetchone()[0] == COLLATION
    conn = connect(args, database)
    cur = conn.cursor()
    for name in ("01_create_tables.sql", "02_create_procedures.sql"):
        for batch in script_batches(os.path.join(REPO, "sql_scripts", name)):
            cur.execute(batch)
    # Gold may hold orphan transactions (e.g. CSV rows for accounts 22/23); the proc LEFT JOINs them.
    cur.execute("ALTER TABLE FactTransaction DROP CONSTRAINT FK_FactTransaction_DimAccount, "
                "FK_FactTransaction_DimBranch")
    for table, rows in tables.items():
        if rows:
            marks = ", ".join(["%s"] * len(rows[0]))
            cur.executemany(f"INSERT INTO {table} VALUES ({marks})", rows)
    read_back = {}
    for table, key in (("DimCustomer", "dim_customer"), ("DimAccount", "dim_account"),
                       ("FactTransaction", "fact_transaction")):
        cur.execute(f"SELECT * FROM {table}")
        read_back[key] = [tuple(r) for r in cur.fetchall()]
    return conn, read_back


def exec_proc(conn, param):
    cur = conn.cursor()
    cur.execute("EXEC sp_BalancePerCustomer @customer_name = %s", (param,))
    return [tuple(r) for r in cur.fetchall()]


def exec_report(conn):
    cur = conn.cursor()
    cur.execute("""
SET NOCOUNT ON;
CREATE TABLE #rpt (Seq INT IDENTITY, ParamCustomerName VARCHAR(100), CustomerName VARCHAR(100),
                   AccountType VARCHAR(50), InitialBalance MONEY, CurrentBalance MONEY);
DECLARE @n VARCHAR(100);
-- binary-distinct names: BIN2 still pads trailing spaces, so DATALENGTH keeps 'x' and 'x ' apart
DECLARE names CURSOR LOCAL FAST_FORWARD FOR
    SELECT DISTINCT CustomerName COLLATE Latin1_General_BIN2, DATALENGTH(CustomerName)
    FROM DimCustomer WHERE CustomerName IS NOT NULL;
DECLARE @len INT;
OPEN names; FETCH NEXT FROM names INTO @n, @len;
WHILE @@FETCH_STATUS = 0
BEGIN
    INSERT INTO #rpt (CustomerName, AccountType, InitialBalance, CurrentBalance) EXEC sp_BalancePerCustomer @n;
    UPDATE #rpt SET ParamCustomerName = @n WHERE ParamCustomerName IS NULL;
    FETCH NEXT FROM names INTO @n, @len;
END;
CLOSE names; DEALLOCATE names;
SELECT ParamCustomerName, CustomerName, AccountType, InitialBalance, CurrentBalance FROM #rpt;
DROP TABLE #rpt;""")
    return [tuple(r) for r in cur.fetchall()]


def sqlserver_ranks(args):
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute(f"""WITH n AS (SELECT TOP 255 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) n FROM sys.all_objects)
SELECT n, DENSE_RANK() OVER (ORDER BY CAST(CHAR(n) AS VARCHAR(1)) COLLATE {COLLATION}) FROM n ORDER BY n""")
        return tuple(r[1] for r in cur.fetchall())


# ---------------------------------------------------------------- datasets
def edge_tables():
    rows = fx.gold_rows()
    return {"DimBranch": [(1, "Kestrel Central", "Kestrel City")], "DimCustomer": rows["dim_customer"],
            "DimAccount": rows["dim_account"], "FactTransaction": rows["fact_transaction"]}


def ensure_sample_db(args):
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute("SELECT DB_ID('sample')")
        if cur.fetchone()[0] is not None:
            return
        if not args.container:
            raise SystemExit("database 'sample' missing: pass --container to restore data_sources/sample.bak")
        subprocess.run(["docker", "cp", os.path.join(REPO, "data_sources", "sample.bak"),
                        f"{args.container}:/tmp/sample.bak"], check=True)
        cur.execute("RESTORE DATABASE sample FROM DISK='/tmp/sample.bak' WITH "
                    "MOVE 'sample' TO '/var/opt/mssql/data/sample.mdf', "
                    "MOVE 'sample_log' TO '/var/opt/mssql/data/sample_log.ldf'")
        while cur.nextset():
            pass


def sample_tables(args):
    """Straight load of the raw sources into the DWH star schema (same rows reach both engines)."""
    import openpyxl

    ensure_sample_db(args)
    with connect(args, "sample") as conn:
        cur = conn.cursor()
        cur.execute("SELECT branch_id, branch_name, branch_location FROM branch")
        branches = [tuple(r) for r in cur.fetchall()]
        cur.execute("""SELECT c.customer_id, c.customer_name, c.address, ci.city_name, s.state_name,
                              TRY_CAST(c.age AS INT), c.gender, c.email
                       FROM customer c LEFT JOIN city ci ON ci.city_id = c.city_id
                       LEFT JOIN state s ON s.state_id = ci.state_id""")
        customers = [tuple(r) for r in cur.fetchall()]
        cur.execute("SELECT account_id, customer_id, account_type, CAST(balance AS MONEY), "
                    "CAST(date_opened AS DATE), status FROM account")
        accounts = [tuple(r) for r in cur.fetchall()]
        cur.execute("SELECT transaction_id, account_id, CAST(transaction_date AS DATETIME), "
                    "CAST(amount AS MONEY), transaction_type, branch_id FROM transaction_db")
        facts = {r[0]: tuple(r) for r in cur.fetchall()}
    with open(os.path.join(REPO, "data_sources", "transaction_csv.csv"), newline="") as handle:
        for r in csv.DictReader(handle):
            facts.setdefault(int(r["transaction_id"]), (
                int(r["transaction_id"]), int(r["account_id"]),
                dt.datetime.strptime(r["transaction_date"], "%d-%m-%Y %H:%M:%S"), Decimal(r["amount"]),
                r["transaction_type"], int(r["branch_id"])))
    sheet = openpyxl.load_workbook(os.path.join(REPO, "data_sources", "transaction_excel.xlsx")).active
    for r in list(sheet.iter_rows(values_only=True))[1:]:
        facts.setdefault(int(r[0]), (int(r[0]), int(r[1]), r[2], Decimal(r[3]), r[4], int(r[5])))
    return {"DimBranch": branches, "DimCustomer": customers, "DimAccount": accounts,
            "FactTransaction": [facts[k] for k in sorted(facts)]}


# ---------------------------------------------------------------- Spark side
def spark_dataset(spark, schema, read_back):
    fx.write_gold(spark, schema, read_back)
    return {
        "proc": lambda p: [tuple(r) for r in proc.run(spark, customer_name=p, catalog="spark_catalog",
                                                      gold_schema=schema).collect()],
        "report": lambda: (proc.materialise(spark, catalog="spark_catalog", gold_schema=schema,
                                            create_function=False),
                           [tuple(r) for r in spark.table(f"{schema}.{proc.REPORT_TABLE}").collect()])[1],
    }


def compare_dataset(name, args, spark, tables, params):
    conn, read_back = build_dwh(args, f"KestrelDWH_MBA4030_{name}", tables)
    dbx = spark_dataset(spark, f"kestrel_parity_mba_4030_{name}", read_back)
    results = []
    for p in params:
        sql_rows, dbx_rows = exec_proc(conn, p), dbx["proc"](p)
        results.append({"param": p, "sqlserver_rows": len(sql_rows), "databricks_rows": len(dbx_rows),
                        "sqlserver_checksum": checksum(sql_rows), "databricks_checksum": checksum(dbx_rows),
                        "match": checksum(sql_rows) == checksum(dbx_rows),
                        "_sql_rows": sql_rows})
    sql_rpt, dbx_rpt = exec_report(conn), dbx["report"]()
    report = {"sqlserver_rows": len(sql_rpt), "databricks_rows": len(dbx_rpt),
              "distinct_params": len({r[0] for r in sql_rpt}),
              "sqlserver_checksum": checksum(sql_rpt), "databricks_checksum": checksum(dbx_rpt),
              "match": checksum(sql_rpt) == checksum(dbx_rpt), "_sql_rows": sql_rpt}
    conn.close()
    return {"dataset": name, "row_counts": {k: len(v) for k, v in read_back.items()},
            "params": results, "report": report}


def fuzz(args, spark, n, seed):
    rng = random.Random(seed)
    word = lambda k: "".join(rng.choice(FUZZ_ALPHABET) for _ in range(rng.randint(0, k)))  # noqa: E731
    cases = []
    for i in range(n):
        s = word(8) + " " * rng.choice([0, 0, 0, 1, 2])
        p = word(6)
        if rng.random() < 0.5 and s:  # bias towards patterns that can match
            a = rng.randint(0, len(s))
            p = s[a:a + rng.randint(0, 4)]
            p = "".join(rng.choice(["_", "[" + c + "]", "[^" + c + "]", c.swapcase(), c, "%", c + "-z]["])
                        if rng.random() < 0.3 else c for c in p)
        cases.append((i, s, p))
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE #f (i INT PRIMARY KEY, s VARCHAR(200), p VARCHAR(100))")
        cur.executemany("INSERT INTO #f VALUES (%s, %s, %s)", cases)
        cur.execute("""SELECT i, CASE WHEN s LIKE '%' + p + '%' THEN 1 ELSE 0 END,
                              CASE WHEN s LIKE p THEN 1 ELSE 0 END, CASE WHEN s = p THEN 1 ELSE 0 END
                       FROM #f ORDER BY i""")
        oracle = {r[0]: tuple(r[1:]) for r in cur.fetchall()}
    df = spark.createDataFrame(cases, "i INT, s STRING, p STRING")
    got = {r[0]: tuple(int(x) for x in r[1:]) for r in df.selectExpr(
        "i",
        f"coalesce({proc.like_sql('s', 'p')}, false)",
        f"coalesce({proc.fold_sql('s')} RLIKE {proc.like_regex_sql('p', wrap_percent=False)}, false)",
        f"coalesce({proc.equals_ci_sql('s', 'p')}, false)").collect()}
    mismatches = [{"name": s, "pattern": p, "sqlserver": oracle[i], "databricks": got[i]}
                  for i, s, p in cases if oracle[i] != got[i]]
    matched = [sum(oracle[i][k] for i in oracle) for k in range(3)]
    return {"cases": n, "seed": seed, "sqlserver_true_counts": {"like_wrapped": matched[0], "like_bare": matched[1],
            "equals": matched[2]}, "mismatches": mismatches[:50], "mismatch_count": len(mismatches)}


def json_rows(rows):
    return [[canonical(v) if v is not None else None for v in r] for r in rows]


def write_outputs(summary, edge):
    expected = {"source": "SQL Server 2022 (SQL_Latin1_General_CP1_CI_AS) running sql_scripts/02_create_procedures.sql",
                "params": [{"param": r["param"], "rows": json_rows(r["_sql_rows"])} for r in edge["params"]],
                "report": json_rows(edge["report"]["_sql_rows"])}
    with open(os.path.join(HERE, "balance_per_customer_expected.json"), "w", encoding="utf-8") as h:
        json.dump(expected, h, ensure_ascii=False, indent=1)
        h.write("\n")
    strip = lambda d: {k: v for k, v in d.items() if not k.startswith("_")}  # noqa: E731
    for ds in summary["datasets"]:
        ds["params"] = [strip(r) for r in ds["params"]]
        ds["report"] = strip(ds["report"])
    with open(os.path.join(HERE, "balance_per_customer_report.json"), "w", encoding="utf-8") as h:
        json.dump(summary, h, ensure_ascii=False, indent=1)
        h.write("\n")
    lines = [
        "# Kestrel Bank — sp_BalancePerCustomer parity (SQL Server 2022 vs Databricks port)", "",
        f"- SQL Server: `{summary['sqlserver_version']}`, collation `{COLLATION}`",
        f"- Port: `databricks/src/kestrel_etl/procs/balance_per_customer.py` at `{summary['git_sha']}`",
        f"- Collation rank table matches SQL Server: **{summary['ranks_match']}**",
        f"- LIKE / `=` fuzz: **{summary['fuzz']['cases']} cases, {summary['fuzz']['mismatch_count']} mismatches** "
        f"(seed {summary['fuzz']['seed']}; SQL Server true counts {summary['fuzz']['sqlserver_true_counts']})", "",
    ]
    for ds in summary["datasets"]:
        ok = sum(r["match"] for r in ds["params"])
        lines += [f"## Dataset `{ds['dataset']}` — {ok}/{len(ds['params'])} parameters identical, "
                  f"report {'identical' if ds['report']['match'] else 'DIFFERENT'}", "",
                  f"Gold rows: {ds['row_counts']}", "",
                  "| @customer_name | SQL Server rows | Databricks rows | match |", "|---|---|---|---|"]
        for r in ds["params"]:
            shown = "NULL" if r["param"] is None else "`" + r["param"].replace("|", "\\|") \
                .replace(" ", "␠") + "`" if len(r["param"]) < 40 else f"`{r['param'][:12]}…` ({len(r['param'])} chars)"
            lines.append(f"| {shown} | {r['sqlserver_rows']} | {r['databricks_rows']} | "
                         f"{'yes' if r['match'] else '**NO**'} |")
        rp = ds["report"]
        lines += ["", f"`rpt_balance_per_customer`: {rp['distinct_params']} distinct names, SQL Server "
                  f"{rp['sqlserver_rows']} rows / Databricks {rp['databricks_rows']} rows, checksum "
                  f"`{rp['sqlserver_checksum'][:16]}…` vs `{rp['databricks_checksum'][:16]}…`", ""]
    with open(os.path.join(HERE, "balance_per_customer_report.md"), "w", encoding="utf-8") as h:
        h.write("\n".join(lines))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=os.environ.get("MSSQL_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("MSSQL_PORT", "1433")))
    parser.add_argument("--user", default=os.environ.get("MSSQL_USER", "sa"))
    parser.add_argument("--password", default=os.environ.get("MSSQL_SA_PASSWORD"))
    parser.add_argument("--container", default=None, help="docker container name, to restore sample.bak")
    parser.add_argument("--fuzz-cases", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=4030)
    args = parser.parse_args()

    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute("SELECT CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(50)), "
                    "CAST(SERVERPROPERTY('Collation') AS VARCHAR(100))")
        version, server_collation = cur.fetchone()
    assert server_collation == COLLATION, server_collation
    ranks = sqlserver_ranks(args)
    spark = fx.local_spark("kestrel-mba-4030-parity")
    summary = {
        "sqlserver_version": f"SQL Server 2022 {version}",
        "git_sha": subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=REPO, capture_output=True,
                                  text=True).stdout.strip(),
        "ranks_match": ranks == proc._RANKS,
        "fuzz": fuzz(args, spark, args.fuzz_cases, args.seed),
        "datasets": [compare_dataset("edge", args, spark, edge_tables(), fx.PARAMS),
                     compare_dataset("sample", args, spark, sample_tables(args), SAMPLE_PARAMS)],
    }
    edge = json.loads(json.dumps(summary["datasets"][0], default=str))
    edge["params"] = [dict(r, _sql_rows=o["_sql_rows"]) for r, o in zip(edge["params"], summary["datasets"][0]["params"])]
    edge["report"]["_sql_rows"] = summary["datasets"][0]["report"]["_sql_rows"]
    write_outputs(summary, edge)
    spark.stop()
    ok = (summary["ranks_match"] and summary["fuzz"]["mismatch_count"] == 0
          and all(r["match"] for ds in summary["datasets"] for r in ds["params"])
          and all(ds["report"]["match"] for ds in summary["datasets"]))
    print(json.dumps({"ok": ok, "ranks_match": summary["ranks_match"],
                      "fuzz_mismatches": summary["fuzz"]["mismatch_count"],
                      "fuzz_examples": summary["fuzz"]["mismatches"][:10],
                      "datasets": [{"dataset": ds["dataset"],
                                    "params_matched": f"{sum(r['match'] for r in ds['params'])}/{len(ds['params'])}",
                                    "mismatched": [r["param"] for r in ds["params"] if not r["match"]],
                                    "report": {k: ds["report"][k] for k in ("sqlserver_rows", "databricks_rows", "match")}}
                                   for ds in summary["datasets"]]}, ensure_ascii=False, indent=1, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
