"""SQL Server 2022 oracle for the sp_BalancePerCustomer port (MBA-4030).

Runs the repo's own sql_scripts/01_create_tables.sql + 02_create_procedures.sql in a
mcr.microsoft.com/mssql/server:2022-latest container (default collation
SQL_Latin1_General_CP1_CI_AS) and proves the Databricks port returns identical results:

1. collation ranks: the committed ``_RANKS`` table equals SQL Server's ordering of CHAR(1..255);
2. fuzz: ``name LIKE '%' + p + '%'``, bare ``name LIKE p`` and ``name = p`` on random
   Windows-1252 strings (wildcards, brackets, ranges, accents, case, trailing spaces);
3. procedure parity on two datasets loaded identically into SQL Server and local Spark:
   ``edge`` (tests/balance_per_customer_fixture.py) and ``oracle`` (the Talend-replayed gold in
   recon/oracle/output), comparing ``EXEC sp_BalancePerCustomer`` with ``run()`` per parameter
   (including NVARCHAR parameters that SQL Server best-fits to VARCHAR(100)) and a cursor over
   every ``SELECT DISTINCT CustomerName`` value with ``rpt_balance_per_customer``, using the
   CONTRACT.md canonical row hash; the ``oracle`` report must also equal the foundation's
   recon/oracle/output/sp_BalancePerCustomer.json table checksum;
4. the committed NVARCHAR -> VARCHAR best-fit table equals SQL Server's ``CAST(NCHAR(n) AS VARCHAR(1))``.

Writes tests/parity/balance_per_customer_expected.json (edge dataset oracle output used by the
local pytest suite) and tests/parity/balance_per_customer_report.{json,md}.

Usage (SQL Server on localhost:1433, SA password in $MSSQL_SA_PASSWORD):
  python databricks/tests/parity/balance_per_customer_sqlserver.py
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import random
import re
import subprocess
import tempfile
import sys
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
TESTS = os.path.dirname(HERE)
REPO = os.path.dirname(os.path.dirname(TESTS))
sys.path[:0] = [os.path.join(os.path.dirname(TESTS), "src"), TESTS]

import balance_per_customer_fixture as fx  # noqa: E402
from kestrel_etl import utils  # noqa: E402
from kestrel_etl.procs import balance_per_customer as proc  # noqa: E402
from kestrel_etl.procs.balance_per_customer_cp1252 import BEST_FIT_FROM, BEST_FIT_TO  # noqa: E402

COLLATION = "SQL_Latin1_General_CP1_CI_AS"
ORACLE_PARAMS = [
    "Shelly", "shelly", "SHELLY JUWITA", "juwita", "Malik", "MALIKA", "malika c", "a", "A", "rio ",
    "Rio W", "wijaya ", "an", "[A-C]%", "_i_", "[^a-z]", "Ratna Sariasih", "ratna  sariasih", "", None,
    "nobody", "ＳＨＥＬＬＹ", "Ŝhelly", "Bōbi",
]
FUZZ_ALPHABET = list("aAáÁbBcCeEéÉzZ-^[]%_ '\\ßÿŸæÆ!,0")
FUZZ_PATTERN_EXTRA = list("ＡａĀāŁłŒ‘’Ⓐ中😀")  # pattern-only: SQL Server converts them to VARCHAR


# ---------------------------------------------------------------- canonical hash (CONTRACT.md)
STRING_ESCAPES = str.maketrans({"\\": "\\\\", "|": "\\|", "\n": "\\n", "\r": "\\r"})


def canonical(value):
    if value is None:
        return "\\N"
    if isinstance(value, Decimal):
        return f"{value.quantize(Decimal('0.0001')):f}"
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S.") + f"{round(value.microsecond / 1000):03d}"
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

    return pymssql.connect(args.host, args.user, os.environ["MSSQL_SA_PASSWORD"], database, port=args.port,
                           autocommit=True)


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
    for table in fx.GOLD_TABLES:
        cur.execute(f"SELECT * FROM {table}")
        read_back[table] = [tuple(r) for r in cur.fetchall()]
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
-- one value per SELECT DISTINCT CustomerName group (collation-equal), shortest then binary-smallest spelling
DECLARE names CURSOR LOCAL FAST_FORWARD FOR
    SELECT CustomerName FROM (
        SELECT CustomerName, ROW_NUMBER() OVER (PARTITION BY CustomerName ORDER BY DATALENGTH(CustomerName),
               CAST(CustomerName AS NVARCHAR(100)) COLLATE Latin1_General_BIN2) AS rn
        FROM DimCustomer WHERE CustomerName IS NOT NULL) g
    WHERE rn = 1;
OPEN names; FETCH NEXT FROM names INTO @n;
WHILE @@FETCH_STATUS = 0
BEGIN
    INSERT INTO #rpt (CustomerName, AccountType, InitialBalance, CurrentBalance) EXEC sp_BalancePerCustomer @n;
    UPDATE #rpt SET ParamCustomerName = @n WHERE ParamCustomerName IS NULL;
    FETCH NEXT FROM names INTO @n;
END;
CLOSE names; DEALLOCATE names;
SELECT ParamCustomerName, CustomerName, AccountType, InitialBalance, CurrentBalance FROM #rpt;
DROP TABLE #rpt;""")
    rows = [tuple(r) for r in cur.fetchall()]
    cur.execute("SELECT COUNT(*) FROM (SELECT DISTINCT CustomerName FROM DimCustomer WHERE CustomerName IS NOT NULL) d")
    return rows, cur.fetchone()[0]


def sqlserver_ranks(args):
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute(f"""WITH n AS (SELECT TOP 255 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) n FROM sys.all_objects)
SELECT n, DENSE_RANK() OVER (ORDER BY CAST(CHAR(n) AS VARCHAR(1)) COLLATE {COLLATION}) FROM n ORDER BY n""")
        return tuple(r[1] for r in cur.fetchall())


# ---------------------------------------------------------------- datasets
def sqlserver_best_fit(args):
    """{code point: VARCHAR char} for every BMP code point outside Windows-1252 that does not become '?'."""
    with connect(args) as conn:
        cur = conn.cursor()
        cur.execute("""WITH n AS (SELECT TOP 65535 ROW_NUMBER() OVER (ORDER BY (SELECT 1)) n
                                  FROM sys.all_objects a CROSS JOIN sys.all_objects b)
                       SELECT n, ASCII(CAST(NCHAR(n) AS VARCHAR(1))) FROM n WHERE n < 55296 OR n > 57343""")
        rows = cur.fetchall()
    cp1252 = {proc.cp1252_char(b) for b in range(256)}
    return {n: proc.cp1252_char(b) for n, b in rows if chr(n) not in cp1252 and b != ord("?")}


# ---------------------------------------------------------------- Spark side
def spark_dataset(spark, gold, read_back):
    fx.write_gold(spark, gold, read_back)
    return {
        "proc": lambda p: [tuple(r) for r in proc.run(spark, customer_name=p, gold_schema=gold,
                                                      materialise_outputs=False).collect()],
        "report": lambda: (proc.materialise(spark, gold_schema=gold, register_function=False),
                           [tuple(r) for r in spark.table(f"{gold}.{proc.REPORT_TABLE}").collect()])[1],
    }


def compare_dataset(name, args, spark, tables, params):
    conn, read_back = build_dwh(args, f"KestrelDWH_MBA4030_{name}", tables)
    dbx = spark_dataset(spark, f"spark_catalog.kestrel_parity_mba_4030_{name}", read_back)
    results = []
    for p in params:
        sql_rows, dbx_rows = exec_proc(conn, p), dbx["proc"](p)
        results.append({"param": p, "sqlserver_rows": len(sql_rows), "databricks_rows": len(dbx_rows),
                        "sqlserver_checksum": checksum(sql_rows), "databricks_checksum": checksum(dbx_rows),
                        "match": checksum(sql_rows) == checksum(dbx_rows),
                        "_sql_rows": sql_rows})
    (sql_rpt, distinct_names), dbx_rpt = exec_report(conn), dbx["report"]()
    report = {"sqlserver_rows": len(sql_rpt), "databricks_rows": len(dbx_rpt),
              "distinct_customer_names": distinct_names,
              "distinct_params": len({r[0] for r in sql_rpt}),
              "sqlserver_checksum": checksum(sql_rpt), "databricks_checksum": checksum(dbx_rpt),
              "match": checksum(sql_rpt) == checksum(dbx_rpt), "_sql_rows": sql_rpt}
    if name == "oracle":
        with open(os.path.join(REPO, "recon", "oracle", "output", "sp_BalancePerCustomer.json"), encoding="utf-8") as h:
            report["recon_oracle_checksum"] = json.load(h)["table_checksum"]
        report["databricks_proc_columns_checksum"] = checksum([r[1:] for r in dbx_rpt])
        report["match"] = report["match"] and report["recon_oracle_checksum"] == report["databricks_proc_columns_checksum"]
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
        if rng.random() < 0.2:
            p += rng.choice(FUZZ_PATTERN_EXTRA)
        if rng.random() < 0.5 and s:  # bias towards patterns that can match
            a = rng.randint(0, len(s))
            p = s[a:a + rng.randint(0, 4)]
            p = "".join(rng.choice(["_", "[" + c + "]", "[^" + c + "]", c.swapcase(), c, "%", c + "-z][",
                                    chr(ord(c) + 0xFEE0) if "!" <= c <= "~" else c])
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
        f"coalesce({proc.equals_ci_sql('s', proc.varchar_sql('p'))}, false)").collect()}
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
        f"- NVARCHAR -> VARCHAR best-fit table matches SQL Server: **{summary['best_fit_match']}**",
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
        lines += ["", f"`rpt_balance_per_customer`: {rp['distinct_customer_names']} `SELECT DISTINCT CustomerName` values "
                  f"({rp['distinct_params']} with rows), SQL Server "
                  f"{rp['sqlserver_rows']} rows / Databricks {rp['databricks_rows']} rows, checksum "
                  f"`{rp['sqlserver_checksum'][:16]}…` vs `{rp['databricks_checksum'][:16]}…`", ""]
        if "recon_oracle_checksum" in rp:
            lines += [f"Proc columns vs recon/oracle/output/sp_BalancePerCustomer.json: `{rp['recon_oracle_checksum'][:16]}…` "
                      f"vs `{rp['databricks_proc_columns_checksum'][:16]}…`", ""]
    with open(os.path.join(HERE, "balance_per_customer_report.md"), "w", encoding="utf-8") as h:
        h.write("\n".join(lines))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=os.environ.get("MSSQL_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("MSSQL_PORT", "1433")))
    parser.add_argument("--user", default=os.environ.get("MSSQL_USER", "sa"))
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
    best_fit = sqlserver_best_fit(args)
    spark = utils.get_spark("local", warehouse_dir=tempfile.mkdtemp(prefix="kestrel_mba_4030_"))
    summary = {
        "sqlserver_version": f"SQL Server 2022 {version}",
        "git_sha": subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=REPO, capture_output=True,
                                  text=True).stdout.strip(),
        "ranks_match": ranks == proc._RANKS,
        "best_fit_match": best_fit == dict(zip(map(ord, BEST_FIT_FROM), BEST_FIT_TO)),
        "fuzz": fuzz(args, spark, args.fuzz_cases, args.seed),
        "datasets": [compare_dataset("edge", args, spark, fx.edge_tables(), fx.PARAMS),
                     compare_dataset("oracle", args, spark, fx.oracle_tables(), ORACLE_PARAMS)],
    }
    edge = json.loads(json.dumps(summary["datasets"][0], default=str))
    edge["params"] = [dict(r, _sql_rows=o["_sql_rows"]) for r, o in zip(edge["params"], summary["datasets"][0]["params"])]
    edge["report"]["_sql_rows"] = summary["datasets"][0]["report"]["_sql_rows"]
    write_outputs(summary, edge)
    spark.stop()
    ok = (summary["ranks_match"] and summary["best_fit_match"] and summary["fuzz"]["mismatch_count"] == 0
          and all(r["match"] for ds in summary["datasets"] for r in ds["params"])
          and all(ds["report"]["match"] for ds in summary["datasets"]))
    print(json.dumps({"ok": ok, "ranks_match": summary["ranks_match"], "best_fit_match": summary["best_fit_match"],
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
