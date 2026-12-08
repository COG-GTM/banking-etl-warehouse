"""SQL Server oracle for Load_FactTransaction.

Restores data_sources/sample.bak in SQL Server 2022, creates the DWH from sql_scripts/01_create_tables.sql,
loads DimBranch/DimAccount (Load_DimBranch / Load_DimAccount are straight copies of dbo.branch / dbo.account),
stages the Excel cells decoded as bronze text and the CSV text untouched, then replays Load_FactTransaction in T-SQL:
typed inputs (rejects dropped) -> tUnite merge order -> tUniqRow first-seen -> TRUNCATE + row-by-row INSERT
with TRY/CATCH (tMSSqlOutput DIE_ON_ERROR=false, FKs enforced). Canonical row strings and SHA-256 hashes are
computed by SQL Server itself and written to tests/fixtures/fact_transaction_sqlserver.json, together with the
bronze-equivalent transaction_db / account / branch extracts used by the local tests.

Usage: python databricks/tests/oracle/fact_transaction_oracle.py   (needs docker)
"""
import json
import os
import secrets
import subprocess
import time
import sys

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
FIXTURES = os.path.join(REPO, "databricks", "tests", "fixtures")
CONTAINER = os.environ.get("KESTREL_ORACLE_CONTAINER", "kestrel_fact_oracle")
# Throwaway per-run sa password, handed to docker through the environment (never on a command line).
PASSWORD = os.environ.get("KESTREL_ORACLE_SA_PASSWORD") or f"Ko1!{secrets.token_hex(16)}"
ENV = {**os.environ, "MSSQL_SA_PASSWORD": PASSWORD, "SQLCMDPASSWORD": PASSWORD}
IMAGE = "mcr.microsoft.com/mssql/server:2022-latest"
sys.path.insert(0, os.path.join(REPO, "databricks", "tests"))
from fact_transaction_parity import EDGE_ROWS, csv_rows, excel_rows  # noqa: E402


def sqlcmd(query=None, db="master", script=None):
    cmd = ["docker", "exec", "-e", "SQLCMDPASSWORD", CONTAINER, "/opt/mssql-tools18/bin/sqlcmd", "-C",
           "-S", "127.0.0.1", "-l", "5", "-U", "sa", "-d", db, "-b", "-y", "0", "-f", "65001"]
    cmd += ["-i", script] if script else ["-Q", "SET NOCOUNT ON; " + query]
    lines = subprocess.run(cmd, check=True, capture_output=True, text=True, encoding="utf-8",
                           env=ENV).stdout.splitlines()
    if len(lines) > 1 and set(lines[1].strip()) == {"-"}:
        lines = lines[2:]  # result-set header (-h -1 cannot be combined with -y 0)
    return "\n".join(lines)


def start():
    subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", CONTAINER, "--network", "none", "-e", "ACCEPT_EULA=Y",
                    "-e", "MSSQL_SA_PASSWORD",
                    "-v", f"{REPO}/data_sources:/data:ro", "-v", f"{REPO}/sql_scripts:/sql:ro", IMAGE],
                   check=True, capture_output=True, env=ENV)
    for _ in range(60):
        try:
            sqlcmd("SELECT 1")
            return
        except subprocess.CalledProcessError:
            time.sleep(2)
    raise RuntimeError("SQL Server did not start")


def lit(v):
    if v is None:
        return "NULL"
    quoted = "N'" + str(v).replace("'", "''") + "'"
    return quoted.replace("\r", "' + CHAR(13) + '").replace("\n", "' + CHAR(10) + '")


REPLAY = r"""
SET NOCOUNT ON;
IF OBJECT_ID('tempdb..#typed') IS NOT NULL DROP TABLE #typed;
SELECT merge_order, row_order, src,
       {int_transaction_id} AS transaction_id, {int_account_id} AS account_id,
       transaction_date, {int_amount} AS amount, transaction_type, {int_branch_id} AS branch_id,
       raw_date, account_id AS raw_account_id, amount AS raw_amount, branch_id AS raw_branch_id
INTO #typed FROM (
    SELECT 1, 0, 'transaction_db', CAST(transaction_id AS VARCHAR(50)), CAST(account_id AS VARCHAR(50)),
           CAST(transaction_date AS DATETIME2(7)), CAST(amount AS VARCHAR(50)), transaction_type,
           CAST(branch_id AS VARCHAR(50)), CONVERT(VARCHAR(30), transaction_date, 120)
    FROM sample.dbo.transaction_db
    UNION ALL
    SELECT 2, row_order, 'transaction_excel', transaction_id, account_id,
           CASE WHEN transaction_date LIKE '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]'
                THEN TRY_CONVERT(DATETIME2(3), transaction_date, 120)
                WHEN transaction_date LIKE '[0-9][0-9]-[0-9][0-9]-[0-9][0-9][0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]'
                THEN TRY_CONVERT(DATETIME2(3), transaction_date, 105) END,
           amount, transaction_type, branch_id, transaction_date
    FROM dbo.stg_transaction_excel
    UNION ALL
    SELECT 3, row_order, 'transaction_csv', transaction_id, account_id,
           TRY_CONVERT(DATETIME2(3), transaction_date, 105), amount, transaction_type, branch_id, transaction_date
    FROM dbo.stg_transaction_csv
) u(merge_order, row_order, src, transaction_id, account_id, transaction_date, amount, transaction_type, branch_id, raw_date);

-- input REJECT flows: untypable rows never reach tUnite
DELETE FROM #typed WHERE transaction_id IS NULL OR (transaction_date IS NULL AND NULLIF(raw_date, '') IS NOT NULL)
    OR (account_id IS NULL AND NULLIF(raw_account_id, '') IS NOT NULL)
    OR (amount IS NULL AND NULLIF(raw_amount, '') IS NOT NULL)
    OR (branch_id IS NULL AND NULLIF(raw_branch_id, '') IS NOT NULL);

TRUNCATE TABLE dbo.FactTransaction;
IF OBJECT_ID('dbo.oracle_reject') IS NOT NULL DROP TABLE dbo.oracle_reject;
CREATE TABLE dbo.oracle_reject (transaction_id INT, src VARCHAR(30), reason VARCHAR(400));

DECLARE @id INT, @acc INT, @dt DATETIME2(7), @amt INT, @ty VARCHAR(50), @br INT, @src VARCHAR(30), @rn BIGINT;
DECLARE c CURSOR LOCAL FAST_FORWARD FOR
    SELECT transaction_id, account_id, transaction_date, amount, transaction_type, branch_id, src,
           ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY merge_order, row_order)
    FROM #typed ORDER BY merge_order, row_order, transaction_id;
OPEN c;
FETCH NEXT FROM c INTO @id, @acc, @dt, @amt, @ty, @br, @src, @rn;
WHILE @@FETCH_STATUS = 0
BEGIN
    IF @rn > 1
        INSERT dbo.oracle_reject VALUES (@id, @src, 'duplicate_transaction_id');
    ELSE
        BEGIN TRY
            INSERT dbo.FactTransaction (TransactionID, AccountID, TransactionDate, Amount, TransactionType, BranchID)
            VALUES (@id, @acc, @dt, @amt, @ty, @br);
        END TRY
        BEGIN CATCH
            INSERT dbo.oracle_reject VALUES (@id, @src, ERROR_MESSAGE());
        END CATCH;
    FETCH NEXT FROM c INTO @id, @acc, @dt, @amt, @ty, @br, @src, @rn;
END;
CLOSE c; DEALLOCATE c;
""".format(**{
    # Talend id_Integer: whole numbers only; a trailing ".0" (Excel numeric cell text) is accepted.
    f"int_{c}": f"TRY_CONVERT(INT, CASE WHEN {c} LIKE '%.%' AND SUBSTRING({c}, CHARINDEX('.', {c}) + 1, 50) "
                f"NOT LIKE '%[^0]%' THEN LEFT({c}, CHARINDEX('.', {c}) - 1) ELSE NULLIF({c}, '') END)"
    for c in ("transaction_id", "account_id", "amount", "branch_id")
})

CANON = r"""(
    SELECT TransactionID, row_string, LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256',
        CAST(CAST(row_string AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2_UTF8 AS VARCHAR(MAX))), 2)) AS row_hash
    FROM (SELECT TransactionID, CONCAT_WS('|',
        CAST(TransactionID AS VARCHAR(20)),
        COALESCE(CAST(AccountID AS VARCHAR(20)), '\N'),
        COALESCE(CONVERT(VARCHAR(23), TransactionDate, 121), '\N'),
        COALESCE(CONVERT(VARCHAR(40), CAST(Amount AS DECIMAL(19,4))), '\N'),
        COALESCE(REPLACE(REPLACE(REPLACE(REPLACE(TransactionType, '\', '\\'), '|', '\|'),
                                 CHAR(10), '\n'), CHAR(13), '\r'), '\N'),
        COALESCE(CAST(BranchID AS VARCHAR(20)), '\N')) AS row_string
    FROM dbo.{table}) c
)"""

EXPORT = r"""
SET NOCOUNT ON;
SELECT (
    SELECT
        (SELECT TransactionID, row_string, row_hash FROM {fact} h ORDER BY TransactionID FOR JSON PATH) AS rows,
        (SELECT transaction_id, src, reason FROM dbo.oracle_reject ORDER BY transaction_id, src FOR JSON PATH) AS rejects,
        (SELECT LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256',
            STRING_AGG(CAST(row_hash AS VARCHAR(MAX)), CHAR(10)) WITHIN GROUP (ORDER BY row_hash)), 2)) FROM {fact} h)
            AS table_checksum,
        (SELECT COUNT(*) FROM {fact} h) AS row_count,
        (SELECT TransactionID, row_string, row_hash FROM {edge} e ORDER BY TransactionID FOR JSON PATH) AS edge_rows
    FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
""".format(fact=CANON.format(table="FactTransaction"), edge=CANON.format(table="oracle_edge"))



def main():
    start()
    sqlcmd("RESTORE DATABASE sample FROM DISK='/data/sample.bak' WITH MOVE 'sample' TO "
           "'/var/opt/mssql/data/sample.mdf', MOVE 'sample_log' TO '/var/opt/mssql/data/sample_log.ldf'")
    sqlcmd(script="/sql/01_create_tables.sql")
    sqlcmd("INSERT DimBranch SELECT branch_id, branch_name, branch_location FROM sample.dbo.branch;"
           "INSERT DimAccount SELECT account_id, customer_id, account_type, balance, date_opened, status "
           "FROM sample.dbo.account;", db="DWH")
    cols = "row_order INT, transaction_id VARCHAR(50), account_id VARCHAR(50), transaction_date VARCHAR(50), " \
           "amount VARCHAR(50), transaction_type VARCHAR(50), branch_id VARCHAR(50)"
    inserts = [f"CREATE TABLE stg_transaction_excel ({cols}); CREATE TABLE stg_transaction_csv ({cols});"]
    for table, rows in (("stg_transaction_excel", excel_rows()), ("stg_transaction_csv", csv_rows())):
        for i, r in enumerate(rows, start=1):
            inserts.append(f"INSERT {table} VALUES ({i}, {', '.join(lit(v) for v in r)});")
    sqlcmd(" ".join(inserts), db="DWH")
    sqlcmd(REPLAY, db="DWH")
    # Contract edge cases: stored through a DATETIME/MONEY copy of FactTransaction (no FKs).
    edge = ["CREATE TABLE oracle_edge (TransactionID INT, AccountID INT, TransactionDate DATETIME, Amount MONEY, "
            "TransactionType VARCHAR(50), BranchID INT);"]
    for r in EDGE_ROWS:
        i, acc, d, amt, ty, br = (lit(v) for v in r)
        edge.append(f"INSERT oracle_edge VALUES ({i}, {acc}, CAST({d} AS DATETIME2(7)), {amt}, {ty}, {br});")
    sqlcmd(" ".join(edge), db="DWH")
    result = json.loads("".join(sqlcmd(EXPORT, db="DWH").split("\n")))
    result["source"] = ("SQL Server 2022 (" + IMAGE + "), sample.bak restored, 01_create_tables.sql, "
                        "T-SQL replay of Load_FactTransaction (tests/oracle/fact_transaction_oracle.py)")

    os.makedirs(FIXTURES, exist_ok=True)
    with open(os.path.join(FIXTURES, "fact_transaction_sqlserver.json"), "w") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
    extracts = {
        "bronze_transaction_db.csv": "SELECT CONCAT_WS(',', transaction_id, account_id, "
                                     "CONVERT(VARCHAR(27), CAST(transaction_date AS DATETIME2(7)), 121), amount, transaction_type, branch_id) "
                                     "FROM sample.dbo.transaction_db ORDER BY transaction_id",
        "bronze_account_keys.csv": "SELECT account_id FROM sample.dbo.account ORDER BY 1",
        "bronze_branch_keys.csv": "SELECT branch_id FROM sample.dbo.branch ORDER BY 1",
    }
    headers = {"bronze_transaction_db.csv": "transaction_id,account_id,transaction_date,amount,transaction_type,branch_id",
               "bronze_account_keys.csv": "account_id", "bronze_branch_keys.csv": "branch_id"}
    for name, q in extracts.items():
        lines = [line for line in sqlcmd(q).splitlines() if line.strip()]
        with open(os.path.join(FIXTURES, name), "w") as f:
            f.write("\n".join([headers[name]] + lines) + "\n")
    print(json.dumps({"row_count": result["row_count"], "table_checksum": result["table_checksum"],
                      "rejects": result.get("rejects", [])}, indent=2))
    if not os.environ.get("KESTREL_ORACLE_KEEP"):
        subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)


if __name__ == "__main__":
    main()
