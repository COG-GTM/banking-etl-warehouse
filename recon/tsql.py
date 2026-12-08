"""T-SQL implementation of the CONTRACT.md canonical row hash, computed inside SQL Server with HASHBYTES('SHA2_256').

Strings are hashed as UTF-8: the NVARCHAR row string is converted to VARCHAR under a *_UTF8 collation
(SQL Server 2019+) before HASHBYTES, so the bytes equal Python's/Spark's `str.encode("utf-8")`.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "databricks", "src"))

from kestrel_etl.recon.canonical import keyed_rows  # noqa: E402
from kestrel_etl.recon.spec import DATE, DECIMAL, INT, STRING, TIMESTAMP  # noqa: E402

UTF8 = "Latin1_General_100_BIN2_UTF8"
_CANON = {
    INT: "CONVERT(NVARCHAR(40), {c})",
    DECIMAL: "CONVERT(NVARCHAR(60), CAST({c} AS DECIMAL(38,4)))",
    DATE: "CONVERT(NVARCHAR(10), CAST({c} AS DATE), 23)",
    # Style 121 = yyyy-mm-dd hh:mi:ss.mmm[mmmm]; LEFT(...,23) truncates DATETIME2 to ms without rounding and the
    # '.000' pad covers DATETIME2(0). No CAST to DATETIME2: that would turn DATETIME .997 into .9966667.
    TIMESTAMP: "LEFT(CONVERT(NVARCHAR(30), {c}, 121) + N'.000', 23)",
    STRING: "REPLACE(REPLACE(REPLACE(REPLACE(CAST({c} AS NVARCHAR(MAX)), N'\\', N'\\\\'), N'|', N'\\|'), "
            "NCHAR(10), N'\\n'), NCHAR(13), N'\\r')",
}
_SQLTYPE = {INT: "BIGINT", DECIMAL: "DECIMAL(38,4)", DATE: "DATE", TIMESTAMP: "DATETIME2(7)",
            STRING: "NVARCHAR(4000)"}


def canonical_expr(column, ctype):
    return f"ISNULL({_CANON[ctype].format(c=f'[{column}]')}, N'\\N')"


def _sha(expr):
    return f"LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', CAST(({expr}) COLLATE {UTF8} AS VARCHAR(MAX))), 2))"


def _agg(col):
    inner = f"STRING_AGG(CAST({col} AS VARCHAR(MAX)), CHAR(10)) WITHIN GROUP (ORDER BY {col} COLLATE Latin1_General_BIN2)"
    return f"LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', ISNULL({inner}, '')), 2))"


def canonical_select(source, spec):
    """SELECT producing per-row canonical row string, key, row hash and per-column hashes."""
    canon = [canonical_expr(c, t) for c, t in spec.columns]
    row = " + N'|' + ".join(canon)
    key = " + N'|' + ".join(canonical_expr(k, dict(spec.columns)[k]) for k in spec.key) if spec.key else row
    hashes = ", ".join(f"{_sha(e)} AS h{i}" for i, e in enumerate(canon))
    return (f"SELECT {row} AS row_str, {key} AS key_str, {_sha(row)} AS row_hash, {hashes} FROM {source}")


def metrics_sql(source, spec, temp="#recon_canon"):
    """Two batches: materialise canonical rows once, then one STRING_AGG per scalar subquery (each has its own ordering)."""
    cols = ", ".join(f"(SELECT {_agg(f'h{i}')} FROM {temp}) AS col{i}" for i in range(len(spec.columns)))
    setup = (f"IF OBJECT_ID('tempdb..{temp}') IS NOT NULL DROP TABLE {temp}; "
             f"SELECT * INTO {temp} FROM ({canonical_select(source, spec)}) q;")
    return setup, (f"SELECT (SELECT COUNT(*) FROM {temp}) AS row_count, (SELECT {_agg('row_hash')} FROM {temp}) AS checksum, "
            f"{cols}")


def proc_into_temp_sql(spec, temp="#recon_proc"):
    """Batch that materialises a stored procedure result set into a temp table for hashing."""
    cols = ", ".join(f"[{c}] {_SQLTYPE[t]}" for c, t in spec.columns)
    create = f"IF OBJECT_ID('tempdb..{temp}') IS NOT NULL DROP TABLE {temp}; CREATE TABLE {temp} ({cols}); "
    if not spec.param:
        return create + f"INSERT INTO {temp} EXEC {spec.source};"
    col, name, values = spec.param
    result_cols = ", ".join(f"[{c}]" for c in spec.column_names if c != col)
    return (create + f"DECLARE @p NVARCHAR(4000); DECLARE recon_params CURSOR LOCAL FAST_FORWARD FOR {values}; "
            "OPEN recon_params; FETCH NEXT FROM recon_params INTO @p; WHILE @@FETCH_STATUS = 0 BEGIN "
            f"INSERT INTO {temp} ({result_cols}) EXEC {spec.source.split()[0]} @{name} = @p; "
            f"UPDATE {temp} SET [{col}] = @p WHERE [{col}] IS NULL; FETCH NEXT FROM recon_params INTO @p; END; "
            "CLOSE recon_params; DEALLOCATE recon_params;")


def connect(database="DWH"):
    import pymssql

    return pymssql.connect(
        server=os.environ.get("KESTREL_MSSQL_HOST", "localhost"),
        port=int(os.environ.get("KESTREL_MSSQL_PORT", "14332")),
        user=os.environ.get("KESTREL_MSSQL_USER", "sa"),
        password=os.environ["MSSQL_SA_PASSWORD"],
        database=database,
        autocommit=True,
    )


def tsql_metrics(conn, spec, row_limit=500, source=None):
    """Same dict shape as canonical.table_metrics, but every hash computed by SQL Server."""
    cur = conn.cursor()
    if source is None:
        if spec.kind == "proc":
            cur.execute(proc_into_temp_sql(spec))
            source = "#recon_proc"
        else:
            source = spec.source
    for batch in metrics_sql(source, spec):
        cur.execute(batch)
    row = cur.fetchone()
    result = {
        "row_count": int(row[0]),
        "checksum": row[1],
        "columns": {name: row[2 + i] for i, name in enumerate(spec.column_names)},
    }
    if result["row_count"] <= row_limit:
        cur.execute("SELECT key_str, row_str FROM #recon_canon")
        result["rows"] = keyed_rows(cur.fetchall())
    return result
