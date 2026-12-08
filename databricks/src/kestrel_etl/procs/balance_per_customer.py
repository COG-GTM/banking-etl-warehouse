"""Port of ``sp_BalancePerCustomer(@customer_name VARCHAR(100))`` (sql_scripts/02_create_procedures.sql).

The legacy procedure runs under SQL Server's default collation ``SQL_Latin1_General_CP1_CI_AS``.
Databricks compares strings in binary, so every string comparison of the procedure is rewritten
to reproduce that collation:

* every Windows-1252 character is folded to a private-use character whose code point is its
  collation rank (``_RANKS``, read from SQL Server 2022), so equal-under-collation characters
  become identical and collation order becomes code point order (case-insensitive,
  accent-sensitive, collation-ordered ``[a-c]`` ranges);
* ``LIKE '%' + @customer_name + '%'`` is translated to an anchored regular expression over the
  folded name: ``%``, ``_``, ``[set]``, ``[^set]``, ``[x-y]`` (reversed ranges match nothing,
  ``[]`` matches nothing, ``[^]`` matches any character, an unclosed ``[`` never matches), all
  other characters literal (T-SQL has no default escape character); trailing spaces of the
  matched name are ignored, trailing spaces of the parameter are significant;
* ``@customer_name`` is truncated to 100 characters like a ``VARCHAR(100)`` parameter and a NULL
  parameter returns no rows;
* ``Status = 'active'`` and ``TransactionType = 'Deposit'`` ignore case and trailing spaces only.

The same SQL text backs ``run`` (DataFrame), ``rpt_balance_per_customer`` and the Unity Catalog
SQL table function ``sp_balance_per_customer``.
"""

from kestrel_etl.config import CATALOG, resolve_prefix

OUTPUT_COLUMNS = ("CustomerName", "AccountType", "InitialBalance", "CurrentBalance")
REPORT_TABLE = "rpt_balance_per_customer"
FUNCTION_NAME = "sp_balance_per_customer"
PARAM_MAX_LENGTH = 100

# DENSE_RANK of CHAR(1..255) ORDER BY ... COLLATE SQL_Latin1_General_CP1_CI_AS on SQL Server 2022
# (regenerate/verify with tests/parity/balance_per_customer_sqlserver.py).
_RANKS = (
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
    27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 132, 133,
    134, 135, 136, 137, 138, 139, 140, 141, 48, 49, 50, 51, 52, 53, 54, 142, 150, 151, 153, 154,
    159, 160, 161, 162, 167, 168, 169, 170, 171, 173, 180, 181, 182, 183, 185, 186, 191, 192, 193,
    194, 197, 55, 56, 57, 58, 59, 60, 142, 150, 151, 153, 154, 159, 160, 161, 162, 167, 168, 169,
    170, 171, 173, 180, 181, 182, 183, 185, 186, 191, 192, 193, 194, 197, 61, 62, 63, 64, 65, 66,
    67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90,
    91, 92, 93, 94, 95, 96, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110,
    111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129,
    143, 144, 145, 146, 147, 148, 149, 152, 155, 156, 157, 158, 163, 164, 165, 166, 198, 172, 174,
    175, 176, 177, 178, 130, 179, 187, 188, 189, 190, 195, 199, 184, 143, 144, 145, 146, 147, 148,
    149, 152, 155, 156, 157, 158, 163, 164, 165, 166, 198, 172, 174, 175, 176, 177, 178, 131, 179,
    187, 188, 189, 190, 195, 199, 196,
)
_PUA_BASE = 0xE000


def cp1252_char(byte):
    """Unicode character SQL Server stores for a Windows-1252 byte (undefined bytes map to U+00xx)."""
    try:
        return bytes([byte]).decode("cp1252")
    except UnicodeDecodeError:
        return chr(byte)


def _sql_unicode_literal(text):
    return "'" + "".join(f"\\u{ord(ch):04X}" for ch in text) + "'"


_FOLD_FROM = _sql_unicode_literal("".join(cp1252_char(b) for b in range(1, 256)))
_FOLD_TO = _sql_unicode_literal("".join(chr(_PUA_BASE + r) for r in _RANKS))
_FOLDED_SPACE = _sql_unicode_literal(chr(_PUA_BASE + _RANKS[ord(" ") - 1]))


def fold_sql(expr):
    return f"translate({expr}, {_FOLD_FROM}, {_FOLD_TO})"


def equals_ci_sql(left_expr, right_expr):
    """``left = right`` under SQL_Latin1_General_CP1_CI_AS (case-insensitive, trailing spaces padded away)."""
    return f"({fold_sql(f'rtrim({left_expr})')} = {fold_sql(f'rtrim({right_expr})')})"


def like_regex_sql(param_expr, wrap_percent=True):
    """Regex (over folded text) equivalent to ``LIKE '%' + CAST(param AS VARCHAR(100)) + '%'``
    (or to a bare ``LIKE param`` when ``wrap_percent`` is False)."""
    pattern = f"concat('%', substr({param_expr}, 1, {PARAM_MAX_LENGTH}), '%')" if wrap_percent else param_expr
    tokens = f"regexp_extract_all({pattern}, '(?s)\\\\[[^\\\\]]*\\\\]|\\\\[.*|.', 0)"
    set_body = "substr(tok, 2, length(tok) - 2)"
    negated = f"startswith({set_body}, '^')"
    items = (
        f"regexp_extract_all(CASE WHEN {negated} THEN substr({set_body}, 2) ELSE {set_body} END,"
        " '(?s).-.|.', 0)"
    )
    lo, hi = fold_sql("substr(itm, 1, 1)"), fold_sql("substr(itm, 3, 1)")
    item_regex = (
        f"CASE WHEN length(itm) = 3 THEN CASE WHEN {lo} <= {hi} THEN concat({lo}, '-', {hi}) ELSE '' END"
        f" ELSE {fold_sql('itm')} END"
    )
    class_body = f"array_join(transform({items}, itm -> {item_regex}), '')"
    set_regex = (
        f"CASE WHEN {class_body} = '' THEN CASE WHEN {negated} THEN '.' ELSE '(?!)' END"
        f" ELSE concat('[', CASE WHEN {negated} THEN '^' ELSE '' END, {class_body}, ']') END"
    )
    token_regex = (
        "CASE WHEN tok = '%' THEN '.*' WHEN tok = '_' THEN '.'"
        " WHEN startswith(tok, '[') AND NOT endswith(tok, ']') THEN '(?!)'"
        f" WHEN startswith(tok, '[') THEN {set_regex}"
        f" ELSE {fold_sql('tok')} END"
    )
    # Literals are folded to private-use code points, so ".*" only ever comes from '%'. Runs of '%'
    # collapse to one ".*"; every '%'-separated segment is fixed-width, so its leftmost match is
    # optimal and the inner segments can be atomic (no exponential backtracking on '%a%b%c...').
    body = f"regexp_replace(array_join(transform({tokens}, tok -> {token_regex}), ''), '(\\\\.\\\\*)+', '.*')"
    tail = f"concat(element_at(segs, -1), {_FOLDED_SPACE}, '*$')"
    return (
        f"transform(array(split({body}, '\\\\.\\\\*', -1)), segs -> CASE WHEN size(segs) = 1"
        f" THEN concat('(?s)^', {tail})"
        f" ELSE concat('(?s)^', segs[0], array_join(transform(slice(segs, 2, size(segs) - 2),"
        f" seg -> concat('(?>.*?', seg, ')')), ''), '.*', {tail}) END)[0]"
    )


def like_sql(name_expr, param_expr):
    return f"({fold_sql(name_expr)} RLIKE {like_regex_sql(param_expr)})"


def _gold(catalog, gold_schema, name):
    return f"`{catalog}`.`{gold_schema}`.`{name}`"


def _balances_sql(catalog, gold_schema):
    is_deposit = equals_ci_sql("TransactionType", "'Deposit'")
    is_active = equals_ci_sql("a.Status", "'active'")
    signed_amount = f"CASE WHEN {is_deposit} THEN Amount ELSE -Amount END"
    return f"""
    WITH TransactionSummary AS (
        SELECT AccountID, SUM({signed_amount}) AS TotalTransactionAmount
        FROM {_gold(catalog, gold_schema, 'fact_transaction')}
        GROUP BY AccountID
    ),
    ActiveBalances AS (
        SELECT
            c.CustomerName,
            a.AccountType,
            CAST(a.Balance AS DECIMAL(19,4)) AS InitialBalance,
            CAST(a.Balance + coalesce(ts.TotalTransactionAmount, 0) AS DECIMAL(19,4)) AS CurrentBalance
        FROM {_gold(catalog, gold_schema, 'dim_customer')} c
        JOIN {_gold(catalog, gold_schema, 'dim_account')} a ON c.CustomerID = a.CustomerID
        LEFT JOIN TransactionSummary ts ON a.AccountID = ts.AccountID
        WHERE {is_active}
    )"""


def proc_sql(catalog, gold_schema, param_expr):
    """SELECT returning the procedure result set for one ``param_expr`` (SQL expression)."""
    return (
        _balances_sql(catalog, gold_schema)
        + f"""
    SELECT CustomerName, AccountType, InitialBalance, CurrentBalance
    FROM ActiveBalances
    WHERE {like_sql('CustomerName', param_expr)}"""
    )


def report_sql(catalog, gold_schema):
    """Union of the procedure output for every distinct (binary) DimCustomer.CustomerName."""
    return (
        _balances_sql(catalog, gold_schema)
        + f""",
    Params AS (
        SELECT ParamCustomerName, {like_regex_sql('ParamCustomerName')} AS NamePattern
        FROM (SELECT DISTINCT CustomerName AS ParamCustomerName
              FROM {_gold(catalog, gold_schema, 'dim_customer')}
              WHERE CustomerName IS NOT NULL)
    )
    SELECT p.ParamCustomerName, b.CustomerName, b.AccountType, b.InitialBalance, b.CurrentBalance
    FROM Params p
    JOIN ActiveBalances b ON {fold_sql('b.CustomerName')} RLIKE p.NamePattern"""
    )


def function_ddl(catalog, gold_schema):
    return f"""CREATE OR REPLACE FUNCTION {_gold(catalog, gold_schema, FUNCTION_NAME)}(customer_name STRING)
RETURNS TABLE (CustomerName STRING, AccountType STRING, InitialBalance DECIMAL(19,4), CurrentBalance DECIMAL(19,4))
COMMENT 'Kestrel Bank port of sp_BalancePerCustomer (SQL_Latin1_General_CP1_CI_AS LIKE semantics)'
RETURN {proc_sql(catalog, gold_schema, f'{FUNCTION_NAME}.customer_name')}"""


def _gold_schema(prefix, gold_schema):
    return gold_schema or f"{resolve_prefix(prefix)}gold"


def run(spark, prefix=None, customer_name=None, *, catalog=CATALOG, gold_schema=None):
    """Result set of ``EXEC sp_BalancePerCustomer @customer_name`` (None behaves like NULL: no rows)."""
    query = proc_sql(catalog, _gold_schema(prefix, gold_schema), "CAST(:customer_name AS STRING)")
    return spark.sql(query, args={"customer_name": customer_name})


def materialise(spark, prefix=None, *, catalog=CATALOG, gold_schema=None, create_function=True):
    """Write ``<prefix>gold.rpt_balance_per_customer`` and (on Unity Catalog) the table function."""
    schema = _gold_schema(prefix, gold_schema)
    report = spark.sql(report_sql(catalog, schema))
    report.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        _gold(catalog, schema, REPORT_TABLE)
    )
    if create_function:
        spark.sql(function_ddl(catalog, schema))
    return {
        REPORT_TABLE: spark.table(_gold(catalog, schema, REPORT_TABLE)).count(),
        "function": _gold(catalog, schema, FUNCTION_NAME) if create_function else None,
    }
