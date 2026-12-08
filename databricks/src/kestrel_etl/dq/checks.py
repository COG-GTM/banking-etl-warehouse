"""Data-quality checks for the Kestrel Bank gold star schema.

`evaluate(gold, bronze)` is pure (DataFrames in, result dicts out) for local tests;
`run(spark, prefix)` reads the tables, appends results to `<prefix>recon.dq_results`
and returns a JSON-serialisable summary.
"""
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

from kestrel_etl import config
from kestrel_etl.jobs import load_fact_transaction as lft

GOLD_TABLES = ("dim_branch", "dim_account", "dim_customer", "fact_transaction")
BRONZE_TABLES = ("branch", "account", "customer", "transaction_db", "transaction_csv", "transaction_excel")
FACT_SOURCES = ("transaction_db", "transaction_excel", "transaction_csv")

PRIMARY_KEYS = {
    "dim_branch": "BranchID",
    "dim_account": "AccountID",
    "dim_customer": "CustomerID",
    "fact_transaction": "TransactionID",
}

# (child table, child column, parent table, parent column)
FOREIGN_KEYS = (
    ("fact_transaction", "AccountID", "dim_account", "AccountID"),
    ("fact_transaction", "BranchID", "dim_branch", "BranchID"),
    ("dim_account", "CustomerID", "dim_customer", "CustomerID"),
)

# Values the stored procedures depend on (sp_BalancePerCustomer: 'Deposit', 'active').
VALUE_DOMAINS = (
    ("fact_transaction", "TransactionType", ("Deposit", "Withdrawal", "Transfer", "Payment")),
    ("dim_account", "Status", ("active", "terminated")),
)

# gold table -> (bronze table, bronze key column)
DIM_LINEAGE = {
    "dim_branch": ("branch", "branch_id"),
    "dim_account": ("account", "account_id"),
    "dim_customer": ("customer", "customer_id"),
}

SAMPLE_SIZE = 10

RESULT_SCHEMA = T.StructType([
    T.StructField("check_name", T.StringType(), False),
    T.StructField("table", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("failing_rows", T.LongType(), False),
    T.StructField("details", T.StringType(), True),
    T.StructField("run_ts", T.TimestampType(), False),
])


def _result(check_name, table, status, failing_rows, **details):
    return {
        "check_name": check_name,
        "table": table,
        "status": status,
        "failing_rows": int(failing_rows),
        "details": details,
    }


def _absent(check_name, table, required):
    """FAIL result when any of `required` ({label: DataFrame or None}) is missing, else None."""
    missing = sorted(label for label, df in required.items() if df is None)
    if not missing:
        return None
    return _result(check_name, table, "FAIL", 0, error="table not found", missing_tables=missing)


def _sample(df, column, count):
    """Up to SAMPLE_SIZE distinct sorted values of `column`; skips the query when `count` is 0."""
    if not count:
        return []
    return [r[0] for r in df.select(column).distinct().orderBy(column).limit(SAMPLE_SIZE).collect()]


def check_primary_key(gold, table):
    name = f"pk_unique_{table}"
    absent = _absent(name, table, {f"gold.{table}": gold.get(table)})
    if absent:
        return absent
    pk = PRIMARY_KEYS[table]
    dupes = gold[table].where(F.col(pk).isNotNull()).groupBy(pk).count().where("count > 1")
    stats = dupes.agg(F.count("*").alias("keys"), F.coalesce(F.sum("count"), F.lit(0)).alias("rows")).first()
    return _result(name, table, "FAIL" if stats["keys"] else "PASS", stats["rows"], key=pk,
                   duplicate_keys=stats["keys"], sample_keys=_sample(dupes, pk, stats["keys"]))


def check_not_null(gold, table, column, severity):
    name = f"not_null_{table}_{column}"
    absent = _absent(name, table, {f"gold.{table}": gold.get(table)})
    if absent:
        return absent
    nulls = gold[table].where(F.col(column).isNull()).count()
    return _result(name, table, severity if nulls else "PASS", nulls, column=column, severity_on_failure=severity)


def check_foreign_key(gold, child, child_col, parent, parent_col):
    name = f"fk_{child}_{child_col}_{parent}"
    absent = _absent(name, child, {f"gold.{child}": gold.get(child), f"gold.{parent}": gold.get(parent)})
    if absent:
        return absent
    parent_keys = gold[parent].select(F.col(parent_col).alias("_parent_key")).distinct()
    orphans = (gold[child].where(F.col(child_col).isNotNull())
               .join(parent_keys, F.col(child_col) == F.col("_parent_key"), "left_anti"))
    count = orphans.count()
    child_pk = PRIMARY_KEYS[child]
    return _result(name, child, "FAIL" if count else "PASS", count, column=child_col,
                   references=f"{parent}.{parent_col}", orphan_values=_sample(orphans, child_col, count),
                   orphan_row_keys=_sample(orphans, child_pk, count), row_key=child_pk)


def check_domain(gold, table, column, allowed):
    name = f"domain_{table}_{column}"
    absent = _absent(name, table, {f"gold.{table}": gold.get(table)})
    if absent:
        return absent
    df = gold[table]
    bad = df.where(F.col(column).isNotNull() & ~F.col(column).isin(*allowed))
    bad_count = bad.count()
    null_count = df.where(F.col(column).isNull()).count()
    status = "FAIL" if bad_count else ("WARN" if null_count else "PASS")
    return _result(name, table, status, bad_count + null_count, column=column, allowed=list(allowed),
                   invalid_values=_sample(bad, column, bad_count), invalid_rows=bad_count, null_rows=null_count)


def check_dim_accounting(gold, bronze, table):
    """Each Load_Dim* job is a straight tMap copy (lookups are left joins), so every bronze key lands once."""
    name = f"row_accounting_{table}"
    src, key = DIM_LINEAGE[table]
    absent = _absent(name, table, {f"gold.{table}": gold.get(table), f"bronze.{src}": bronze.get(src)})
    if absent:
        return absent
    pk = PRIMARY_KEYS[table]
    b = bronze[src].select(F.expr(f"try_cast(trim({key}) AS INT)").alias("k"))
    expected = b.where(F.col("k").isNotNull()).distinct()
    gold_keys = gold[table].where(F.col(pk).isNotNull()).select(F.col(pk).alias("k")).distinct()
    missing = expected.join(gold_keys, "k", "left_anti")
    extra = gold_keys.join(expected, "k", "left_anti")
    n_missing, n_extra = missing.count(), extra.count()
    gold_rows, expected_rows = gold[table].count(), expected.count()
    surplus = gold_rows - gold_keys.count()
    status = "PASS" if not (n_missing or n_extra or surplus) else "FAIL"
    return _result(name, table, status, n_missing + n_extra + surplus,
                   bronze_table=src, bronze_rows=b.count(), bronze_distinct_keys=expected_rows,
                   bronze_unparseable_keys=b.where(F.col("k").isNull()).count(), gold_rows=gold_rows,
                   duplicate_or_null_key_rows=surplus,
                   missing_in_gold=n_missing, missing_keys=_sample(missing, "k", n_missing),
                   extra_in_gold=n_extra, extra_keys=_sample(extra, "k", n_extra))


def check_fact_accounting(gold, bronze):
    """Bronze -> gold accounting for Load_FactTransaction (tUnite of 3 sources + tUniqRow on transaction_id).

    Every distinct parseable bronze transaction_id must land in gold exactly once, unless the loader's own
    reject rules (`load_fact_transaction.build`: every copy fails parsing, or the first parse-clean copy in
    tUnite order is rejected at INSERT for an orphan FK, DATETIME range or type length) explain the gap,
    which is a WARN. Any other gap or surplus FAILs.
    """
    name, table = "row_accounting_fact_transaction", "fact_transaction"
    required = {"gold.fact_transaction": gold.get(table)}
    required.update({f"bronze.{t}": bronze.get(t) for t in FACT_SOURCES})
    absent = _absent(name, table, required)
    if absent:
        return absent

    typed = None
    per_source = {}
    for src, merge_order, date_sql in lft.SOURCES:
        part = lft._typed(bronze[src], src, merge_order, date_sql)
        agg = part.agg(F.count("*").alias("rows"), F.countDistinct("transaction_id").alias("distinct_keys"),
                       F.sum(F.col("transaction_id").isNull().cast("int")).alias("unparseable")).first()
        per_source[src] = {"rows": agg["rows"], "distinct_keys": agg["distinct_keys"],
                           "unparseable_keys": int(agg["unparseable"] or 0)}
        typed = part if typed is None else typed.unionByName(part)
    union = typed.where(F.col("transaction_id").isNotNull())
    expected = union.select(F.col("transaction_id").alias("k")).distinct()
    expected_rows = expected.count()

    pk = PRIMARY_KEYS[table]
    gold_keys = gold[table].where(F.col(pk).isNotNull()).select(F.col(pk).alias("k")).distinct()
    missing = expected.join(gold_keys, "k", "left_anti")
    extra = gold_keys.join(expected, "k", "left_anti")

    # FK keys come from the gold dims when present, else bronze, as in load_fact_transaction.run.
    refs = {f"gold.{dim} or bronze.{src}": gold[dim].select(key) if gold.get(dim) is not None
            else bronze[src].select(F.expr(lft._int_sql(src_key)).alias(src_key)) if bronze.get(src) is not None else None
            for dim, key, src, src_key in (("dim_account", "AccountID", "account", "account_id"),
                                           ("dim_branch", "BranchID", "branch", "branch_id"))}
    absent = _absent(name, table, refs)
    if absent:
        return absent
    loader = lft.build(*[bronze[t] for t in FACT_SOURCES], *refs.values())
    loadable = loader.gold.select(F.col("TransactionID").alias("k"))
    reasons = (loader.quarantine.where("_reject_reason <> 'duplicate_transaction_id'")
               .select(F.expr(lft._int_sql("transaction_id")).alias("k"), "_reject_reason")
               .groupBy("k").agg(F.max(F.col("_reject_reason").contains("fk_").cast("int")).alias("_fk")))
    rejected = missing.join(loadable, "k", "left_anti")
    fk_rejected = rejected.join(reasons.where("_fk = 1"), "k", "left_semi")
    other_rejected = rejected.join(fk_rejected, "k", "left_anti")
    unexplained = missing.join(loadable, "k", "left_semi")

    n_missing, n_extra = missing.count(), extra.count()
    n_fk, n_other, n_unexplained = fk_rejected.count(), other_rejected.count(), unexplained.count()
    gold_rows = gold[table].count()
    surplus = gold_rows - gold_keys.count()
    if n_unexplained or n_extra or surplus:
        status = "FAIL"
    else:
        status = "WARN" if n_fk or n_other else "PASS"
    sum_distinct = sum(s["distinct_keys"] for s in per_source.values())
    within_dupes = sum(s["rows"] - s["unparseable_keys"] - s["distinct_keys"] for s in per_source.values())
    return _result(name, table, status, n_missing + n_extra + surplus,
                   sources=per_source, union_rows=union.count(), within_source_duplicates=within_dupes,
                   cross_source_duplicates=sum_distinct - expected_rows,
                   expected_gold_rows=expected_rows, gold_rows=gold_rows, missing_in_gold=n_missing,
                   duplicate_or_null_key_rows=surplus,
                   fk_rejected=n_fk, fk_rejected_keys=_sample(fk_rejected, "k", n_fk),
                   other_rejected=n_other, other_rejected_keys=_sample(other_rejected, "k", n_other),
                   unexplained_missing=n_unexplained, unexplained_missing_keys=_sample(unexplained, "k", n_unexplained),
                   extra_in_gold=n_extra, extra_keys=_sample(extra, "k", n_extra))


def evaluate(gold, bronze):
    """Run every check. `gold`/`bronze` map table name -> DataFrame (None or absent = missing table)."""
    # Bronze is append-only history; gold is loaded from each table's latest batch only (CONTRACT.md).
    bronze = {n: df.join(df.agg(F.max("_ingested_at").alias("_ingested_at")), "_ingested_at", "left_semi")
              if df is not None and "_ingested_at" in df.columns else df
              for n, df in bronze.items()}
    results = [check_primary_key(gold, t) for t in GOLD_TABLES]
    results += [check_not_null(gold, t, pk, "FAIL") for t, pk in PRIMARY_KEYS.items()]
    # SQL Server lets a FOREIGN KEY column be NULL, so a NULL FK is a WARN rather than an orphan.
    results += [check_not_null(gold, child, col, "WARN") for child, col, _, _ in FOREIGN_KEYS]
    results += [check_foreign_key(gold, *fk) for fk in FOREIGN_KEYS]
    results += [check_domain(gold, t, c, allowed) for t, c, allowed in VALUE_DOMAINS]
    results += [check_dim_accounting(gold, bronze, t) for t in DIM_LINEAGE]
    results.append(check_fact_accounting(gold, bronze))
    return results


def _load(spark, names, schema_name):
    tables = {}
    for name in names:
        full = f"{schema_name}.{name}"
        tables[name] = spark.table(full) if spark.catalog.tableExists(full) else None
    return tables


def run(spark, prefix=None, catalog=None, schemas=None):
    """Run all checks, append them to the dq_results table and return a JSON-serialisable summary.

    `schemas` optionally overrides layer -> fully-qualified schema (e.g. a worker scratch schema).
    """
    schemas = schemas or {}
    unknown = set(schemas) - {"bronze", "gold", "recon"}
    if unknown:
        raise ValueError(f"unknown schema override layer(s): {sorted(unknown)}; expected bronze, gold or recon")
    layer_schema = {layer: schemas.get(layer) or config.schema(layer, prefix, catalog) for layer in ("bronze", "gold", "recon")}
    gold = _load(spark, GOLD_TABLES, layer_schema["gold"])
    bronze = _load(spark, BRONZE_TABLES, layer_schema["bronze"])
    results = evaluate(gold, bronze)

    run_ts = datetime.now(timezone.utc)
    results_table = f"{layer_schema['recon']}.dq_results"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {layer_schema['recon']}")
    rows = [(r["check_name"], r["table"], r["status"], r["failing_rows"], json.dumps(r["details"], sort_keys=True), run_ts)
            for r in results]
    spark.createDataFrame(rows, RESULT_SCHEMA).write.mode("append").saveAsTable(results_table)

    summary = {s: sum(1 for r in results if r["status"] == s) for s in ("PASS", "WARN", "FAIL")}
    overall = "FAIL" if summary["FAIL"] else ("WARN" if summary["WARN"] else "PASS")
    return {"run_ts": run_ts.isoformat(), "results_table": results_table, "schemas": layer_schema,
            "overall_status": overall, "summary": summary, "checks": results}
