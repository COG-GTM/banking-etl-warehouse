"""Databricks port of the Talend job ``Load_FactTransaction``.

Legacy graph (``talend_jobs/Load_FactTransaction.zip`` -> ``process/Load_FactTransaction_0.1.item``)::

    tMSSqlInput dbo.transaction_db          --row1 mergeOrder=1--\\
    tFileInputExcel transaction_excel.xlsx  --row2 mergeOrder=2---> tUnite_1 -> tUniqRow_1 -> tMap_1 -> tMSSqlOutput FactTransaction
    tFileInputDelimited transaction_csv.csv --row3 mergeOrder=3--/

* Inputs: SQL Server returns ``transaction_date`` as a ``DATETIME2`` value (the ``dd-MM-yyyy`` pattern on
  its metadata is display-only); the Excel sheet holds real date cells, which bronze lands as
  ``yyyy-MM-dd HH:mm:ss`` text (the ``dd-MM-yyyy HH:mm:ss`` pattern only applies to text cells); the CSV is
  text parsed with ``dd-MM-yyyy HH:mm:ss``. Values are rounded like SQL Server ``DATETIME``. Rows that fail
  typing go to each input's unconnected REJECT flow (``DIE_ON_ERROR=false``) and never reach tUnite.
* ``tUniqRow_1``: key ``transaction_id`` only (``CASE_SENSITIVE=false`` is moot for an INT key); the
  UNIQUE flow keeps the first row seen: first by tUnite merge order, then by row order within a source.
* ``tMap_1``: passthrough rename to the DWH column names.
* ``tMSSqlOutput``: ``TRUNCATE`` + ``INSERT``, ``DIE_ON_ERROR=false``. SQL Server enforces
  ``FK_FactTransaction_DimAccount`` / ``FK_FactTransaction_DimBranch`` and rejects orphan rows one by one;
  Delta FKs are informational, so the RI check is explicit here.

Every row Talend or SQL Server would drop lands in ``<prefix>silver.fact_transaction_quarantine`` with a
``_reject_reason``.
"""
from collections import namedtuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from kestrel_etl import config, utils

# Source dates carry no zone: they are parsed as wall-clock TIMESTAMP_NTZ and turned into epoch microseconds
# from their date and time-of-day fields (no TIMESTAMP cast, which would apply spark.sql.session.timeZone and shift
# DST-gap times), so gold stores the wall clock as UTC whatever the session time zone is.
_NTZ_MICROS = (
    "(unix_date(CAST({ntz} AS DATE)) * 86400000000 "
    "+ (hour({ntz}) * 3600 + minute({ntz}) * 60 + second({ntz})) * 1000000L)"
)
_ISO_SECONDS = "[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}} [0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}"
# Bronze / Excel date cells: yyyy-MM-dd HH:mm:ss.
_BRONZE_DATE = f"CASE WHEN {{d}} RLIKE '^{_ISO_SECONDS}$' THEN try_cast({{d}} AS TIMESTAMP_NTZ) END"
# Talend text pattern dd-MM-yyyy HH:mm:ss.
_TALEND_DATE = (
    "CASE WHEN {d} RLIKE '^[0-9]{{2}}-[0-9]{{2}}-[0-9]{{4}} [0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}$' "
    "THEN try_cast(regexp_replace({d}, '^([0-9]{{2}})-([0-9]{{2}})-([0-9]{{4}})', '$3-$2-$1') AS TIMESTAMP_NTZ) END"
)
# Bronze DATETIME2 text (CONVERT 121, up to 7 fraction digits) as exact DECIMAL epoch microseconds, so the
# 100 ns digit still takes part in DATETIME rounding (Spark timestamps would truncate it).
_DATETIME2_MICROS = (
    f"CASE WHEN {{d}} RLIKE '^{_ISO_SECONDS}([.][0-9]{{{{1,7}}}})?$' "
    f"THEN {_NTZ_MICROS.format(ntz='try_cast(substr({d}, 1, 19) AS TIMESTAMP_NTZ)')} "
    "+ coalesce(try_cast(concat('0', substr({d}, 20)) AS DECIMAL(8,7)), 0) * 1000000 END"
)
SOURCES = (
    # (bronze table, tUnite mergeOrder, epoch-microseconds SQL over the raw STRING value {d})
    ("transaction_db", 1, _DATETIME2_MICROS),
    # Bronze decodes Excel date cells to yyyy-MM-dd HH:mm:ss text; a text cell uses the Talend pattern.
    ("transaction_excel", 2, _NTZ_MICROS.format(ntz=f"coalesce({_BRONZE_DATE}, {_TALEND_DATE})")),
    ("transaction_csv", 3, _NTZ_MICROS.format(ntz=_TALEND_DATE)),
)
# FactTransaction.TransactionDate is DATETIME: 1/300 s ticks, shown as .000/.003/.007 (e.g. .995 -> .997, .999 -> +1 s).
# Half ticks round toward the future (floor(x + 0.5)), also before 1970 where unix_micros is negative.
SQLSERVER_DATETIME = (
    "timestamp_micros(CAST(floor(floor(CAST({micros} AS DECIMAL(38,7)) * 3 / 10000 + 0.5) * 10 / 3 + 0.5)"
    " AS BIGINT) * 1000)"
)
# FactTransaction column limits: DATETIME range and TransactionType VARCHAR(50) (single-byte code page).
SQLSERVER_DATETIME_MIN = "timestamp_micros(-6847804800000000)"  # 1753-01-01 00:00:00 UTC
SQLSERVER_DATETIME_MAX = "timestamp_micros(253402300799997000)"  # 9999-12-31 23:59:59.997 UTC
TRANSACTION_TYPE_MAX_LENGTH = 50

RAW_COLUMNS = ("transaction_id", "account_id", "transaction_date", "amount", "transaction_type", "branch_id")
GOLD_COLUMNS = ("TransactionID", "AccountID", "TransactionDate", "Amount", "TransactionType", "BranchID")
INT_COLUMNS = ("transaction_id", "account_id", "amount", "branch_id")
NULLABLE_TYPED = ("account_id", "transaction_date", "amount", "branch_id")
ROW_ORDER_CANDIDATES = ("_row_number", "_source_row", "_line_number", "_row_id")
LINEAGE = ("_source_table", "_merge_order", "_row_order")

FactTransactionResult = namedtuple("FactTransactionResult", ["silver", "quarantine", "gold"])


def _int_sql(raw):
    # Talend id_Integer: whole numbers in INT range; Excel numeric cells may land as e.g. "50000.0".
    # Matched as text so fractions such as 2000000.0000001 are rejected, not rounded away.
    return (
        f"CASE WHEN trim({raw}) RLIKE '^[+-]?[0-9]+([.]0*)?$' "
        f"THEN try_cast(regexp_extract(trim({raw}), '^([+-]?[0-9]+)', 1) AS INT) END"
    )


def _typed(df, table, merge_order, date_sql):
    if "_ingested_at" in df.columns:
        # Bronze tables are append-only history; Talend reads the current file only.
        df = df.join(df.agg(F.max("_ingested_at").alias("_ingested_at")), "_ingested_at", "left_semi")
    order_col = next((c for c in ROW_ORDER_CANDIDATES if c in df.columns), None)
    row_order = F.col(order_col).cast("long") if order_col else F.monotonically_increasing_id()
    raw = df.select(
        *[F.col(c).cast("string").alias(f"raw_{c}") for c in RAW_COLUMNS],
        F.lit(table).alias("_source_table"),
        F.lit(merge_order).alias("_merge_order"),
        row_order.alias("_row_order"),
    )
    typed = raw.select(
        "*",
        *[F.expr(_int_sql(f"raw_{c}")).alias(c) for c in INT_COLUMNS],
        F.expr(SQLSERVER_DATETIME.format(micros=date_sql.format(d="nullif(raw_transaction_date, '')")))
        .alias("transaction_date"),
        F.col("raw_transaction_type").alias("transaction_type"),
    )
    reason = F.nullif(F.concat_ws(
        ",",
        F.when(F.col("transaction_id").isNull(), F.lit("invalid_transaction_id")),
        *[
            F.when(F.col(c).isNull() & (F.coalesce(F.col(f"raw_{c}"), F.lit("")) != ""), F.lit(f"invalid_{c}"))
            for c in NULLABLE_TYPED
        ],
    ), F.lit(""))
    return typed.withColumn("_reject_reason", reason)


def build(transaction_db, transaction_excel, transaction_csv, account_ids=None, branch_ids=None):
    """Pure transform over bronze STRING frames.

    ``account_ids`` / ``branch_ids`` are one-column DataFrames of valid FK keys (DimAccount / DimBranch);
    ``None`` skips that RI check.
    """
    frames = {"transaction_db": transaction_db, "transaction_excel": transaction_excel,
              "transaction_csv": transaction_csv}
    typed = None
    for table, merge_order, date_sql in SOURCES:
        part = _typed(frames[table], table, merge_order, date_sql)
        typed = part if typed is None else typed.unionByName(part)

    parse_rejects = typed.filter(F.col("_reject_reason").isNotNull())
    first_seen = Window.partitionBy("transaction_id").orderBy("_merge_order", "_row_order")
    ranked = typed.filter(F.col("_reject_reason").isNull()).withColumn("_rn", F.row_number().over(first_seen))
    duplicates = ranked.filter("_rn > 1").withColumn("_reject_reason", F.lit("duplicate_transaction_id"))
    unique = ranked.filter("_rn = 1")

    load_checks = [
        F.when(
            (F.col("transaction_date") < F.expr(SQLSERVER_DATETIME_MIN))
            | (F.col("transaction_date") > F.expr(SQLSERVER_DATETIME_MAX)),
            F.lit("out_of_range_transaction_date"),
        ),
        F.when(F.length("transaction_type") > TRANSACTION_TYPE_MAX_LENGTH, F.lit("transaction_type_too_long")),
    ]
    for col, keys in (("account_id", account_ids), ("branch_id", branch_ids)):
        if keys is None:
            continue
        key_col = f"_key_{col}"
        key_df = keys.select(F.col(keys.columns[0]).cast("int").alias(key_col)).distinct()
        unique = unique.join(F.broadcast(key_df), unique[col] == key_df[key_col], "left")
        load_checks.append(F.when(F.col(col).isNotNull() & F.col(key_col).isNull(), F.lit(f"fk_{col}")))
    # SQL Server rejects these rows one by one at INSERT time (tMSSqlOutput DIE_ON_ERROR=false).
    unique = unique.withColumn("_reject_reason", F.nullif(F.concat_ws(",", *load_checks), F.lit("")))
    fk_rejects = unique.filter(F.col("_reject_reason").isNotNull())
    loaded = unique.filter(F.col("_reject_reason").isNull())

    silver = loaded.select(
        *[F.col(c).cast("decimal(19,4)").alias(c) if c == "amount" else F.col(c) for c in RAW_COLUMNS], *LINEAGE
    )
    quarantine = (
        parse_rejects.select(*[f"raw_{c}" for c in RAW_COLUMNS], *LINEAGE, "_reject_reason")
        .unionByName(duplicates.select(*[f"raw_{c}" for c in RAW_COLUMNS], *LINEAGE, "_reject_reason"))
        .unionByName(fk_rejects.select(*[f"raw_{c}" for c in RAW_COLUMNS], *LINEAGE, "_reject_reason"))
    )
    quarantine = quarantine.select(*[F.col(f"raw_{c}").alias(c) for c in RAW_COLUMNS], *LINEAGE, "_reject_reason")
    gold = silver.select(*[F.col(src).alias(dst) for src, dst in zip(RAW_COLUMNS, GOLD_COLUMNS)])
    return FactTransactionResult(silver, quarantine, gold)


def transform(transaction_db, transaction_excel, transaction_csv, account_ids=None, branch_ids=None) -> DataFrame:
    return build(transaction_db, transaction_excel, transaction_csv, account_ids, branch_ids).gold


def _fk_keys(spark, gold_schema, bronze_schema, dim, dim_key, bronze_table, bronze_key):
    # FactTransaction FKs point at DimAccount/DimBranch; Load_DimAccount/Load_DimBranch copy every
    # bronze account/branch row, so bronze is an equivalent key source when the gold dims are not built yet.
    if spark.catalog.tableExists(f"{gold_schema}.{dim}"):
        return spark.table(f"{gold_schema}.{dim}").select(dim_key), f"{gold_schema}.{dim}"
    bronze = f"{bronze_schema}.{bronze_table}"
    return utils.latest_batch(spark, bronze).select(bronze_key), bronze


def run(spark, prefix=None, bronze_schema=None, silver_schema=None, gold_schema=None) -> dict:
    """Load ``<prefix>gold.fact_transaction`` (full reload, like Talend's TRUNCATE + INSERT).

    The ``*_schema`` overrides (fully qualified ``catalog.schema``) exist for scratch-schema test runs.
    """
    bronze = bronze_schema or config.schema("bronze", prefix)
    silver_s = silver_schema or config.schema("silver", prefix)
    gold_s = gold_schema or config.schema("gold", prefix)
    for s in {silver_s, gold_s}:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s}")

    sources = {t: spark.table(f"{bronze}.{t}") for t, _, _ in SOURCES}
    account_ids, account_ref = _fk_keys(spark, gold_s, bronze, "dim_account", "AccountID", "account", "account_id")
    branch_ids, branch_ref = _fk_keys(spark, gold_s, bronze, "dim_branch", "BranchID", "branch", "branch_id")
    result = build(sources["transaction_db"], sources["transaction_excel"], sources["transaction_csv"],
                   account_ids, branch_ids)

    targets = {
        "silver_fact_transaction_typed": (result.silver, f"{silver_s}.fact_transaction_typed"),
        "silver_fact_transaction_quarantine": (result.quarantine, f"{silver_s}.fact_transaction_quarantine"),
        "gold_fact_transaction": (result.gold, f"{gold_s}.fact_transaction"),
    }
    counts = {f"bronze_{t}": df.count() for t, df in sources.items()}
    for key, (df, name) in targets.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
        counts[key] = spark.table(name).count()
    quarantine = spark.table(f"{silver_s}.fact_transaction_quarantine")
    counts["quarantine_by_reason"] = {
        r["_reject_reason"]: r["count"] for r in quarantine.groupBy("_reject_reason").count().collect()
    }
    counts["fk_reference"] = {"account_id": account_ref, "branch_id": branch_ref}
    counts["target"] = f"{gold_s}.fact_transaction"
    return counts
