"""Talend job Load_DimAccount ported to Databricks.

Talend flow (talend_jobs/Load_DimAccount.zip, process/Load_DimAccount_0.1.item):
  tMSSqlInput  SELECT account_id, customer_id, account_type, balance, date_opened, status FROM dbo.account
  tMap         1:1 rename (account_id -> AccountID, ..., status -> Status), no filter, no expressions
  tMSSqlOutput INSERT into DimAccount (DIE_ON_ERROR=false: rows the DimAccount DDL refuses go to REJECT)

Databricks flow: <prefix>bronze.account (all STRING) -> typed with try_cast -> rows DimAccount would
refuse are quarantined in <prefix>silver.account_rejects with a reason -> valid rows land in
<prefix>silver.account (typed, with lineage) and <prefix>gold.dim_account (DDL columns/order only).
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kestrel_etl import config

SOURCE = ("bronze", "account")
SILVER = ("silver", "account")
REJECTS = ("silver", "account_rejects")
GOLD = ("gold", "dim_account")

SOURCE_COLUMNS = ("account_id", "customer_id", "account_type", "balance", "date_opened", "status")
GOLD_COLUMNS = ("AccountID", "CustomerID", "AccountType", "Balance", "DateOpened", "Status")
GOLD_DDL = (
    "AccountID INT NOT NULL, CustomerID INT, AccountType STRING, Balance DECIMAL(19,4), DateOpened DATE, Status STRING"
)
# DimAccount: AccountType VARCHAR(50), Status VARCHAR(50), Balance MONEY.
VARCHAR_LIMIT = 50
MONEY_MAX = "922337203685477.5807"

_DATE_OPENED = "CAST(try_cast(date_opened AS TIMESTAMP_NTZ) AS DATE)"


def _gold_columns():
    # Typed columns carry a _t_ prefix: Spark resolves names case-insensitively, so Balance/balance clash.
    return [F.col(f"_t_{c}").alias(c) for c in GOLD_COLUMNS]


def _typed(account_df: DataFrame) -> DataFrame:
    """Type every bronze column and attach reject_reason (NULL when the row is loadable)."""
    typed = account_df.select(
        "*",
        F.expr("try_cast(account_id AS INT)").alias("_t_AccountID"),
        F.expr("try_cast(customer_id AS INT)").alias("_t_CustomerID"),
        F.col("account_type").cast("string").alias("_t_AccountType"),
        F.expr("try_cast(balance AS DECIMAL(19,4))").alias("_t_Balance"),
        F.expr(_DATE_OPENED).alias("_t_DateOpened"),
        F.col("status").cast("string").alias("_t_Status"),
    )
    if "_ingested_at" in account_df.columns:
        # Bronze may keep ingestion history; the newest ingestion is the current full snapshot (Talend reloads all).
        latest = account_df.agg(F.max("_ingested_at").alias("_latest_ingest"))
        typed = typed.join(F.broadcast(latest), F.col("_ingested_at") == F.col("_latest_ingest")).drop("_latest_ingest")
    field_reason = F.concat_ws(
        ";",
        F.when(F.col("account_id").isNull(), "account_id_null"),
        F.when(F.col("account_id").isNotNull() & F.col("_t_AccountID").isNull(), "account_id_not_int"),
        F.when(F.col("customer_id").isNotNull() & F.col("_t_CustomerID").isNull(), "customer_id_not_int"),
        F.when(F.col("balance").isNotNull() & F.col("_t_Balance").isNull(), "balance_not_decimal"),
        F.when(F.abs(F.col("_t_Balance")) > F.lit(MONEY_MAX).cast("decimal(19,4)"), "balance_out_of_money_range"),
        F.when(F.col("date_opened").isNotNull() & F.col("_t_DateOpened").isNull(), "date_opened_not_date"),
        F.when(F.length("account_type") > VARCHAR_LIMIT, "account_type_too_long"),
        F.when(F.length("status") > VARCHAR_LIMIT, "status_too_long"),
    )
    typed = typed.withColumn("_field_reason", field_reason)
    # Only rows DimAccount would otherwise accept compete for the AccountID primary key.
    loadable = F.col("_t_AccountID").isNotNull() & (F.col("_field_reason") == "")
    key_count = F.sum(F.when(loadable, 1).otherwise(0)).over(Window.partitionBy("_t_AccountID"))
    typed = typed.withColumn(
        "_field_reason",
        F.when(loadable & (key_count > 1), F.lit("duplicate_account_id")).otherwise(F.col("_field_reason")),
    )
    reason = F.col("_field_reason")
    return typed.withColumn("reject_reason", F.when(reason != "", reason)).drop("_field_reason")


def transform(account_df: DataFrame) -> DataFrame:
    """Bronze account -> gold.dim_account rows (exact DimAccount columns, order and types)."""
    return _typed(account_df).where(F.col("reject_reason").isNull()).select(*_gold_columns())


def rejects(account_df: DataFrame) -> DataFrame:
    """Bronze rows DimAccount would refuse, as raw strings plus reject_reason."""
    lineage = [c for c in ("_source", "_ingested_at") if c in account_df.columns]
    return (
        _typed(account_df)
        .where(F.col("reject_reason").isNotNull())
        .select(*SOURCE_COLUMNS, *lineage, "reject_reason", F.current_timestamp().alias("_rejected_at"))
    )


def run(spark: SparkSession, prefix=None, catalog=None, scratch_schema=None) -> dict:
    """Full refresh of gold.dim_account. scratch_schema writes <layer>_<table> into one schema instead."""

    def name(layer_table):
        layer, tbl = layer_table
        if scratch_schema:
            return f"{config.resolve_catalog(catalog)}.{scratch_schema}.{layer}_{tbl}"
        return config.table(layer, tbl, prefix, catalog)

    source = spark.table(name(SOURCE))
    typed = _typed(source)
    valid = typed.where(F.col("reject_reason").isNull())
    lineage = [c for c in ("_source", "_ingested_at") if c in source.columns]

    if not scratch_schema:
        for layer in ("silver", "gold"):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.schema(layer, prefix, catalog)}")

    valid.select(*_gold_columns(), *lineage).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(name(SILVER))
    rejects(source).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name(REJECTS))

    # Gold is published last so a failed silver/quarantine write never leaves a newer gold behind.
    gold_table = name(GOLD)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {gold_table} ({GOLD_DDL}) USING DELTA")
    valid.select(*_gold_columns()).write.insertInto(gold_table, overwrite=True)

    counts = {
        "source_rows": typed.count(),
        "gold_rows": spark.table(gold_table).count(),
        "rejected_rows": spark.table(name(REJECTS)).count(),
    }
    return counts
