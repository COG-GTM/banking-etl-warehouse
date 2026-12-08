"""Talend job Load_DimCustomer -> gold.dim_customer.

tMap_1 (from talend_jobs/Load_DimCustomer.zip, process/Load_DimCustomer_0.1.item):
  main  row1 = sample.dbo.customer
  row2 = sample.dbo.city   ON row2.city_id  = row1.city_id   matchingMode=UNIQUE_MATCH, no innerJoin -> LEFT OUTER
  row3 = sample.dbo.state  ON row3.state_id = row2.state_id  matchingMode=UNIQUE_MATCH, no innerJoin -> LEFT OUTER
  CustomerName/Address/Gender = StringHandling.UPCASE(...) (null-safe Java String.toUpperCase), stored by SQL Server
  in VARCHAR (code page 1252, Windows best fit): Java "\u0192".toUpperCase() is U+0191, stored as U+0192 again.
  Age stays a String in the tMap; tMSSqlOutput (INSERT, DIE_ON_ERROR=false) lets SQL Server convert it to INT.

tMSSqlOutput DIE_ON_ERROR=false skips rows SQL Server rejects instead of failing the job. Those rejects are
reproduced here: Age not convertible to INT, a value longer than its DimCustomer VARCHAR(n) (excess trailing
spaces are truncated, not rejected), or a CustomerID
that was already inserted (PRIMARY KEY).
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from kestrel_etl import config
from kestrel_etl.procs.balance_per_customer import varchar_sql

TARGET = "dim_customer"
GOLD_COLUMNS = ["CustomerID", "CustomerName", "Address", "CityName", "StateName", "Age", "Gender", "Email"]
# DimCustomer VARCHAR(n) widths from sql_scripts/01_create_tables.sql.
VARCHAR_WIDTHS = {"CustomerName": 100, "Address": 255, "CityName": 100, "StateName": 100, "Gender": 10, "Email": 100}


def _unique_match(df: DataFrame, key: str) -> DataFrame:
    """Talend UNIQUE_MATCH keeps the last lookup row loaded for a key: one row per key, latest ingestion wins."""
    w = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc_nulls_last(), *[F.col(c).desc() for c in df.columns])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def build(customer: DataFrame, city: DataFrame, state: DataFrame) -> DataFrame:
    """tMap output before the SQL Server insert: one row per bronze customer row, plus an _age_raw helper column."""
    row1 = customer.select(
        F.expr("try_cast(customer_id AS INT)").alias("customer_id"),
        "customer_name", "address",
        F.expr("try_cast(city_id AS INT)").alias("city_id"),
        "age", "gender", "email", "_ingested_at",
    )
    row2 = _unique_match(
        city.select(F.expr("try_cast(city_id AS INT)").alias("city_id"), "city_name",
                    F.expr("try_cast(state_id AS INT)").alias("state_id"), "_ingested_at"),
        "city_id",
    ).drop("_ingested_at")
    row3 = _unique_match(
        state.select(F.expr("try_cast(state_id AS INT)").alias("state_id"), "state_name", "_ingested_at"),
        "state_id",
    ).drop("_ingested_at")

    joined = (
        row1.alias("row1")
        .join(row2.alias("row2"), F.col("row1.city_id") == F.col("row2.city_id"), "left")
        .join(row3.alias("row3"), F.col("row2.state_id") == F.col("row3.state_id"), "left")
    )
    return joined.select(
        F.col("row1.customer_id").alias("CustomerID"),
        F.expr(varchar_sql("upper(row1.customer_name)")).alias("CustomerName"),
        F.expr(varchar_sql("upper(row1.address)")).alias("Address"),
        F.col("row2.city_name").alias("CityName"),
        F.col("row3.state_name").alias("StateName"),
        # SQL Server converts '' / all-space varchar to INT 0.
        F.expr("CASE WHEN trim(row1.age) = '' THEN 0 ELSE try_cast(trim(row1.age) AS INT) END").alias("Age"),
        F.expr(varchar_sql("upper(row1.gender)")).alias("Gender"),
        F.col("row1.email").alias("Email"),
        F.col("row1.age").alias("_age_raw"),
        F.col("row1._ingested_at").alias("_ingested_at"),
    )


def transform(customer: DataFrame, city: DataFrame, state: DataFrame) -> DataFrame:
    """Pure transform: bronze customer/city/state (STRING columns + _ingested_at) -> gold.dim_customer rows."""
    rows = build(customer, city, state)
    insertable = F.col("CustomerID").isNotNull() & (F.col("_age_raw").isNull() | F.col("Age").isNotNull())
    for col, width in VARCHAR_WIDTHS.items():
        # SQL Server silently drops trailing spaces past VARCHAR(n); any other overflow fails the insert.
        insertable = insertable & (F.col(col).isNull() | (F.length(F.rtrim(col)) <= width))
    first_insert = Window.partitionBy("CustomerID").orderBy(F.col("_ingested_at").asc_nulls_last(), *GOLD_COLUMNS)
    return (
        rows.where(insertable)
        .withColumns({col: F.substring(col, 1, width) for col, width in VARCHAR_WIDTHS.items()})
        .withColumn("_rn", F.row_number().over(first_insert))
        .where("_rn = 1")
        .select(*GOLD_COLUMNS)
    )


def run(spark: SparkSession, prefix=None, catalog=None, source_schema=None, target_schema=None) -> dict:
    """Read the latest batch of <prefix>bronze.{customer,city,state}, overwrite <prefix>gold.dim_customer, return row counts."""
    src = source_schema or config.schema("bronze", prefix, catalog)
    dst = target_schema or config.schema("gold", prefix, catalog)
    # Bronze is append-only (CONTRACT.md): read only each table's latest batch.
    customer, city, state = (
        df.join(df.agg(F.max("_ingested_at").alias("_batch")), F.col("_ingested_at") == F.col("_batch")).drop("_batch")
        for df in (spark.table(f"{src}.{t}") for t in ("customer", "city", "state"))
    )
    gold = transform(customer, city, state)
    gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{dst}.{TARGET}")
    written = spark.table(f"{dst}.{TARGET}")
    customers = customer.count()
    rows = written.count()
    return {
        "source_customer": customers,
        "target": f"{dst}.{TARGET}",
        "rows_written": rows,
        "rejected": customers - rows,
        "null_city_name": written.where("CityName IS NULL").count(),
        "null_state_name": written.where("StateName IS NULL").count(),
    }
