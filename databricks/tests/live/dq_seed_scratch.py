"""spark_python_task for the MBA-4031 live DQ test: seed a worker scratch schema with bronze + gold.

--mode clean   : bronze copies (all STRING + _source/_ingested_at) and gold tables built the way the Talend
                 jobs load SQL Server (left-join lookups, tUniqRow on transaction_id, FK-violating fact rows
                 rejected). Bronze is copied from --bronze-schema when it has the tables, else read from
                 CSV extracts in --source-dir (sample.bak tables + transaction_csv/excel exported as text).
--mode corrupt : inject known defects into the scratch gold tables so the DQ run must FAIL.
"""
import argparse
import inspect
import os
import sys
from datetime import datetime, timezone

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(_here)), "src"))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

BRONZE = ("customer", "city", "state", "account", "branch", "transaction_db", "transaction_csv", "transaction_excel")
FACT_SOURCES = (("transaction_db", "yyyy-MM-dd HH:mm:ss"), ("transaction_excel", "yyyy-MM-dd HH:mm:ss"),
                ("transaction_csv", "dd-MM-yyyy HH:mm:ss"))


def seed_bronze(spark, scratch, bronze_schema, source_dir):
    import pandas as pd

    use_shared = bronze_schema and all(spark.catalog.tableExists(f"{bronze_schema}.{t}") for t in BRONZE)
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0)
    for name in BRONZE:
        if use_shared:
            df = spark.table(f"{bronze_schema}.{name}")
        else:
            pdf = pd.read_csv(os.path.join(source_dir, f"{name}.csv"), dtype=str, keep_default_na=False)
            df = (spark.createDataFrame(pdf)
                  .withColumn("_source", F.lit(f"{name}.csv"))
                  .withColumn("_ingested_at", F.lit(ingested_at)))
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{scratch}.{name}")
    return "shared_bronze" if use_shared else "csv_extracts"


def build_gold(spark, scratch):
    b = {t: spark.table(f"{scratch}.{t}") for t in BRONZE}
    # Loaders read only the latest bronze batch (CONTRACT.md).
    b = {t: df.join(df.agg(F.max("_ingested_at").alias("_ingested_at")), "_ingested_at", "left_semi")
         for t, df in b.items()}
    to_int = lambda c: F.expr(f"try_cast(trim({c}) AS INT)")  # noqa: E731
    to_money = lambda c: F.expr(f"try_cast(trim({c}) AS DECIMAL(19,4))")  # noqa: E731

    dim_branch = b["branch"].select(to_int("branch_id").alias("BranchID"), F.col("branch_name").alias("BranchName"),
                                    F.col("branch_location").alias("BranchLocation")).dropDuplicates(["BranchID"])
    dim_account = b["account"].select(
        to_int("account_id").alias("AccountID"), to_int("customer_id").alias("CustomerID"),
        F.col("account_type").alias("AccountType"), to_money("balance").alias("Balance"),
        F.expr("to_date(coalesce(try_cast(trim(date_opened) AS TIMESTAMP), "
               "try_to_timestamp(trim(date_opened), 'yyyy-MM-dd HH:mm:ss')))").alias("DateOpened"),
        F.col("status").alias("Status")).dropDuplicates(["AccountID"])
    city = b["city"].select(to_int("city_id").alias("city_k"), F.col("city_name").alias("CityName"),
                            to_int("state_id").alias("state_k"))
    state = b["state"].select(to_int("state_id").alias("state_k"), F.col("state_name").alias("StateName"))
    dim_customer = (b["customer"].withColumn("city_k", to_int("city_id"))
                    .join(city, "city_k", "left").join(state, "state_k", "left")
                    .select(to_int("customer_id").alias("CustomerID"), F.col("customer_name").alias("CustomerName"),
                            F.col("address").alias("Address"), "CityName", "StateName", to_int("age").alias("Age"),
                            F.col("gender").alias("Gender"), F.col("email").alias("Email"))
                    .dropDuplicates(["CustomerID"]))

    union = None
    for order, (src, fmt) in enumerate(FACT_SOURCES):
        df = b[src].select(
            to_int("transaction_id").alias("TransactionID"), to_int("account_id").alias("AccountID"),
            F.expr(f"coalesce(try_cast(trim(transaction_date) AS TIMESTAMP), "
                   f"try_to_timestamp(trim(transaction_date), '{fmt}'))").alias("TransactionDate"),
            to_money("amount").alias("Amount"), F.col("transaction_type").alias("TransactionType"),
            to_int("branch_id").alias("BranchID"), F.lit(order).alias("_order"))
        union = df if union is None else union.unionByName(df)
    first = Window.partitionBy("TransactionID").orderBy("_order")
    fact = (union.withColumn("_rn", F.row_number().over(first)).where("_rn = 1").drop("_rn", "_order")
            # SQL Server's FKs reject non-null orphans; NULL references load.
            .join(dim_account.select("AccountID", F.lit(True).alias("_acct_ok")), "AccountID", "left")
            .join(dim_branch.select("BranchID", F.lit(True).alias("_branch_ok")), "BranchID", "left")
            .where("(AccountID IS NULL OR _acct_ok) AND (BranchID IS NULL OR _branch_ok)")
            .select("TransactionID", "AccountID", "TransactionDate", "Amount", "TransactionType", "BranchID"))

    gold = {"dim_branch": dim_branch, "dim_account": dim_account, "dim_customer": dim_customer, "fact_transaction": fact}
    for name, df in gold.items():
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{scratch}.{name}")
    return {name: spark.table(f"{scratch}.{name}").count() for name in gold}


def corrupt_gold(spark, scratch):
    """Duplicate PK, orphan FK, bad domain values, NULL PK, and a dropped customer (FK + accounting failure)."""
    def rewrite(name, transform):
        df = spark.table(f"{scratch}.{name}")
        rows = transform(df).collect()
        spark.createDataFrame(rows, df.schema).write.mode("overwrite").saveAsTable(f"{scratch}.{name}")

    rewrite("fact_transaction", lambda df: df.unionByName(df.where("TransactionID = 1"))
            .unionByName(df.where("TransactionID = 2").withColumn("TransactionID", F.lit(9001))
                         .withColumn("AccountID", F.lit(999)).withColumn("TransactionType", F.lit("deposit"))))
    rewrite("dim_account", lambda df: df.withColumn("Status", F.when(F.col("AccountID") == 2, "Active")
                                                    .otherwise(F.col("Status")))
            .unionByName(df.where("AccountID = 1").withColumn("AccountID", F.lit(None).cast("int"))))
    rewrite("dim_customer", lambda df: df.where("CustomerID <> 20"))
    return {name: spark.table(f"{scratch}.{name}").count()
            for name in ("dim_branch", "dim_account", "dim_customer", "fact_transaction")}


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--scratch", required=True, help="fully-qualified scratch schema")
    parser.add_argument("--mode", choices=("clean", "corrupt"), default="clean")
    parser.add_argument("--bronze-schema", default=None)
    parser.add_argument("--source-dir", default=None)
    args = parser.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.scratch}")
    if args.mode == "clean":
        origin = seed_bronze(spark, args.scratch, args.bronze_schema, args.source_dir)
        print({"mode": "clean", "bronze_origin": origin, "gold_rows": build_gold(spark, args.scratch)})
    else:
        print({"mode": "corrupt", "gold_rows": corrupt_gold(spark, args.scratch)})


if __name__ == "__main__":
    main()
