"""Serverless spark_python_task: seed a scratch bronze copy, run Load_FactTransaction, compare with SQL Server.

Writes only to the scratch schema passed as --scratch-schema (catalog.schema).
"""
import argparse
import inspect
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "src"))
sys.path.insert(0, os.path.join(_HERE, ".."))

from pyspark.sql import SparkSession  # noqa: E402

import fact_transaction_parity as parity  # noqa: E402
from kestrel_etl.jobs import load_fact_transaction  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--scratch-schema", required=True)
args, _ = parser.parse_known_args()
scratch = args.scratch_schema

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")  # CONTRACT.md: wall-clock timestamps
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {scratch}")
for table, rows in parity.bronze_sources().items():
    parity.bronze_frame(spark, table, rows).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(f"{scratch}.{table}")
for dim in ("dim_account", "dim_branch"):
    spark.sql(f"DROP TABLE IF EXISTS {scratch}.{dim}")

counts = load_fact_transaction.run(spark, bronze_schema=scratch, silver_schema=scratch, gold_schema=scratch)
gold = spark.table(f"{scratch}.fact_transaction")
summary = {
    "counts": counts,
    "gold_schema": [f"{f.name} {f.dataType.simpleString()}" for f in gold.schema.fields],
    "parity": parity.compare_with_oracle(gold.collect()),
    "edge_parity": parity.compare_with_oracle(
        load_fact_transaction.transform(*[parity.bronze_frame(spark, t, parity.EDGE_ROWS if t == "transaction_db" else [])
                                          for t in ("transaction_db", "transaction_excel", "transaction_csv")]).collect(),
        {"rows": parity.oracle()["edge_rows"], "row_count": len(parity.oracle()["edge_rows"]),
         "table_checksum": parity.table_checksum(r["row_hash"] for r in parity.oracle()["edge_rows"])}),
    "quarantine": [r.asDict() for r in spark.table(f"{scratch}.fact_transaction_quarantine")
                   .select("transaction_id", "_source_table", "_reject_reason").orderBy("transaction_id").collect()],
}
print("KESTREL_RESULT " + json.dumps(summary, default=str))
if not (summary["parity"]["match"] and summary["edge_parity"]["match"]):
    raise SystemExit("gold.fact_transaction does not match the SQL Server oracle")
