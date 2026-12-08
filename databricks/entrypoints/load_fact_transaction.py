"""spark_python_task: Talend Load_FactTransaction -> <prefix>gold.fact_transaction."""
import argparse
import inspect
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(_HERE, "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl.jobs import load_fact_transaction  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--prefix", default=None)
parser.add_argument("--bronze-schema", default=None)
parser.add_argument("--silver-schema", default=None)
parser.add_argument("--gold-schema", default=None)
args, _ = parser.parse_known_args()

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")  # CONTRACT.md: wall-clock timestamps
result = load_fact_transaction.run(
    spark, args.prefix,
    bronze_schema=args.bronze_schema, silver_schema=args.silver_schema, gold_schema=args.gold_schema,
)
print(json.dumps(result, default=str))
