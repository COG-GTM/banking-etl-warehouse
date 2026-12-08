"""spark_python_task: Talend Load_DimCustomer -> <prefix>gold.dim_customer."""
import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl.jobs import load_dim_customer  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--prefix", default=None)
parser.add_argument("--source-schema", default=None, help="override <catalog>.<prefix>bronze (scratch tests)")
parser.add_argument("--target-schema", default=None, help="override <catalog>.<prefix>gold (scratch tests)")
args, _ = parser.parse_known_args()

spark = SparkSession.builder.getOrCreate()
result = load_dim_customer.run(spark, args.prefix, source_schema=args.source_schema, target_schema=args.target_schema)
print(json.dumps(result))
