"""spark_python_task: Talend Load_DimAccount -> <prefix>gold.dim_account.

Parameters: [--prefix <schema prefix>] [--catalog <catalog>] [--scratch-schema <schema>]
"""

import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl import config  # noqa: E402
from kestrel_etl.jobs import load_dim_account  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--prefix", default=None)
parser.add_argument("--catalog", default=config.CATALOG)
parser.add_argument("--scratch-schema", default=None)
args, _ = parser.parse_known_args()

spark = SparkSession.builder.getOrCreate()
counts = load_dim_account.run(spark, args.prefix, catalog=args.catalog, scratch_schema=args.scratch_schema)
print(json.dumps({"job": "load_dim_account", **counts}))
