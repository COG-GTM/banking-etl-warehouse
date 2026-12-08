"""spark_python_task: run the Kestrel Bank data-quality checks and print the JSON summary.

Parameters: --prefix <schema prefix> [--catalog migration_demo] [--schema layer=catalog.schema ...] [--fail-on-fail]
"""
import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl.dq import checks  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser(description="Kestrel Bank data-quality checks")
    parser.add_argument("--prefix", default=None)
    parser.add_argument("--catalog", default=None, help="default: KESTREL_CATALOG, else migration_demo")
    parser.add_argument("--schema", action="append", default=[], metavar="LAYER=SCHEMA",
                        help="override a layer's schema, e.g. gold=migration_demo.my_scratch")
    parser.add_argument("--fail-on-fail", action="store_true", help="exit non-zero when any check FAILs")
    parser.add_argument("--expect-fail", action="store_true", help="exit non-zero unless some check FAILs")
    args = parser.parse_args(argv)

    schemas = dict(item.split("=", 1) for item in args.schema)
    spark = SparkSession.builder.getOrCreate()
    result = checks.run(spark, args.prefix, catalog=args.catalog, schemas=schemas)
    print(json.dumps(result, indent=2, default=str))
    if args.fail_on_fail and result["overall_status"] == "FAIL":
        sys.exit(1)
    if args.expect_fail and result["overall_status"] != "FAIL":
        sys.exit(f"expected overall_status FAIL, got {result['overall_status']}")
    return result


if __name__ == "__main__":
    main()
