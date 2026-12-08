"""spark_python_task: canonical-hash the gold layer and emit the recon JSON between markers on stdout."""
import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl import recon  # noqa: E402
from kestrel_etl.config import CATALOG  # noqa: E402

BEGIN, END = "KESTREL_RECON_JSON_BEGIN", "KESTREL_RECON_JSON_END"


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--prefix", default=None)
    p.add_argument("--catalog", default=CATALOG)
    p.add_argument("--gold-schema", default=None, help="override <prefix>gold (e.g. a scratch schema)")
    p.add_argument("--recon-schema", default=None, help="override <prefix>recon (e.g. a scratch schema)")
    p.add_argument("--run-id", default=None, help="pass {{job.run_id}}")
    p.add_argument("--no-write", action="store_true")
    p.add_argument("--commit-sha", default=None, help="git SHA of the deployed recon code")
    args, _ = p.parse_known_args(argv)
    spark = SparkSession.builder.getOrCreate()
    result = recon.run(spark, prefix=args.prefix, catalog=args.catalog, gold_schema=args.gold_schema,
                       recon_schema=args.recon_schema, databricks_run_id=args.run_id, write=not args.no_write)
    if args.commit_sha:
        result["commit_sha"] = args.commit_sha
    print(BEGIN)
    print(json.dumps(result, separators=(",", ":")))
    print(END)
    summary = {t["name"]: t.get("row_count", t["status"]) for t in result["tables"]}
    print("recon summary:", json.dumps(summary))
    return result


if __name__ == "__main__":
    main(sys.argv[1:])
