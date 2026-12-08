"""spark_python_task: Kestrel Bank sp_DailyTransaction -> gold.rpt_daily_transaction + UC function.

Parameters: --prefix <schema prefix> [--start_date YYYY-MM-DD] [--end_date YYYY-MM-DD] [--gold_schema catalog.schema]
"""
import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl.procs import daily_transaction  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default=None)
    ap.add_argument("--start_date", default=None)
    ap.add_argument("--end_date", default=None)
    ap.add_argument("--gold_schema", default=None)
    args, _ = ap.parse_known_args(argv)
    spark = SparkSession.builder.getOrCreate()
    rows = daily_transaction.run(spark, args.prefix, args.start_date or None, args.end_date or None,
                                 gold_schema=args.gold_schema).collect()
    print(json.dumps({"rows": len(rows), "result": [
        [r["Date"].isoformat(), r["TotalTransactions"], None if r["TotalAmount"] is None else f"{r['TotalAmount']:.4f}"]
        for r in rows]}))


main()
