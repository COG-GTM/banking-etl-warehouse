"""spark_python_task: load the 8 Kestrel Bank sources into <prefix>bronze; prints a JSON row-count summary."""
import argparse
import inspect
import json
import sys
from pathlib import Path

_HERE = Path(inspect.currentframe().f_code.co_filename).resolve().parent
sys.path.insert(0, str(_HERE.parent / "src"))

from kestrel_etl import bronze, config, utils  # noqa: E402


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--prefix", default=None)
    p.add_argument("--catalog", default=None)
    p.add_argument("--source-dir", default=None)
    args, _ = p.parse_known_args(argv)
    spark = utils.get_spark()
    counts = bronze.run(spark, args.prefix, source=args.source_dir, catalog=args.catalog)
    summary = {"stage": "bronze", "schema": config.schema("bronze", args.prefix, args.catalog), "row_counts": counts}
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    main(sys.argv[1:])
