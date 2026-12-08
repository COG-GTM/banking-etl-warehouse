"""spark_python_task entrypoint for Load_DimBranch.

Args: [--prefix P] [--scratch-schema S] [--seed-csv PATH]
--scratch-schema runs every layer inside one worker scratch schema; --seed-csv (only with
--scratch-schema) first loads a branch CSV export into <scratch>.bronze_branch as STRING.
Prints a JSON summary (row counts, gold rows, canonical row hashes, table checksum).
"""
import argparse
import inspect
import json
import os
import re
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path.insert(0, os.path.join(os.path.dirname(_here), "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from kestrel_etl import config  # noqa: E402
from kestrel_etl.jobs import load_dim_branch  # noqa: E402


SEED_COLUMNS = ("branch_id", "branch_name", "branch_location")
SCRATCH_SUFFIX = "scr_mba_4025"


def seed_bronze(spark, csv_path, target):
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("nullValue", "\\N")
        .csv(csv_path)
    )
    df = df.select(*[F.col(c).cast("string") for c in SEED_COLUMNS]).withColumn(
        "_source", F.lit("sample.bak:dbo.branch")
    ).withColumn("_ingested_at", F.current_timestamp())
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)


def canonical_string(col):
    """CONTRACT.md STRING canonical text: escape \\, |, LF, CR; NULL -> \\N."""
    for raw, escaped in (("\\", "\\\\"), ("|", "\\|"), ("\n", "\\n"), ("\r", "\\r")):
        col = F.replace(col, F.lit(raw), F.lit(escaped))
    return F.coalesce(col, F.lit("\\N"))


def gold_canonical(spark, gold_table):
    canon = F.concat_ws(
        "|",
        F.coalesce(F.col("BranchID").cast("string"), F.lit("\\N")),
        canonical_string(F.col("BranchName")),
        canonical_string(F.col("BranchLocation")),
    )
    rows = spark.table(gold_table).withColumn("row_hash", F.sha2(canon, 256)).orderBy("BranchID").collect()
    hashes = sorted(r["row_hash"] for r in rows)
    checksum = spark.createDataFrame([("\n".join(hashes),)], "s string").select(F.sha2("s", 256)).first()[0]
    return [r.asDict() for r in rows], checksum


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", default=None)
    parser.add_argument("--scratch-schema", default=None)
    parser.add_argument("--seed-csv", default=None)
    args = parser.parse_args(argv)
    prefix = config.resolve_prefix(args.prefix)
    if not re.fullmatch(r"[A-Za-z0-9_]+", prefix):
        parser.error("--prefix may only contain letters, digits and underscores")
    if args.seed_csv and not args.scratch_schema:
        parser.error("--seed-csv requires --scratch-schema (shared bronze is owned by the foundation job)")
    if args.scratch_schema and args.scratch_schema != f"{prefix}{SCRATCH_SUFFIX}":
        parser.error(f"--scratch-schema must be this ticket's scratch schema {prefix}{SCRATCH_SUFFIX}")

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    names = load_dim_branch.tables(prefix, args.scratch_schema)
    if args.scratch_schema:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{args.scratch_schema}")
        if args.seed_csv:
            seed_bronze(spark, args.seed_csv, names["bronze"])
    else:
        for layer in ("silver", "gold"):
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.schema(layer, prefix)}")

    counts = load_dim_branch.run(spark, prefix, args.scratch_schema)
    rows, checksum = gold_canonical(spark, names["gold"])
    summary = {"job": "load_dim_branch", "tables": names, "counts": counts, "gold_rows": rows, "table_checksum": checksum}
    print("KESTREL_RESULT " + json.dumps(summary, default=str))
    return summary


if __name__ == "__main__":
    main(sys.argv[1:])
