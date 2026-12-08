"""Local stand-in for the Databricks recon task: load gold tables into local Delta and run kestrel_etl.recon.run.

The gold tables are typed exactly as CONTRACT.md (INT / DECIMAL(19,4) / DATE / TIMESTAMP / STRING) and loaded from
the SQL Server oracle export, so this proves the Spark hashing path end to end on OSS PySpark 4.0.1 + Delta 4.0.0
while the live workspace run is pending. `--perturb` flips one value per table to demo mismatch reporting.

    python recon/local_spark_run.py --out recon/sample/databricks_recon_local.json
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "databricks", "src"))

import compare  # noqa: E402
from kestrel_etl import recon  # noqa: E402
from kestrel_etl.recon.spec import DATE, DECIMAL, INT, SPECS, STRING, TIMESTAMP  # noqa: E402

SPARK_TYPE = {INT: "INT", DECIMAL: "DECIMAL(19,4)", DATE: "DATE", TIMESTAMP: "TIMESTAMP", STRING: "STRING"}
MAVEN = "https://maven-central.storage-download.googleapis.com/maven2/"


def local_spark(warehouse):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName("kestrel-recon-local")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.jars.repositories", MAVEN)
               .config("spark.sql.warehouse.dir", warehouse)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def load_gold(spark, gold_schema, oracle_dir, perturb=False):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS spark_catalog.{gold_schema}")
    for spec in SPECS:
        with open(os.path.join(oracle_dir, spec.source.split()[0].split(".")[-1] + ".json"), encoding="utf-8") as fh:
            export = json.load(fh)
        rows = compare.param_rows(export, spec) if spec.param else export["rows"]
        raw = spark.createDataFrame([[None if r[c] is None else str(r[c]) for c in spec.column_names] for r in rows],
                                    ", ".join(f"`{c}` STRING" for c in spec.column_names))
        df = raw.selectExpr(*[f"CAST(`{c}` AS {SPARK_TYPE[t]}) AS `{c}`" for c, t in spec.columns])
        if perturb and spec.name == "fact_transaction":
            df = df.selectExpr(*[("CASE WHEN TransactionID = 3 THEN Amount + 0.01 ELSE Amount END AS Amount"
                                  if c == "Amount" else f"`{c}`") for c in spec.column_names])
        df.write.format("delta").mode("overwrite").saveAsTable(f"spark_catalog.{gold_schema}.{spec.name}")


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--prefix", default="kestrel_fs_1796750899_local_")
    p.add_argument("--oracle-dir", default=os.path.join(HERE, "oracle", "output"))
    p.add_argument("--out", required=True)
    p.add_argument("--runs-out", default=None, help="also write a runs JSON describing this local run")
    p.add_argument("--perturb", action="store_true")
    args = p.parse_args(argv)
    warehouse = tempfile.mkdtemp(prefix="kestrel-recon-wh-")
    spark = None
    try:
        spark = local_spark(warehouse)
        started = datetime.now(timezone.utc)
        load_gold(spark, f"{args.prefix}gold", args.oracle_dir, perturb=args.perturb)
        result = recon.run(spark, prefix=args.prefix, catalog="spark_catalog", databricks_run_id=None)
        written = spark.table(f"spark_catalog.{args.prefix}recon.recon_results").count()
        finished = datetime.now(timezone.utc)
        result["local_run"] = {"recon_results_rows": written, "warehouse": "local Delta (tmp)"}
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(result, fh, indent=1)
        if args.runs_out:
            with open(args.runs_out, "w", encoding="utf-8") as fh:
                json.dump([{"run_id": f"local-{started.strftime('%Y%m%dT%H%M%SZ')}", "task": "recon (local PySpark "
                            f"{spark.version} + Delta, stand-in for serverless spark_python_task)", "status": "SUCCESS",
                            "started_at": started.isoformat(timespec="seconds"),
                            "duration_s": round((finished - started).total_seconds(), 1),
                            "note": "local run; live Databricks run pending (service principal auth: invalid_client)"}],
                          fh, indent=1)
        print(json.dumps({t["name"]: t.get("row_count", t["status"]) for t in result["tables"]}),
              f"recon_results rows={written}")
    finally:
        if spark is not None:
            spark.stop()
        shutil.rmtree(warehouse, ignore_errors=True)


if __name__ == "__main__":
    main()
