"""Live Databricks parity task (spark_python_task, serverless) for sp_DailyTransaction.

Seeds <scratch>.fact_transaction with the exact FactTransaction rows SQL Server held, then runs the port
(run() result, materialised rpt_daily_transaction, UC table function sp_daily_transaction) for every oracle
case and fails unless all of them equal the SQL Server EXEC output.

Parameters: --scratch_schema migration_demo.<prefix>scr_<ticket>
"""
import argparse
import inspect
import json
import os
import sys

_here = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
_tests = os.path.dirname(_here)
sys.path.insert(0, os.path.join(os.path.dirname(_tests), "src"))
sys.path.insert(0, _tests)

from pyspark.sql import SparkSession  # noqa: E402

from daily_transaction_fixture import canonical, fact_frame, load_oracle  # noqa: E402
from kestrel_etl.procs import daily_transaction  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--scratch_schema", required=True)
    args = ap.parse_args(argv)
    scratch = args.scratch_schema
    if "_scr_" not in scratch.split(".")[-1]:
        raise ValueError(f"--scratch_schema must be a worker scratch schema (<prefix>scr_<ticket>), got {scratch}")
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {scratch}")
    oracle = load_oracle()
    checks, failures = 0, []
    # transaction_db last, so the scratch schema is left holding the real-data report.
    for scenario in sorted(oracle["scenarios"], key=lambda s: s["name"] == "transaction_db"):
        fact_frame(spark, scenario["fact_transaction"]).write.format("delta").mode("overwrite") \
            .option("overwriteSchema", "true").saveAsTable(f"{scratch}.fact_transaction")
        for case in scenario["cases"]:
            got = {
                "run": canonical(daily_transaction.run(spark, start_date=case["start_date"], end_date=case["end_date"],
                                                       gold_schema=scratch).collect()),
                "uc_function": canonical(spark.sql(
                    f"SELECT * FROM {scratch}.{daily_transaction.PROC_NAME}"
                    f"(DATE'{case['oracle_start_date']}', DATE'{case['oracle_end_date']}') ORDER BY `Date`").collect()),
            }
            if case["name"] == "defaults_full_range":
                got["rpt_table"] = canonical(
                    spark.table(f"{scratch}.{daily_transaction.REPORT_TABLE}").orderBy("Date").collect())
            for path, rows in got.items():
                checks += 1
                if rows != case["rows"]:
                    failures.append({"scenario": scenario["name"], "case": case["name"], "path": path,
                                     "expected": case["rows"], "got": rows})
    fn = spark.sql(f"DESCRIBE FUNCTION EXTENDED {scratch}.{daily_transaction.PROC_NAME}").collect()
    summary = {"scratch_schema": scratch, "sql_server": oracle["sql_server"], "checks": checks,
               "passed": checks - len(failures), "failures": failures,
               "function": [r[0] for r in fn][:6],
               "rpt_rows": spark.table(f"{scratch}.{daily_transaction.REPORT_TABLE}").count()}
    print("KESTREL_PARITY " + json.dumps(summary))
    if failures:
        raise AssertionError(f"{len(failures)} of {checks} sp_DailyTransaction parity checks failed")


main()
