"""spark_python_task: materialise rpt_balance_per_customer + UC function sp_balance_per_customer.

Parameters: [--prefix <run prefix>] [--catalog <catalog>] [--gold-schema [catalog.]<schema>]
            [--customer-name <name> ...] [--skip-function] [--seed-edge-fixture]

--customer-name prints only the row count and canonical checksum of each lookup, in argument order
(no names or balances in logs).
--seed-edge-fixture writes the fictional edge-case gold rows (tests/balance_per_customer_fixture.py) into
this ticket's scratch schema <prefix>scr_mba_4030 first and checks the report, run() and the UC function
against the SQL Server 2022 oracle output committed in tests/parity/balance_per_customer_expected.json.
"""
import argparse
import inspect
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path[:0] = [os.path.join(os.path.dirname(_HERE), "src"), os.path.join(os.path.dirname(_HERE), "tests")]

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl import config  # noqa: E402
from kestrel_etl.procs import balance_per_customer as proc  # noqa: E402

SCRATCH_SCHEMA_SUFFIX = "scr_mba_4030"


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", default=None)
    parser.add_argument("--catalog", default=None)
    parser.add_argument("--gold-schema", default=None)
    parser.add_argument("--customer-name", action="append", default=[])
    parser.add_argument("--skip-function", action="store_true")
    parser.add_argument("--seed-edge-fixture", action="store_true")
    args = parser.parse_args(argv)

    gold = proc.gold_schema_name(args.prefix, args.gold_schema, args.catalog)
    spark = SparkSession.builder.getOrCreate()
    if args.seed_edge_fixture:
        import balance_per_customer_fixture as fx

        if gold.split(".")[1] != f"`{config.resolve_prefix(args.prefix)}{SCRATCH_SCHEMA_SUFFIX}`":
            raise SystemExit(f"--seed-edge-fixture overwrites gold tables: only allowed in <prefix>{SCRATCH_SCHEMA_SUFFIX}")
        fx.write_gold(spark, gold, fx.edge_tables())
    result = proc.materialise(spark, gold_schema=gold, register_function=not args.skip_function)
    if args.customer_name:
        from parity.balance_per_customer_sqlserver import checksum

        lookups = [proc.run(spark, customer_name=name, gold_schema=gold, materialise_outputs=False).collect()
                   for name in args.customer_name]
        result["lookups"] = [{"rows": len(rows), "checksum": checksum(rows)} for rows in lookups]  # in argument order
    if args.seed_edge_fixture:
        result["oracle_parity"] = fx.oracle_parity(
            lambda p: proc.run(spark, customer_name=p, gold_schema=gold, materialise_outputs=False).collect(),
            spark.table(f"{gold}.{proc.REPORT_TABLE}").collect(),
        )
        if not args.skip_function:
            result["oracle_parity_function"] = fx.oracle_parity(
                lambda p: spark.sql(f"SELECT * FROM {gold}.{proc.FUNCTION_NAME}(:p)", args={"p": p}).collect(), None
            )
    print(json.dumps(result, default=str, indent=2))
    if args.seed_edge_fixture and not all(
        v["ok"] for v in (result["oracle_parity"], result.get("oracle_parity_function", {"ok": True}))
    ):
        raise SystemExit("rpt_balance_per_customer / sp_balance_per_customer differ from the SQL Server oracle")
    return result


if __name__ == "__main__":
    main(sys.argv[1:])
