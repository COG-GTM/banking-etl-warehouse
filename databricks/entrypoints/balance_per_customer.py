"""spark_python_task: materialise rpt_balance_per_customer + UC function sp_balance_per_customer.

Parameters: --prefix <run prefix> [--catalog migration_demo] [--gold-schema <schema>]
            [--customer-name <name> ...] [--skip-function] [--seed-edge-fixture]

--seed-edge-fixture writes the fictional edge-case gold rows (tests/balance_per_customer_fixture.py)
into --gold-schema (a scratch schema) first and checks every result against the SQL Server 2022
oracle output committed in tests/parity/balance_per_customer_expected.json.
"""
import argparse
import inspect
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(inspect.currentframe().f_code.co_filename))
sys.path[:0] = [os.path.join(os.path.dirname(_HERE), "src"), os.path.join(os.path.dirname(_HERE), "tests")]

from pyspark.sql import SparkSession  # noqa: E402

from kestrel_etl.config import CATALOG  # noqa: E402
from kestrel_etl.procs import balance_per_customer as proc  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", default=None)
    parser.add_argument("--catalog", default=CATALOG)
    parser.add_argument("--gold-schema", default=None)
    parser.add_argument("--customer-name", action="append", default=[])
    parser.add_argument("--skip-function", action="store_true")
    parser.add_argument("--seed-edge-fixture", action="store_true")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.getOrCreate()
    if args.seed_edge_fixture:
        import balance_per_customer_fixture as fx

        if not args.gold_schema or not args.gold_schema.split("_")[-3:-2] == ["scr"]:
            raise SystemExit("--seed-edge-fixture writes gold tables: pass a scratch --gold-schema")
        fx.write_gold(spark, args.gold_schema, fx.gold_rows(), catalog=args.catalog)
    result = proc.materialise(
        spark, args.prefix, catalog=args.catalog, gold_schema=args.gold_schema,
        create_function=not args.skip_function,
    )
    result["samples"] = {
        name: [r.asDict() for r in proc.run(
            spark, args.prefix, name, catalog=args.catalog, gold_schema=args.gold_schema
        ).collect()]
        for name in args.customer_name
    }
    if args.seed_edge_fixture:
        result["oracle_parity"] = fx.oracle_parity(
            lambda p: proc.run(spark, args.prefix, p, catalog=args.catalog, gold_schema=args.gold_schema).collect(),
            spark.table(f"`{args.catalog}`.`{args.gold_schema}`.`{proc.REPORT_TABLE}`").collect(),
        )
        if args.skip_function is False:
            result["oracle_parity_function"] = fx.oracle_parity(
                lambda p: spark.sql(
                    f"SELECT * FROM `{args.catalog}`.`{args.gold_schema}`.`{proc.FUNCTION_NAME}`(:p)", args={"p": p}
                ).collect(),
                None,
            )
    print(json.dumps(result, default=str, indent=2))
    if args.seed_edge_fixture and not all(
        v is None or v["ok"] for v in (result["oracle_parity"], result.get("oracle_parity_function"))
    ):
        raise SystemExit("rpt_balance_per_customer / sp_balance_per_customer differ from the SQL Server oracle")
    return result


if __name__ == "__main__":
    main(sys.argv[1:])
