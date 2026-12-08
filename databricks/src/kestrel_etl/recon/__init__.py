"""Databricks-side reconciliation: canonical hashes of the gold layer for comparison with the SQL Server oracle."""
import json
import re
from datetime import datetime, timezone

from ..config import resolve_catalog, resolve_prefix
from .spec import SPECS

MAX_JSON_BYTES = 900_000
TZ_KEY = "spark.sql.session.timeZone"
_IDENT = re.compile(r"^[A-Za-z0-9_]+$")


def run(spark, prefix=None, catalog=None, gold_schema=None, recon_schema=None,
        databricks_run_id=None, write=True, row_limit=500, specs=SPECS):
    """Hash every reconciled gold object, write `<recon_schema>.recon_results`, return the JSON-able result."""
    prefix = resolve_prefix(prefix)
    catalog = resolve_catalog(catalog)
    gold_schema = gold_schema or f"{prefix}gold"
    recon_schema = recon_schema or f"{prefix}recon"
    for ident in (catalog, gold_schema, recon_schema):
        if not _IDENT.match(ident):
            raise ValueError(f"invalid catalog/schema identifier: {ident!r}")
    previous_tz = spark.conf.get(TZ_KEY)
    spark.conf.set(TZ_KEY, "UTC")  # CONTRACT.md: wall-clock timestamps, no tz conversion
    try:
        return _run(spark, catalog, gold_schema, recon_schema, databricks_run_id, write, row_limit, specs)
    finally:
        spark.conf.set(TZ_KEY, previous_tz)


def _run(spark, catalog, gold_schema, recon_schema, databricks_run_id, write, row_limit, specs):
    from pyspark.errors import AnalysisException

    from .hashing import table_metrics

    tables = []
    for spec in specs:
        fqn = f"{catalog}.{gold_schema}.{spec.name}"
        entry = {"name": spec.name, "kind": spec.kind, "fqn": fqn}
        try:
            entry.update(table_metrics(spark.table(fqn), spec, row_limit=row_limit))
            entry["status"] = "ok"
        except AnalysisException as exc:
            entry.update(status="missing", error=str(exc).splitlines()[0][:300])
        tables.append(entry)

    result = {
        "engine": "databricks",
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "databricks_run_id": str(databricks_run_id) if databricks_run_id else None,
        "catalog": catalog,
        "gold_schema": gold_schema,
        "recon_schema": recon_schema,
        "spark_version": spark.version,
        "tables": tables,
    }
    if len(json.dumps(result)) > MAX_JSON_BYTES:
        for t in tables:
            t.pop("row_hashes", None)
        result["rows_dropped"] = True
    if write:
        write_results(spark, result)
    return result


def write_results(spark, result):
    """Overwrite `<catalog>.<recon_schema>.recon_results` with one row per table metric."""
    from pyspark.sql.types import StringType, StructField, StructType

    records = []
    for t in result["tables"]:
        base = (result["generated_at"], result["databricks_run_id"], t["name"], t["kind"], t["fqn"])
        if t["status"] != "ok":
            records.append(base + ("status", None, t["status"]))
            continue
        records.append(base + ("row_count", None, str(t["row_count"])))
        records.append(base + ("checksum", None, t["checksum"]))
        records.extend(base + ("column_hash", c, h) for c, h in t["columns"].items())
    cols = ["generated_at", "databricks_run_id", "table_name", "kind", "fqn", "metric", "column_name", "value"]
    schema = StructType([StructField(c, StringType()) for c in cols])
    target = f"{result['catalog']}.{result['recon_schema']}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target}")
    (spark.createDataFrame(records, schema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(f"{target}.recon_results"))
