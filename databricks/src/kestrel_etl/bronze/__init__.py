"""Bronze ingestion: the 8 Kestrel Bank sources as all-STRING Delta tables plus `_source` and `_ingested_at`.

Sources are read with plain Python (csv / openpyxl) from the repository's `data_sources/` directory and turned
into DataFrames, so the same code runs on local Spark, Databricks serverless and Databricks Connect. On
Databricks the directory is the workspace-files copy imported next to `databricks/` (see CONTRACT.md).
"""
import csv
import datetime as dt
import os
from pathlib import Path

from kestrel_etl import config, utils

EXTRACTED_TABLES = ("customer", "city", "state", "account", "branch", "transaction_db")
FLAT_FILES = {"transaction_csv": "transaction_csv.csv", "transaction_excel": "transaction_excel.xlsx"}
TABLES = EXTRACTED_TABLES + tuple(FLAT_FILES)
EXCEL_SHEET = "Sheet1"


def source_dir(explicit=None):
    """data_sources/ directory: argument, else KESTREL_SOURCE_DIR, else <repo root>/data_sources."""
    found = explicit or os.environ.get("KESTREL_SOURCE_DIR")
    return Path(found) if found else Path(__file__).resolve().parents[4] / "data_sources"


def read_csv(path):
    """(header, rows) from a UTF-8 CSV; empty fields become None (the extract writes SQL NULL as empty)."""
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        rows = [[v if v != "" else None for v in r] for r in reader if any(r)]
    return header, rows


def excel_text(value):
    """Text of a typed Excel cell: integral numbers as digits, datetimes as yyyy-MM-dd HH:mm:ss."""
    if value is None:
        return None
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, dt.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, dt.date):
        return value.strftime("%Y-%m-%d")
    return str(value)


def read_excel(path, sheet=EXCEL_SHEET):
    """(header, rows) from the first row / remaining rows of the sheet; fully empty rows are skipped."""
    import openpyxl

    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        it = wb[sheet].iter_rows(values_only=True)
        header = [str(v) for v in next(it)]
        rows = [[excel_text(v) for v in r[: len(header)]] for r in it if any(v is not None for v in r)]
    finally:
        wb.close()
    return header, rows


def read_source(name, base=None):
    """(header, rows, source label) for one bronze table."""
    base = source_dir(base)
    if name in EXTRACTED_TABLES:
        header, rows = read_csv(base / "extracted" / f"{name}.csv")
        return header, rows, f"sample.bak:dbo.{name}"
    file_name = FLAT_FILES[name]
    reader = read_excel if file_name.endswith(".xlsx") else read_csv
    header, rows = reader(base / file_name)
    return header, rows, file_name


def to_dataframe(spark, header, rows, source, ingested_at):
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    schema = StructType([StructField(c, StringType(), True) for c in header] + [StructField("_row_number", LongType(), False)])
    return (
        spark.createDataFrame([(*row, i) for i, row in enumerate(rows, 1)], schema)
        .withColumn("_source", F.lit(source))
        .withColumn("_ingested_at", F.lit(ingested_at))
    )


def run(spark, prefix=None, source=None, catalog=None, tables=TABLES):
    """Append one batch per source to <catalog>.<prefix>bronze.<name>; returns {name: batch_row_count}.

    Bronze is append-only history: every row of a table's batch shares one `_ingested_at` (tz-aware UTC, so the
    same instant in any session time zone); loaders read the latest batch (`utils.latest_batch`). Every source is
    read and checked before anything is written, so an empty or unreadable source leaves bronze untouched.
    """
    sources = {name: read_source(name, source) for name in tables}
    for name, (_, rows, label) in sources.items():
        if not rows:
            raise ValueError(f"bronze source {label} is empty; refusing to write an empty batch to {name}")
    utils.create_schemas(spark, prefix, layers=("bronze",), catalog=catalog)
    counts = {}
    for name, (header, rows, label) in sources.items():
        full_name = config.table("bronze", name, prefix, catalog)
        # tables written before `_row_number` existed get only that column; any other schema drift fails the append
        if utils.table_exists(spark, full_name) and "_row_number" not in spark.table(full_name).columns:
            spark.sql(f"ALTER TABLE {full_name} ADD COLUMNS (_row_number BIGINT)")
        df = to_dataframe(spark, header, rows, label, dt.datetime.now(dt.timezone.utc))
        counts[name] = utils.append_table(df, full_name, comment=f"Kestrel Bank bronze: raw {label} (all STRING)")
    return counts
