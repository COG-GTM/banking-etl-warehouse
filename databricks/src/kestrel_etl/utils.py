"""Shared Spark helpers: session (local / Databricks / Databricks Connect serverless), schemas, Delta writes."""
import os

from kestrel_etl import config

LOCAL_CATALOG = "spark_catalog"
MAVEN_MIRROR = "https://maven-central.storage-download.googleapis.com/maven2/"


def on_databricks():
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(mode=None, warehouse_dir=None):
    """Return a SparkSession.

    mode: "databricks" (inside a Databricks job/notebook), "connect" (Databricks Connect, serverless),
    "local" (OSS Spark + Delta). Default: KESTREL_SPARK_MODE env, else databricks when running on
    Databricks, else local. Every mode uses spark.sql.session.timeZone=UTC (CONTRACT.md). Local sessions use catalog spark_catalog (OSS Spark has no UC), set
    through KESTREL_CATALOG so config.table() resolves to existing schemas.
    """
    mode = mode or os.environ.get("KESTREL_SPARK_MODE") or ("databricks" if on_databricks() else "local")
    if mode in ("databricks", "connect"):
        if mode == "databricks":
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.getOrCreate()
        else:
            from databricks.connect import DatabricksSession
            spark = DatabricksSession.builder.serverless().getOrCreate()
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        return spark
    if mode != "local":
        raise ValueError(f"unknown spark mode {mode!r}")

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ.setdefault("KESTREL_CATALOG", LOCAL_CATALOG)
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("kestrel-etl-local")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.repositories", MAVEN_MIRROR)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if warehouse_dir:
        builder = builder.config("spark.sql.warehouse.dir", str(warehouse_dir))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def create_schemas(spark, prefix=None, layers=config.LAYERS, catalog=None):
    """CREATE SCHEMA IF NOT EXISTS for every layer; returns the schema names."""
    names = [config.schema(layer, prefix, catalog) for layer in layers]
    for name in names:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {name}")
    return names


def overwrite_table(df, full_name, comment=None):
    """Replace a Delta table (data and schema) with df; returns the written row count."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name))
    if comment:
        escaped = comment.replace("\\", "\\\\").replace("'", "\\'")
        df.sparkSession.sql(f"COMMENT ON TABLE {full_name} IS '{escaped}'")
    return df.sparkSession.table(full_name).count()


def append_table(df, full_name, comment=None):
    """Append df to a Delta table (created on first write); returns the appended row count."""
    df.write.format("delta").mode("append").saveAsTable(full_name)
    if comment:
        escaped = comment.replace("\\", "\\\\").replace("'", "\\'")
        df.sparkSession.sql(f"COMMENT ON TABLE {full_name} IS '{escaped}'")
    return df.count()


def latest_batch(spark, full_name):
    """Rows of the newest bronze ingestion batch (`_ingested_at = max(_ingested_at)`, CONTRACT.md)."""
    from pyspark.sql import functions as F

    df = spark.table(full_name)
    return df.where(F.col("_ingested_at") == df.agg(F.max("_ingested_at")).first()[0])


def table_exists(spark, full_name):
    return spark.catalog.tableExists(full_name)


def row_counts(spark, prefix=None, layers=config.LAYERS, catalog=None):
    """{"<layer>.<table>": count} for every table in the run's schemas that exist."""
    counts = {}
    for layer in layers:
        name = config.schema(layer, prefix, catalog)
        if not spark.catalog.databaseExists(name):
            continue
        for row in spark.sql(f"SHOW TABLES IN {name}").collect():
            if row["isTemporary"]:
                continue
            key = f"{layer}.{row['tableName']}"
            try:
                counts[key] = spark.table(f"{name}.{row['tableName']}").count()
            except Exception as exc:  # e.g. a view another stage left broken: report, don't fail the run
                counts[key] = f"error: {type(exc).__name__}"
    return counts
