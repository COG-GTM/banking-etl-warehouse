"""Port of Talend job Load_DimBranch (tMSSqlInput -> tMap -> tMSSqlOutput DimBranch).

Talend source query: SELECT branch_id, branch_name, branch_location FROM dbo.branch.
tMap passes the three columns through unchanged (no trim, no lookups); tMSSqlOutput
inserts into DWH.dbo.DimBranch with DIE_ON_ERROR=false, so rows the target rejects are
skipped. Here those rows are written to a quarantine table with a reason instead.

bronze.branch (STRING) -> silver.branch (typed) -> gold.dim_branch (BranchID, BranchName, BranchLocation).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from kestrel_etl import config

BRANCH_NAME_MAX_LEN = 100
BRANCH_LOCATION_MAX_LEN = 255

GOLD_COLUMNS = ("BranchID", "BranchName", "BranchLocation")
GOLD_DDL = "BranchID INT NOT NULL, BranchName STRING, BranchLocation STRING"
QUARANTINE_COLUMNS = ("branch_id", "branch_name", "branch_location", "_source", "_ingested_at", "reject_reason")


def tables(prefix=None, scratch_schema=None):
    """Fully qualified table names; a scratch schema holds every layer with layer-prefixed names."""
    if scratch_schema:
        base = f"{config.CATALOG}.{scratch_schema}"
        return {
            "bronze": f"{base}.bronze_branch",
            "silver": f"{base}.silver_branch",
            "quarantine": f"{base}.silver_branch_quarantine",
            "gold": f"{base}.dim_branch",
        }
    return {
        "bronze": config.table("bronze", "branch", prefix),
        "silver": config.table("silver", "branch", prefix),
        "quarantine": config.table("silver", "branch_quarantine", prefix),
        "gold": config.table("gold", "dim_branch", prefix),
    }


def transform(bronze: DataFrame):
    """bronze.branch (all STRING) -> (silver, quarantine) DataFrames.

    Bronze is append-only ingestion history, so only the latest ingestion of each
    branch_id is kept. Rows are quarantined when branch_id is missing or not an INT
    (source column is INT NOT NULL / DimBranch PK), when the same branch_id appears
    more than once in its latest ingestion (PK violation), or when a value exceeds the
    DimBranch VARCHAR length.
    """
    if "_source" not in bronze.columns:
        bronze = bronze.withColumn("_source", F.lit(None).cast("string"))
    if "_ingested_at" not in bronze.columns:
        bronze = bronze.withColumn("_ingested_at", F.lit(None).cast("timestamp"))

    typed = bronze.select(
        F.col("branch_id").cast("string").alias("branch_id"),
        F.col("branch_name").cast("string").alias("branch_name"),
        F.col("branch_location").cast("string").alias("branch_location"),
        F.col("_source").cast("string").alias("_source"),
        F.col("_ingested_at").cast("timestamp").alias("_ingested_at"),
        F.expr("try_cast(branch_id AS INT)").alias("branch_id_int"),
    )

    reason = (
        F.when(F.col("branch_id").isNull() | (F.trim(F.col("branch_id")) == ""), F.lit("branch_id_missing"))
        .when(F.col("branch_id_int").isNull(), F.lit("branch_id_not_int"))
        .when(F.length("branch_name") > BRANCH_NAME_MAX_LEN, F.lit("branch_name_too_long"))
        .when(F.length("branch_location") > BRANCH_LOCATION_MAX_LEN, F.lit("branch_location_too_long"))
    )
    checked = typed.withColumn("reject_reason", reason)

    valid = checked.filter(F.col("reject_reason").isNull())
    latest = Window.partitionBy("branch_id_int")
    valid = valid.withColumn("_latest_at", F.max("_ingested_at").over(latest)).filter(
        F.col("_ingested_at").eqNullSafe(F.col("_latest_at"))
    )
    valid = valid.withColumn(
        "_distinct_rows",
        F.size(F.collect_set(F.struct("branch_name", "branch_location")).over(latest)),
    ).withColumn("_rows", F.count(F.lit(1)).over(latest))
    # identical re-deliveries within one ingestion collapse to one row; conflicting ones are rejected
    duplicate = F.col("_distinct_rows") > 1

    silver = (
        valid.filter(~duplicate)
        .dropDuplicates(["branch_id_int"])
        .select(
            F.col("branch_id_int").alias("branch_id"),
            "branch_name",
            "branch_location",
            "_source",
            "_ingested_at",
        )
    )
    quarantine = checked.filter(F.col("reject_reason").isNotNull()).select(*QUARANTINE_COLUMNS).unionByName(
        valid.filter(duplicate).withColumn("reject_reason", F.lit("duplicate_branch_id")).select(*QUARANTINE_COLUMNS)
    )
    return silver, quarantine


def to_gold(silver: DataFrame) -> DataFrame:
    """silver.branch -> gold.dim_branch, column names/order of sql_scripts/01_create_tables.sql DimBranch."""
    return silver.select(
        F.col("branch_id").cast("int").alias("BranchID"),
        F.col("branch_name").cast("string").alias("BranchName"),
        F.col("branch_location").cast("string").alias("BranchLocation"),
    )


def run(spark, prefix=None, scratch_schema=None) -> dict:
    """Run bronze.branch -> silver.branch -> gold.dim_branch and return row counts."""
    names = tables(prefix, scratch_schema)
    bronze = spark.table(names["bronze"])
    silver, quarantine = transform(bronze)

    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(names["silver"])
    quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(names["quarantine"])
    silver_saved = spark.table(names["silver"])
    spark.sql(f"CREATE OR REPLACE TABLE {names['gold']} ({GOLD_DDL}) USING DELTA")
    to_gold(silver_saved).write.format("delta").mode("append").saveAsTable(names["gold"])

    return {
        "bronze": bronze.count(),
        "silver": silver_saved.count(),
        "quarantine": spark.table(names["quarantine"]).count(),
        "gold": spark.table(names["gold"]).count(),
    }
