"""Session-scoped local Spark 4.0.1 + Delta 4.0.0 fixture (UTC, Maven mirror), shared by databricks/ and recon/ tests."""
import os
import tempfile
import time

import pytest

os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")
os.environ["TZ"] = "UTC"  # PySpark converts naive datetimes with the Python process's local zone
time.tzset()


@pytest.fixture(scope="session")
def spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName("kestrel-recon-tests")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
               .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="kestrel-recon-wh-"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
