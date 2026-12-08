import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "entrypoints"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark 4 + Delta session; catalog spark_catalog (set via KESTREL_CATALOG by utils.get_spark)."""
    from kestrel_etl import utils

    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")
    session = utils.get_spark("local", warehouse_dir=tmp_path_factory.mktemp("warehouse"))
    yield session
    session.stop()
