import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
RECON = os.path.dirname(HERE)
ROOT = os.path.dirname(RECON)
for p in (RECON, os.path.join(ROOT, "databricks", "src"), os.path.join(ROOT, "databricks", "tests")):
    sys.path.insert(0, p)

from spark_fixture import spark  # noqa: E402,F401


@pytest.fixture(scope="session")
def mssql():
    """Live SQL Server 2022 (recon/oracle_fallback.py --start-container). Skipped when not reachable."""
    if not os.environ.get("MSSQL_SA_PASSWORD"):
        pytest.skip("MSSQL_SA_PASSWORD not set: start SQL Server 2022 with recon/oracle_fallback.py --start-container")
    import tsql

    try:
        conn = tsql.connect("master")
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"SQL Server not reachable: {exc}")
    yield conn
    conn.close()
