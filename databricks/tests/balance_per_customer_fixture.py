"""Fictional Kestrel Bank edge-case gold rows for the sp_BalancePerCustomer port.

Loaded identically into SQL Server 2022 (tests/parity/balance_per_customer_sqlserver.py, which
captures the procedure output into balance_per_customer_expected.json) and into local Spark.
"""
from decimal import Decimal

CUSTOMERS = [  # CustomerID, CustomerName
    (1, "Kestrel Tester"), (2, "KESTREL TESTER"), (3, "kestrel tester  "), (4, "Kestrel_Tester"),
    (5, "Kestrel%Tester"), (6, "Kestrel[1]Tester"), (7, "Késtrel Tester"), (8, None),
    (9, "Æsir Kestrel"), (10, " Kestrel Lead"), (11, "Kestrel\\Ops"), (12, "O'Kestrel"),
    (13, "Kestrel Tester"), (14, "Wren Holloway"), (15, "wren holloway"), (16, "Kestrel-Ops"),
    (17, "Kestrel Tester "), (18, "Ÿves Kestrel"), (19, "ÿves kestrel"), (20, "Kestrel^Ops"),
    (21, "Kestrel\nPipe|Ops"), (22, "Kestrel\\nPipe|Ops"),  # real newline vs literal \n (CONTRACT.md)
]
ACCOUNTS = [  # AccountID, CustomerID, AccountType, Balance, Status
    (101, 1, "saving", "1000", "active"), (102, 1, "checking", "50", "Active"),
    (103, 2, "saving", "200", "ACTIVE  "), (104, 2, "saving", "300", " active"),
    (105, 3, "checking", "400", "actíve"), (106, 4, "saving", "500", "active\t"),
    (107, 5, "saving", "600", "active"), (108, 6, "saving", None, "active"),
    (109, 7, "saving", "700", "active"), (110, 8, "saving", "800", "active"),
    (111, 9, "saving", "900", "active"), (112, 10, "saving", "10", "active"),
    (113, 11, "saving", "11", "active"), (114, 12, "saving", "12", None),
    (115, 12, "checking", "13", "active"), (116, 13, "saving", "14", "terminated"),
    (117, 13, "checking", "15.5", "active"), (118, 14, "saving", "1500000", "active"),
    (119, 15, "checking", "2500.1234", "ACTIVE"), (120, 16, None, "16", "active"),
    (121, 17, "saving", "17", "active   "), (122, 18, "saving", "18", "active"),
    (123, 19, "saving", "19", "Active"), (124, 20, "saving", "20", "active"),
    (125, 99, "saving", "99", "active"), (126, 4, "checking", "21", "active"),
    (127, 21, "saving", "22", "active"), (128, 22, "saving", "23", "active"),
]
TRANSACTIONS = [  # TransactionID, AccountID, Amount, TransactionType
    (1, 101, "100", "Deposit"), (2, 101, "30", "deposit"), (3, 101, "5", "DEPOSIT  "),
    (4, 101, "7", " Deposit"), (5, 101, "1", "Déposit"), (6, 101, "2", None),
    (7, 101, None, "Deposit"), (8, 102, "20", "Withdrawal"), (9, 103, None, None),
    (10, 107, "0.25", "Transfer"), (11, 999, "5", "Deposit"), (12, 118, "100000", "Deposit"),
    (13, 119, "0.0001", "Payment"), (14, 119, "99.9999", "Deposit"), (15, 126, "21", "Deposit\t"),
    (16, None, "3", "Deposit"),
]

PARAMS = [
    "Kestrel Tester", "kestrel tester", "KESTREL", "TESTER", "Tester ", "tester  ", "Kestrel_Tester",
    "Kestrel[_]Tester", "Kestrel[%]Tester", "Kestrel%Tester", "Kestrel[1]", "[[]1]", "K[e-f]strel T",
    "K[e-e]strel T", "K[^e]strel", "K[f-a]strel", "Kestrel[", "[]", "[^]", "æsir", "ÆSIR", "\\Ops",
    "o'k", " Kestrel Lead", "Kestrel Lead", "Wren", "WREN HOLLOWAY", "wren holloway ", "ÿves",
    "Ÿves", "Kestrel-Ops", "[-]Ops", "[a-]Ops", "Kestrel^", "[^^]Ops", "_", "%", "", None,
    "Wren" + "%" * 96 + "NOPE", "Wren" + "%" * 95 + "NOPE", "Kestrel" + " " * 95 + "Tester",
    "zzz", "estrel T", "Kestrel Tester  ", "Kestrel\n", "Kestrel\\n", "Kestrel_Pipe", "|Ops",
]


def decimal_or_none(value):
    return None if value is None else Decimal(value)


def local_spark(app_name="kestrel-mba-4030"):
    """Local Spark 4.0.1 + Delta 4.0.0 session (Maven Central mirror avoids 429s)."""
    import tempfile

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.repositories", "https://maven-central.storage-download.googleapis.com/maven2/")
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="kestrel_mba_4030_"))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def gold_rows():
    """The fixture as full DDL-order rows of DimCustomer, DimAccount, FactTransaction."""
    return {
        "dim_customer": [(i, n, None, None, None, None, None, None) for i, n in CUSTOMERS],
        "dim_account": [(a, c, t, decimal_or_none(b), None, s) for a, c, t, b, s in ACCOUNTS],
        "fact_transaction": [(t, a, None, decimal_or_none(m), ty, 1) for t, a, m, ty in TRANSACTIONS],
    }


GOLD_DDL = {
    "dim_customer": "CustomerID INT, CustomerName STRING, Address STRING, CityName STRING, "
                    "StateName STRING, Age INT, Gender STRING, Email STRING",
    "dim_account": "AccountID INT, CustomerID INT, AccountType STRING, Balance DECIMAL(19,4), "
                   "DateOpened DATE, Status STRING",
    "fact_transaction": "TransactionID INT, AccountID INT, TransactionDate TIMESTAMP, Amount DECIMAL(19,4), "
                        "TransactionType STRING, BranchID INT",
}


def write_gold(spark, schema, rows_by_table, catalog="spark_catalog"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
    for name, rows in rows_by_table.items():
        spark.createDataFrame(rows, GOLD_DDL[name]).write.format("delta").mode("overwrite") \
            .option("overwriteSchema", "true").saveAsTable(f"`{catalog}`.`{schema}`.`{name}`")


def canonical_rows(rows):
    """CONTRACT.md canonical text for result rows (same as the SQL Server oracle JSON)."""
    from parity.balance_per_customer_sqlserver import canonical

    return sorted([None if v is None else canonical(v) for v in r] for r in rows)


def oracle_parity(run_proc, report_rows):
    """Compare ``run_proc(param)`` per parameter (and report rows) with the committed SQL Server output."""
    import json
    import os

    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "parity", "balance_per_customer_expected.json")
    with open(path, encoding="utf-8") as handle:
        expected = json.load(handle)
    mismatched = [e["param"] for e in expected["params"]
                  if canonical_rows(run_proc(e["param"])) != sorted(e["rows"])]
    result = {"params": len(expected["params"]), "mismatched_params": mismatched}
    if report_rows is not None:
        result["report_rows"] = len(report_rows)
        result["report_match"] = canonical_rows(report_rows) == sorted(expected["report"])
    result["ok"] = not mismatched and result.get("report_match", True)
    return result
