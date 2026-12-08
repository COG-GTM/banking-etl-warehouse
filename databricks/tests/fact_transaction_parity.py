"""Shared fixtures and canonical-hash parity helpers for Load_FactTransaction (local pytest + live run)."""
import csv
import datetime as dt
import hashlib
import json
import os
import zipfile
import xml.etree.ElementTree as ET
from decimal import Decimal

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
FIXTURES = os.path.join(TESTS_DIR, "fixtures")
DATA_SOURCES = os.path.abspath(os.path.join(TESTS_DIR, "..", "..", "data_sources"))
RAW_COLUMNS = ["transaction_id", "account_id", "transaction_date", "amount", "transaction_type", "branch_id"]
_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


def excel_date_text(serial):
    """Excel 1900-system date cell -> bronze ``yyyy-MM-dd HH:mm:ss`` text (CONTRACT.md), rounded to the second."""
    return (dt.datetime(1899, 12, 30) + dt.timedelta(seconds=round(float(serial) * 86400))).strftime("%Y-%m-%d %H:%M:%S")


def excel_rows(path=None):
    """Sheet1 values in sheet order, header skipped, with date cells (column 3) decoded like bronze."""
    with zipfile.ZipFile(path or os.path.join(DATA_SOURCES, "transaction_excel.xlsx")) as z:
        shared = [si.findtext(".//m:t", namespaces=_NS)
                  for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", _NS)]
        sheet = ET.fromstring(z.read("xl/worksheets/sheet1.xml"))
    rows = []
    for row in sheet.find("m:sheetData", _NS).findall("m:row", _NS):
        cells = row.findall("m:c", _NS)
        rows.append([shared[int(c.findtext("m:v", namespaces=_NS))] if c.get("t") == "s"
                     else c.findtext("m:v", namespaces=_NS) for c in cells])
    return [r[:2] + [excel_date_text(r[2])] + r[3:] for r in rows[1:]]


def csv_rows(path=None):
    with open(path or os.path.join(DATA_SOURCES, "transaction_csv.csv"), newline="", encoding="iso-8859-15") as f:
        return [r for r in list(csv.reader(f))[1:] if r]


def _fixture_csv(name):
    with open(os.path.join(FIXTURES, name), newline="") as f:
        return [r for r in list(csv.reader(f))[1:] if r]


def bronze_sources():
    """Bronze-shaped (all STRING) rows per table, matching the CONTRACT bronze layout."""
    return {
        "transaction_db": _fixture_csv("bronze_transaction_db.csv"),
        "transaction_excel": excel_rows(),
        "transaction_csv": csv_rows(),
        "account": _fixture_csv("bronze_account_keys.csv"),
        "branch": _fixture_csv("bronze_branch_keys.csv"),
    }


BRONZE_COLUMNS = {"transaction_db": RAW_COLUMNS, "transaction_excel": RAW_COLUMNS, "transaction_csv": RAW_COLUMNS,
                  "account": ["account_id"], "branch": ["branch_id"]}


def bronze_frame(spark, table, rows, ingested_at="2026-12-08 00:00:00"):
    cols = BRONZE_COLUMNS[table]
    data = [tuple(None if v is None else str(v) for v in r) + (i, table, ingested_at) for i, r in enumerate(rows, 1)]
    schema = ", ".join(f"{c} STRING" for c in cols) + ", _row_number BIGINT, _source STRING, _ingested_at STRING"
    return spark.createDataFrame(data, schema).selectExpr(
        *cols, "_row_number", "_source", "CAST(_ingested_at AS TIMESTAMP) AS _ingested_at")


def canonical_value(v):
    if v is None:
        return "\\N"
    if isinstance(v, Decimal):
        return f"{v:.4f}"
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S.") + f"{v.microsecond // 1000:03d}"
    if isinstance(v, str):
        return "".join({"\\": "\\\\", "|": "\\|", "\n": "\\n", "\r": "\\r"}.get(ch, ch) for ch in v)
    return str(v)


def row_string(row):
    return "|".join(canonical_value(v) for v in row)


def sha256(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def table_checksum(row_hashes):
    return sha256("\n".join(sorted(row_hashes)))


def oracle():
    with open(os.path.join(FIXTURES, "fact_transaction_sqlserver.json")) as f:
        return json.load(f)


# Contract parity edge cases, fed through the transaction_db input (DATETIME2 text) and stored by SQL Server
# in a DATETIME/MONEY copy of FactTransaction: DATETIME tick rounding and canonical string escaping.
EDGE_ROWS = [
    ["101", "1", "2024-01-02 03:04:05.001", "10", "Deposit", "1"],
    ["102", "1", "2024-01-02 03:04:05.002", "10", "Deposit", "1"],
    ["103", "1", "2024-01-02 03:04:05.005", "10", "Deposit", "1"],
    ["104", "1", "2024-01-02 03:04:05.995", "10", "Deposit", "1"],
    ["105", "1", "2024-12-31 23:59:59.999", "10", "Deposit", "1"],
    ["106", "1", "2024-01-02 03:04:05", "10", "line\nbreak", "1"],
    ["107", "1", "2024-01-02 03:04:05", "10", "line\\nbreak", "1"],
    ["108", "1", "2024-01-02 03:04:05", "10", "a|b\\N\\\r", "1"],
    ["109", "1", "2024-01-02 03:04:05", "10", "\\N", "1"],
    ["110", None, None, None, None, None],
    ["111", "1", "2024-01-02 03:04:05", "10", "Deposit ", "1"],
    ["112", "1", "2024-01-02 03:04:05", "10", "D\u00e9p\u00f4t", "1"],
    ["113", "1", "1960-01-02 03:04:05.005", "10", "Deposit", "1"],
    ["114", "1", "2024-01-02 03:04:05.0016667", "10", "Deposit", "1"],
    ["115", "1", "2024-01-02 03:04:05.0016666", "10", "Deposit", "1"],
]


def compare_with_oracle(gold_rows, expected=None):
    """gold_rows: rows in DDL order. Returns a JSON-able parity summary against the SQL Server oracle."""
    expected = expected or oracle()
    strings = [(r[0], row_string(r)) for r in gold_rows]
    actual = dict(strings)
    exp = {r["TransactionID"]: r["row_string"] for r in expected["rows"]}
    actual_checksum = table_checksum(sha256(s) for _, s in strings)
    ids = [k for k, _ in strings]
    duplicated = sorted({k for k in ids if ids.count(k) > 1})
    mismatched = sorted(k for k in set(actual) | set(exp) if actual.get(k) != exp.get(k))
    row_hash_matches = sum(1 for r in expected["rows"] if sha256(actual.get(r["TransactionID"], "")) == r["row_hash"])
    return {
        "sqlserver_rows": expected["row_count"],
        "databricks_rows": len(strings),
        "duplicated_transaction_ids": duplicated,
        "row_hash_matches": row_hash_matches,
        "mismatched_transaction_ids": mismatched,
        "sqlserver_table_checksum": expected["table_checksum"],
        "databricks_table_checksum": actual_checksum,
        "match": not mismatched and not duplicated and len(strings) == expected["row_count"]
        and actual_checksum == expected["table_checksum"],
    }
