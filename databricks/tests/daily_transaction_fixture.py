"""Shared by the local pytest suite and the live Databricks parity task for sp_DailyTransaction."""
import json
from pathlib import Path

from pyspark.sql import functions as F

ORACLE_PATH = Path(__file__).resolve().parent / "fixtures" / "sp_daily_transaction_oracle.json"


def load_oracle(path=ORACLE_PATH):
    return json.loads(Path(path).read_text())


def fact_frame(spark, rows):
    """Gold fact_transaction (contract types) from the rows SQL Server stored in DWH.dbo.FactTransaction."""
    raw = spark.createDataFrame(
        rows, "TransactionID INT, AccountID INT, TransactionDate STRING, Amount STRING, TransactionType STRING, BranchID INT")
    return raw.select(
        "TransactionID", "AccountID",
        F.to_timestamp("TransactionDate", "yyyy-MM-dd HH:mm:ss.SSS").alias("TransactionDate"),
        F.col("Amount").cast("decimal(19,4)").alias("Amount"),
        "TransactionType", "BranchID")


def canonical(rows):
    return [[r["Date"].isoformat(), r["TotalTransactions"],
             None if r["TotalAmount"] is None else f"{r['TotalAmount']:.4f}"] for r in rows]
