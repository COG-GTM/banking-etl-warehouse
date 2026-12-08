"""Kestrel Bank port of T-SQL ``sp_DailyTransaction(@start_date DATE, @end_date DATE)``.

T-SQL semantics kept exactly:
- day = ``CAST(TransactionDate AS DATE)`` (time of day dropped); gold stores the legacy wall clock as UTC, so the
  day is taken from the UTC epoch day (``DAY_SQL``), independent of ``spark.sql.session.timeZone``, filter ``BETWEEN`` both ends inclusive;
  a reversed range or a range without transactions returns no rows; NULL TransactionDate never matches.
- ``COUNT(TransactionID)`` (non-NULL ids) as INT and ``SUM(Amount)`` as MONEY -> DECIMAL(19,4); a day whose
  amounts are all NULL keeps its row with a NULL TotalAmount.
- ordered by ``Date``.
"""
import datetime

from pyspark.sql import functions as F

from kestrel_etl import config, utils

PROC_NAME = "sp_daily_transaction"
REPORT_TABLE = "rpt_daily_transaction"
RESULT_COLUMNS = ("Date", "TotalTransactions", "TotalAmount")
DAY_SQL = ("date_from_unix_date(CAST((unix_micros(TransactionDate) - pmod(unix_micros(TransactionDate), 86400000000))"
           " div 86400000000 AS INT))")


def _as_date(value):
    if value is None or isinstance(value, datetime.date):
        return value
    return datetime.date.fromisoformat(str(value))


def transform(fact, start_date=None, end_date=None):
    """Daily totals of a gold ``fact_transaction`` DataFrame; missing bounds default to its full date range."""
    day = F.expr(DAY_SQL)
    start_date, end_date = _as_date(start_date), _as_date(end_date)
    if start_date is None or end_date is None:
        bounds = fact.agg(F.min(day).alias("lo"), F.max(day).alias("hi")).first()
        start_date = bounds["lo"] if start_date is None else start_date
        end_date = bounds["hi"] if end_date is None else end_date
    return (
        fact.where(day.between(F.lit(start_date).cast("date"), F.lit(end_date).cast("date")))
        .groupBy(day.alias("Date"))
        .agg(F.count("TransactionID").cast("int").alias("TotalTransactions"),
             F.sum("Amount").cast("decimal(19,4)").alias("TotalAmount"))
        .orderBy("Date")
    )


def function_ddl(gold_schema):
    """UC SQL table function mirroring the procedure signature (OSS Spark cannot parse RETURNS TABLE)."""
    return f"""CREATE OR REPLACE FUNCTION {gold_schema}.{PROC_NAME}(start_date DATE, end_date DATE)
RETURNS TABLE (`Date` DATE, TotalTransactions INT, TotalAmount DECIMAL(19,4))
COMMENT 'Kestrel Bank port of T-SQL sp_DailyTransaction(@start_date, @end_date): daily transaction count and amount, inclusive date range'
RETURN
  {function_query(gold_schema, f"{PROC_NAME}.start_date", f"{PROC_NAME}.end_date")}"""


def function_query(gold_schema, start_expr, end_expr):
    return f"""SELECT {DAY_SQL} AS `Date`,
         CAST(COUNT(TransactionID) AS INT) AS TotalTransactions,
         CAST(SUM(Amount) AS DECIMAL(19,4)) AS TotalAmount
  FROM {gold_schema}.fact_transaction
  WHERE {DAY_SQL} BETWEEN {start_expr} AND {end_expr}
  GROUP BY {DAY_SQL}
  ORDER BY `Date`"""


def run(spark, prefix=None, start_date=None, end_date=None, gold_schema=None, register_function=None):
    """Return the procedure result for [start_date, end_date] (defaults: full range of gold.fact_transaction).

    Also materialises ``<gold>.rpt_daily_transaction`` for the full range and (re)creates the UC table
    function ``<gold>.sp_daily_transaction``. ``gold_schema`` overrides ``<catalog>.<prefix>gold`` (scratch runs).
    ``register_function=None`` registers the function except in the local ``spark_catalog`` (no Unity Catalog).
    """
    start_date, end_date = _as_date(start_date), _as_date(end_date)
    gold = gold_schema or config.schema("gold", prefix)
    fact = spark.table(f"{gold}.fact_transaction")
    (transform(fact).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{gold}.{REPORT_TABLE}"))
    if register_function is None:
        parts = gold.replace("`", "").split(".")
        register_function = (parts[0] if len(parts) > 2 else spark.catalog.currentCatalog()) != utils.LOCAL_CATALOG
    if register_function:
        spark.sql(function_ddl(gold))
    return transform(fact, start_date, end_date)
