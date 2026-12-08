import csv
import datetime as dt

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, TimestampType

from kestrel_etl import bronze, config, utils

PREFIX = "kestrel_bronze_ut_"
EXPECTED = {"customer": 20, "city": 52, "state": 9, "account": 21, "branch": 5, "transaction_db": 10,
            "transaction_csv": 12, "transaction_excel": 7}


def test_tables_match_contract():
    assert set(bronze.TABLES) == set(EXPECTED)


def test_excel_text():
    assert bronze.excel_text(None) is None
    assert bronze.excel_text(1500000) == "1500000"
    assert bronze.excel_text(6.0) == "6"
    assert bronze.excel_text(2.5) == "2.5"
    assert bronze.excel_text(dt.datetime(2024, 1, 18, 13, 10)) == "2024-01-18 13:10:00"
    assert bronze.excel_text("Deposit") == "Deposit"


def test_read_sources_exact_values():
    header, rows, label = bronze.read_source("transaction_csv")
    assert header == ["transaction_id", "account_id", "transaction_date", "amount", "transaction_type", "branch_id"]
    assert rows[0] == ["14", "13", "21-01-2024 14:00:00", "1500000", "Deposit", "4"]
    assert label == "transaction_csv.csv"

    header, rows, _ = bronze.read_source("transaction_excel")
    assert header[0] == "transaction_id" and len(rows) == 7
    assert rows[0] == ["6", "6", "2024-01-18 13:10:00", "50000", "Withdrawal", "1"]

    header, rows, label = bronze.read_source("customer")
    with open(bronze.source_dir() / "extracted" / "customer.csv", encoding="utf-8") as fh:
        raw = list(csv.reader(fh))
    assert header == raw[0] and rows == raw[1:]
    assert label == "sample.bak:dbo.customer"


def test_read_csv_empty_is_null(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("a,b\n1,\n,\n", encoding="utf-8")
    assert bronze.read_csv(p) == (["a", "b"], [["1", None]])


def test_run_writes_all_string_tables(spark):
    counts = bronze.run(spark, PREFIX)
    assert counts == EXPECTED
    for name, n in EXPECTED.items():
        df = utils.latest_batch(spark, config.table("bronze", name, PREFIX))
        assert df.count() == n
        assert df.select("_ingested_at").distinct().count() == 1
        fields = {f.name: f.dataType for f in df.schema.fields}
        assert fields.pop("_ingested_at") == TimestampType()
        assert fields.pop("_row_number") == LongType()
        assert df.agg(F.min("_row_number"), F.max("_row_number")).first() == (1, n)
        assert all(t == StringType() for t in fields.values()), name
        assert df.select("_source").distinct().count() == 1
    acct = utils.latest_batch(spark, config.table("bronze", "account", PREFIX)).orderBy("account_id").first()
    assert acct["_source"] == "sample.bak:dbo.account"


def test_ingested_at_is_utc_instant(spark):
    import datetime as dt

    from pyspark.sql import functions as F

    df = bronze.to_dataframe(spark, ["a"], [["x"]], "t", dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc))
    spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
    try:
        assert df.select(F.unix_timestamp("_ingested_at")).first()[0] == 1704164645
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


def test_run_appends_one_batch_per_table(spark):
    name = config.table("bronze", "branch", PREFIX)
    bronze.run(spark, PREFIX, tables=("branch",))
    before = spark.table(name).count()
    assert bronze.run(spark, PREFIX, tables=("branch",)) == {"branch": 5}
    assert spark.table(name).count() == before + 5
    assert spark.table(name).where("_ingested_at IS NULL").count() == 0
    latest = utils.latest_batch(spark, name)
    assert latest.count() == 5 and latest.select("_ingested_at").distinct().count() == 1


def test_empty_source_fails(spark, tmp_path):
    import pytest

    (tmp_path / "extracted").mkdir()
    (tmp_path / "extracted" / "branch.csv").write_text("branch_id,branch_name,branch_location\n", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        bronze.run(spark, PREFIX, source=tmp_path, tables=("branch",))


def test_empty_later_source_writes_nothing(spark, tmp_path):
    import pytest

    prefix = "kestrel_bronze_atomic_ut_"
    (tmp_path / "extracted").mkdir()
    (tmp_path / "extracted" / "state.csv").write_text("state_id,state_name\n1,A\n", encoding="utf-8")
    (tmp_path / "extracted" / "branch.csv").write_text("branch_id,branch_name,branch_location\n", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        bronze.run(spark, prefix, source=tmp_path, tables=("state", "branch"))
    assert not utils.table_exists(spark, config.table("bronze", "state", prefix))


def test_append_adds_row_number_to_legacy_table_but_rejects_header_drift(spark, tmp_path):
    import pytest

    prefix = "kestrel_bronze_legacy_ut_"
    name = config.table("bronze", "state", prefix)
    utils.create_schemas(spark, prefix, layers=("bronze",))
    legacy = bronze.to_dataframe(spark, ["state_id", "state_name"], [["1", "A"]], "x", dt.datetime.now(dt.timezone.utc))
    utils.overwrite_table(legacy.drop("_row_number"), name)
    (tmp_path / "extracted").mkdir()
    src = tmp_path / "extracted" / "state.csv"
    src.write_text("state_id,state_name\n2,B\n", encoding="utf-8")
    assert bronze.run(spark, prefix, source=tmp_path, tables=("state",)) == {"state": 1}
    latest = utils.latest_batch(spark, name).collect()
    assert [(r.state_id, r.state_name, r._row_number) for r in latest] == [("2", "B", 1)]
    src.write_text("state_id,state_label\n3,C\n", encoding="utf-8")
    with pytest.raises(Exception):
        bronze.run(spark, prefix, source=tmp_path, tables=("state",))
    assert "state_label" not in spark.table(name).columns
