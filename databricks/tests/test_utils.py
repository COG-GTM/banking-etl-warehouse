from kestrel_etl import config, utils

PREFIX = "kestrel_ut_"


def test_create_schemas_and_overwrite(spark):
    names = utils.create_schemas(spark, PREFIX)
    assert names == [f"spark_catalog.{PREFIX}{layer}" for layer in config.LAYERS]
    assert all(spark.catalog.databaseExists(n) for n in names)

    target = config.table("silver", "t", PREFIX)
    assert utils.overwrite_table(spark.createDataFrame([(1, "a"), (2, "b")], "id INT, v STRING"), target,
                                 comment="Kestrel's test") == 2
    # schema and data are replaced, not appended
    assert utils.overwrite_table(spark.createDataFrame([("x",)], "other STRING"), target) == 1
    assert spark.table(target).columns == ["other"]
    assert utils.table_exists(spark, target)
    detail = spark.sql(f"DESCRIBE DETAIL {target}").collect()[0]
    assert detail["format"] == "delta"


def test_row_counts(spark):
    utils.create_schemas(spark, "kestrel_rc_", layers=("gold",))
    utils.overwrite_table(spark.range(3), config.table("gold", "three", "kestrel_rc_"))
    assert utils.row_counts(spark, "kestrel_rc_") == {"gold.three": 3}


def test_unknown_mode():
    import pytest

    with pytest.raises(ValueError):
        utils.get_spark("cluster")
