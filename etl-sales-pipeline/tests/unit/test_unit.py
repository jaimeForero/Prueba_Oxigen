import pytest
from pyspark.sql import SparkSession
from etl_sales.pipeline import transform_sales_batch


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("etl-sales-unit-tests")
        .getOrCreate()
    )


def test_transform_filters_negative_amounts_and_trims(spark):
    df = spark.createDataFrame(
        [(1, 150.0, "  WEB  "), (2, -10.0, "APP"), (3, 0.0, "WEB")],
        ["Sale ID", "Amount", "Channel"],
    )
    result = transform_sales_batch(df)

    assert result.count() == 1
    row = result.collect()[0]
    assert row["sale_id"] == 1
    assert row["channel"] == "WEB"
    assert "_ingested_at" in result.columns
