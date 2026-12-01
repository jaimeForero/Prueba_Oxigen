import pytest
from pyspark.sql import SparkSession
from etl_sales.pipeline import transform_sales_batch


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("etl-sales-e2e-tests")
        .getOrCreate()
    )


def test_e2e_ingestion_flow(spark, tmp_path):
    input_dir = tmp_path / "landing"
    output_dir = tmp_path / "bronze_sales"
    input_dir.mkdir()

    sample_json = input_dir / "batch_01.json"
    sample_json.write_text(
        '{"Sale ID": 101, "Amount": 49.99, "Channel": " MOBILE "}\n'
        '{"Sale ID": 102, "Amount": -5.00, "Channel": "WEB"}\n'
    )

    raw_df = spark.read.json(str(input_dir))
    processed_df = transform_sales_batch(raw_df)
    processed_df.write.mode("overwrite").parquet(str(output_dir))

    persisted_df = spark.read.parquet(str(output_dir))
    assert persisted_df.count() == 1
    row = persisted_df.collect()[0]
    assert row["sale_id"] == 101
    assert row["channel"] == "MOBILE"
    assert row["_source_system"] == "sales_stream"
