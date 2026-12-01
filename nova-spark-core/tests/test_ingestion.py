import pytest
from pyspark.sql import SparkSession
from nova_spark_core.ingestion import (
    IngestionEnricher,
    SourceAuditRule,
    normalize_column_names,
    trim_string_columns,
)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[1]")
        .appName("nova-spark-core-tests")
        .getOrCreate()
    )


def test_normalize_column_names(spark):
    df = spark.createDataFrame([(1, "A")], ["Order ID", " Customer Name "])
    result = normalize_column_names(df)

    assert result.columns == ["order_id", "customer_name"]


def test_trim_string_columns(spark):
    df = spark.createDataFrame([(1, "  ONLINE  ", "  EU ")], ["id", "channel", "region"])
    result = trim_string_columns(df, columns=["channel", "region", "non_existent"])

    row = result.collect()[0]
    assert row["channel"] == "ONLINE"
    assert row["region"] == "EU"


def test_ingestion_enricher_with_source_audit(spark):
    df = spark.createDataFrame([(1, "order_100")], ["id", "order_code"])
    enricher = IngestionEnricher(rules=[SourceAuditRule(source_system="checkout_api")])
    result = enricher.enrich(df)

    assert "_ingested_at" in result.columns
    assert "_source_system" in result.columns
    assert result.collect()[0]["_source_system"] == "checkout_api"
