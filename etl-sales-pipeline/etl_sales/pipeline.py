from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from nova_spark_core import (
    IngestionEnricher,
    SourceAuditRule,
    normalize_column_names,
    trim_string_columns,
)


def transform_sales_batch(df: DataFrame) -> DataFrame:
    """Applies standardization, business filtering, and audit metadata."""
    normalized_df = normalize_column_names(df)
    cleaned_df = trim_string_columns(normalized_df, columns=["channel"])
    valid_sales_df = cleaned_df.filter(F.col("amount") > 0)

    enricher = IngestionEnricher(rules=[SourceAuditRule(source_system="sales_stream")])
    return enricher.enrich(valid_sales_df)


def run_pipeline() -> None:
    spark = SparkSession.builder.appName("etl-sales-pipeline").getOrCreate()
    raw_df = spark.read.format("json").load("/mnt/landing/sales/")
    processed_df = transform_sales_batch(raw_df)
    processed_df.write.format("delta").mode("append").saveAsTable("bronze.sales")
