from abc import ABC, abstractmethod
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def normalize_column_names(df: DataFrame) -> DataFrame:
    """Normalizes DataFrame column names to lowercase snake_case."""
    renamed = {
        col_name: col_name.strip().lower().replace(" ", "_")
        for col_name in df.columns
    }
    return df.withColumnsRenamed(renamed)


def trim_string_columns(df: DataFrame, columns: list[str]) -> DataFrame:
    """Trims leading and trailing whitespace from the specified string columns."""
    for col_name in columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.trim(F.col(col_name)))
    return df


class EnrichmentRule(ABC):
    """Base abstraction for DataFrame enrichment rules (Open-Closed Principle)."""

    @abstractmethod
    def apply(self, df: DataFrame) -> DataFrame:
        """Applies an enrichment transformation to the DataFrame."""
        raise NotImplementedError


class SourceAuditRule(EnrichmentRule):
    """Adds standard Medallion Bronze ingestion metadata columns."""

    def __init__(self, source_system: str) -> None:
        self.source_system = source_system

    def apply(self, df: DataFrame) -> DataFrame:
        return df.withColumns(
            {
                "_ingested_at": F.current_timestamp(),
                "_source_system": F.lit(self.source_system),
            }
        )


class IngestionEnricher:
    """Applies a sequence of EnrichmentRule instances without modifying core logic."""

    def __init__(self, rules: list[EnrichmentRule]) -> None:
        self.rules = rules

    def enrich(self, df: DataFrame) -> DataFrame:
        for rule in self.rules:
            df = rule.apply(df)
        return df
