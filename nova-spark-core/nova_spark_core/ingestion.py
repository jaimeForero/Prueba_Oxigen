from abc import ABC, abstractmethod

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def normalize_column_names(df: DataFrame) -> DataFrame:
    """Normalizes DataFrame column names to lowercase snake_case."""
    renamed = {col_name: col_name.strip().lower().replace(" ", "_") for col_name in df.columns}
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


class RowHashRule(EnrichmentRule):
    """Adds a deterministic SHA-256 hash of a configurable list of columns.

    Intended as a deduplication / change-detection (CDC) key in Bronze and Silver layers.

    Values are cast to string and serialized as a JSON array before hashing. Unlike a plain
    ``concat_ws`` this encoding is unambiguous: NULL, ``""`` and ``"null"`` hash differently,
    and values containing separator-like characters cannot collide
    (e.g. ``("a||", "b")`` vs ``("a", "||b")``).

    The hash depends only on the values and on the order of ``columns``, not on column names
    or Spark types, so renames and widening type changes (int -> long) keep hashes stable.
    Timestamps are rendered in the session time zone: keep ``spark.sql.session.timeZone``
    fixed (e.g. UTC) across jobs that compare hashes.
    """

    def __init__(self, columns: list[str], output_column: str = "_row_hash") -> None:
        if not columns:
            raise ValueError("RowHashRule requires at least one column to hash.")
        self.columns = list(columns)
        self.output_column = output_column

    def apply(self, df: DataFrame) -> DataFrame:
        missing = [col_name for col_name in self.columns if col_name not in df.columns]
        if missing:
            raise ValueError(f"RowHashRule: columns not found in DataFrame: {missing}")

        payload = F.to_json(F.array(*[F.col(c).cast("string") for c in self.columns]))
        return df.withColumn(self.output_column, F.sha2(payload, 256))


class IngestionEnricher:
    """Applies a sequence of EnrichmentRule instances without modifying core logic."""

    def __init__(self, rules: list[EnrichmentRule]) -> None:
        self.rules = rules

    def enrich(self, df: DataFrame) -> DataFrame:
        for rule in self.rules:
            df = rule.apply(df)
        return df
