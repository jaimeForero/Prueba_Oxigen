import hashlib
import json

import pytest

from nova_spark_core import (
    EnrichmentRule,
    IngestionEnricher,
    RowHashRule,
    SourceAuditRule,
)


def _expected_hash(values: list) -> str:
    """Reference implementation: SHA-256 of the compact JSON array of string values."""
    payload = json.dumps([None if v is None else str(v) for v in values], separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def test_row_hash_rule_is_exported_enrichment_rule():
    assert issubclass(RowHashRule, EnrichmentRule)


def test_adds_sha256_column_and_preserves_data(spark):
    df = spark.createDataFrame([(1, "order_100", 10.5)], ["id", "order_code", "amount"])

    result = RowHashRule(columns=["id", "order_code"]).apply(df)

    assert result.columns == ["id", "order_code", "amount", "_row_hash"]
    assert result.count() == 1
    row = result.collect()[0]
    assert row["_row_hash"] == _expected_hash([1, "order_100"])
    assert len(row["_row_hash"]) == 64


def test_hash_is_deterministic_across_rows_and_dataframes(spark):
    data = [(1, "A"), (1, "A"), (2, "B")]
    first = RowHashRule(columns=["id", "code"]).apply(spark.createDataFrame(data, ["id", "code"]))
    second = RowHashRule(columns=["id", "code"]).apply(spark.createDataFrame(data, ["id", "code"]))

    first_hashes = [r["_row_hash"] for r in first.orderBy("id").collect()]
    second_hashes = [r["_row_hash"] for r in second.orderBy("id").collect()]

    assert first_hashes == second_hashes
    assert first_hashes[0] == first_hashes[1]  # duplicated rows -> same hash
    assert first_hashes[0] != first_hashes[2]


def test_only_configured_columns_affect_the_hash(spark):
    df = spark.createDataFrame([(1, "A", "x"), (1, "A", "y")], ["id", "code", "ignored"])

    rows = RowHashRule(columns=["id", "code"]).apply(df).collect()

    assert rows[0]["_row_hash"] == rows[1]["_row_hash"]


def test_column_order_is_part_of_the_hash(spark):
    df = spark.createDataFrame([("A", "B")], ["c1", "c2"])

    forward = RowHashRule(columns=["c1", "c2"]).apply(df).collect()[0]["_row_hash"]
    reverse = RowHashRule(columns=["c2", "c1"]).apply(df).collect()[0]["_row_hash"]

    assert forward != reverse


@pytest.mark.parametrize(
    ("left", "right"),
    [
        (("a", None), (None, "a")),  # concat_ws would give "a" for both
        (("", "a"), (None, "a")),  # empty string vs NULL
        (("null", "a"), (None, "a")),  # literal "null" vs NULL
        (("a||", "b"), ("a", "||b")),  # separator inside values
    ],
)
def test_encoding_avoids_collisions(spark, left, right):
    df = spark.createDataFrame([left, right], "c1 string, c2 string")

    rows = RowHashRule(columns=["c1", "c2"]).apply(df).collect()

    assert rows[0]["_row_hash"] != rows[1]["_row_hash"]
    assert rows[0]["_row_hash"] == _expected_hash(list(left))
    assert rows[1]["_row_hash"] == _expected_hash(list(right))


def test_custom_output_column(spark):
    df = spark.createDataFrame([(1, "A")], ["id", "code"])

    result = RowHashRule(columns=["id"], output_column="_pk_hash").apply(df)

    assert "_pk_hash" in result.columns
    assert "_row_hash" not in result.columns


def test_missing_columns_raise_clear_error(spark):
    df = spark.createDataFrame([(1, "A")], ["id", "code"])

    with pytest.raises(ValueError, match="not_there"):
        RowHashRule(columns=["id", "not_there"]).apply(df)


def test_empty_column_list_is_rejected():
    with pytest.raises(ValueError, match="at least one column"):
        RowHashRule(columns=[])


def test_composes_with_existing_rules_in_enricher(spark):
    df = spark.createDataFrame([(1, "order_100")], ["id", "order_code"])
    enricher = IngestionEnricher(
        rules=[
            SourceAuditRule(source_system="checkout_api"),
            RowHashRule(columns=["id", "order_code"]),
        ]
    )

    row = enricher.enrich(df).collect()[0]

    assert row["_source_system"] == "checkout_api"
    assert row["_ingested_at"] is not None
    # Audit columns are not part of the hash, so it is stable across ingestions.
    assert row["_row_hash"] == _expected_hash([1, "order_100"])
