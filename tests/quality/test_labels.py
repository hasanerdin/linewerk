import pytest

from linewerk.ingest.schema import build_schema
from linewerk.quality.labels import failure_rates

COLUMNS = ["Id", "L0_S0_F0", "L1_S24_F1", "L3_S29_F2", "Response"]
SCHEMA = build_schema(COLUMNS)

ROWS = [
    (1, 0.1, None, 0.3, 0),
    (2, None, 0.2, 0.5, 1),
    (3, 0.4, None, None, 1),
    (4, None, None, 0.7, 0),
    (5, None, None, None, 0),
]


def test_failure_rates(spark):
    df = spark.createDataFrame(ROWS, schema=SCHEMA)

    rates, no_feature_parts = failure_rates(df)
    rows = rates.collect()

    assert [r.scope for r in rows] == ["ALL", "L0", "L1", "L3"]  # no L2
    by_scope = {r.scope: r for r in rows}
    expected = {
        "ALL": (5, 2, 0.4),
        "L0": (2, 1, 0.5),
        "L1": (1, 1, 1.0),
        "L3": (3, 1, 1 / 3),
    }
    for scope, (parts, failures, rate) in expected.items():
        r = by_scope[scope]
        assert (r.parts, r.failures) == (parts, failures), scope
        assert r.failure_rate == pytest.approx(rate), scope
    assert no_feature_parts == 1


def test_missing_response_raises(spark):
    columns = COLUMNS[:-1]
    df = spark.createDataFrame([r[:-1] for r in ROWS], schema=build_schema(columns))

    with pytest.raises(ValueError, match="Response"):
        failure_rates(df)


def test_empty_dataframe_raises(spark):
    df = spark.createDataFrame([], schema=SCHEMA)

    with pytest.raises(ValueError, match="empty"):
        failure_rates(df)


def test_null_response_raises(spark):
    rows = ROWS[:-1] + [(5, None, None, None, None)]
    df = spark.createDataFrame(rows, schema=SCHEMA)

    with pytest.raises(ValueError, match="null Response"):
        failure_rates(df)
