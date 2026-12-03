from datetime import datetime

import pytest

from linewerk.ingest.bronze import bronze_schema
from linewerk.ingest.schema import build_schema
from linewerk.transforms.parsing import ColumnInfo
from linewerk.transforms.unpivot import (
    add_feature_info,
    to_measurements,
    unpivot_features,
)

FEATURES = ["L0_S0_F0", "L0_S0_F2", "L1_S24_F679", "L3_S29_F3315"]

# Input: 3 parts x 4 features = 12 cells, 4 of them filled.
#
#   Id | L0_S0_F0 | L0_S0_F2 | L1_S24_F679 | L3_S29_F3315 | Response
#    1 |      0.1 |     null |        null |         -0.3 |        0
#    2 |     null |      0.0 |         0.5 |         null |        1
#    4 |     null |     null |        null |         null |        0
#
# 0.0 is a measurement, not a missing value. Part 4 was never measured, so it
# has no rows in the output.
WIDE_ROWS = [
    (1, 0.1, None, None, -0.3, 0),
    (2, None, 0.0, 0.5, None, 1),
    (4, None, None, None, None, 0),
]

# (part_id, line, station, feature, value), written by hand from the table above.
EXPECTED = [
    (1, 0, 0, 0, 0.1),
    (1, 3, 29, 3315, -0.3),
    (2, 0, 0, 2, 0.0),
    (2, 1, 24, 679, 0.5),
]


@pytest.fixture
def bronze_df(spark):
    """A bronze numeric table: features, Response and the bronze metadata columns."""
    schema = (
        bronze_schema(build_schema(["Id", *FEATURES, "Response"]))
        .add("_source_file", "string")
        .add("_ingested_at", "timestamp")
    )
    metadata = (None, "train_numeric.csv", datetime(2026, 12, 2))
    return spark.createDataFrame([row + metadata for row in WIDE_ROWS], schema)


def _rows(df, *order_by):
    return [tuple(row) for row in df.orderBy(*order_by).collect()]


def test_to_measurements_gives_one_row_per_filled_cell(bronze_df):
    result = to_measurements(bronze_df)

    assert result.dtypes == [
        ("part_id", "int"),
        ("line", "int"),
        ("station", "int"),
        ("feature", "int"),
        ("value", "double"),
    ]
    assert _rows(result, "part_id", "feature") == EXPECTED


def test_to_measurements_works_without_response(bronze_df):
    # test_numeric has no Response column.
    result = to_measurements(bronze_df.drop("Response"))

    assert _rows(result, "part_id", "feature") == EXPECTED


def test_to_measurements_fails_fast_on_unknown_column(bronze_df):
    with pytest.raises(ValueError, match="L0_S0_X1"):
        to_measurements(bronze_df.withColumnRenamed("L0_S0_F0", "L0_S0_X1"))


def test_unpivot_features_uses_only_the_given_columns(bronze_df):
    result = unpivot_features(bronze_df, ["L0_S0_F0", "L0_S0_F2"])

    assert result.columns == ["part_id", "column_name", "value"]
    assert _rows(result, "part_id", "column_name") == [
        (1, "L0_S0_F0", 0.1),
        (2, "L0_S0_F2", 0.0),
    ]


def test_add_feature_info_keeps_rows_missing_from_the_lookup(spark):
    long_df = spark.createDataFrame(
        [(1, "L1_S24_F679", 0.5), (1, "L3_S29_F3315", -0.3)],
        "part_id int, column_name string, value double",
    )
    lookup = [("L1_S24_F679", ColumnInfo(1, 24, "F", 679))]

    # A gap in the lookup must show up as nulls, not as silently lost rows.
    assert _rows(add_feature_info(long_df, lookup), "value") == [
        (1, None, None, None, -0.3),
        (1, 1, 24, 679, 0.5),
    ]
