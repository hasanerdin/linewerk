import pytest

from linewerk.ingest.schema import build_schema
from linewerk.quality.time_unit import part_start_histogram

# The F column holds the smallest value of every row: it must be ignored.
COLUMNS = ["Id", "L0_S0_F0", "L0_S0_D1", "L0_S1_D5", "L3_S29_D10"]
SCHEMA = build_schema(COLUMNS)

ROWS = [
    (1, -9.0, 0.5, 2.3, None),  # start 0.5 -> bin 0
    (2, -9.0, None, 1.2, 3.0),  # start 1.2 -> bin 1
    (3, -9.0, None, None, None),  # no timestamp
    (4, -9.0, 4.0, None, 1.9),  # start 1.9 -> bin 1
    (5, -9.0, None, None, 3.7),  # start 3.7 -> bin 3 (bin 2 stays empty)
]


def test_part_start_histogram(spark):
    df = spark.createDataFrame(ROWS, schema=SCHEMA)

    histogram, no_timestamp_parts = part_start_histogram(df, 1.0)

    assert [tuple(r) for r in histogram.collect()] == [
        (0, 0.0, 1),
        (1, 1.0, 2),
        (3, 3.0, 1),
    ]
    assert [(f.name, f.dataType.simpleString()) for f in histogram.schema.fields] == [
        ("bin", "bigint"),
        ("bin_start", "double"),
        ("parts", "bigint"),
    ]
    assert no_timestamp_parts == 1


def test_values_on_bin_edges_stay_in_their_bin(spark):
    # 0.29 / 0.01 == 28.999999999999996 in floating point; a plain floor gives 28.
    df = spark.createDataFrame(
        [(1, 0.29), (2, 0.07)], schema=build_schema(["Id", "L0_S0_D1"])
    )

    histogram, _ = part_start_histogram(df, 0.01)

    assert [r.bin for r in histogram.collect()] == [7, 29]


@pytest.mark.parametrize("bin_width", [0.0, -0.01])
def test_non_positive_bin_width_raises(spark, bin_width):
    df = spark.createDataFrame(ROWS, schema=SCHEMA)

    with pytest.raises(ValueError, match="bin_width"):
        part_start_histogram(df, bin_width)


def test_no_d_columns_raises(spark):
    df = spark.createDataFrame([(1, 0.1)], schema=build_schema(["Id", "L0_S0_F0"]))

    with pytest.raises(ValueError, match="No D columns"):
        part_start_histogram(df, 1.0)


def test_empty_dataframe_raises(spark):
    df = spark.createDataFrame([], schema=SCHEMA)

    with pytest.raises(ValueError, match="empty"):
        part_start_histogram(df, 1.0)
