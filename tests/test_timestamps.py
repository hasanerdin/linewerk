from datetime import datetime

import pytest
from pyspark.sql import functions as F

from linewerk.ingest.bronze import bronze_schema
from linewerk.ingest.schema import build_schema
from linewerk.transforms.timestamps import (
    add_timestamps,
    station_entry_ticks,
    station_visits,
    to_ticks,
)

# Station 0 has one D column, station 24 has two, station 29 is never visited.
#
#   Id | L0_S0_D1 | L1_S24_D677 | L1_S24_D680 | L3_S29_D3316
#    1 |     1.15 |       20.50 |       20.25 |         null
#    2 |     0.00 |        null |        3.00 |         null
#    4 |     null |        null |        null |         null
DATE_COLUMNS = ["L0_S0_D1", "L1_S24_D677", "L1_S24_D680", "L3_S29_D3316"]
DATE_ROWS = [
    (1, 1.15, 20.50, 20.25, None),
    (2, 0.0, None, 3.0, None),
    (4, None, None, None, None),
]

# (part_id, station, ts), sorted by part_id, station.
EXPECTED_TICKS = [
    (1, 0, 115),
    (1, 24, 2025),
    (2, 0, 0),
    (2, 24, 300),
]

# (part_id, station, first_ts, last_ts), written by hand from DATE_ROWS.
# Part 1 at S24: first and last differ (20.25 and 20.50). Part 4 has no visit.
EXPECTED_VISITS = [
    (1, 0, 115, 115),
    (1, 24, 2025, 2050),
    (2, 0, 0, 0),
    (2, 24, 300, 300),
]


@pytest.fixture
def date_df(spark):
    """A bronze date table, including the bronze metadata columns."""
    schema = (
        bronze_schema(build_schema(["Id", *DATE_COLUMNS]))
        .add("_source_file", "string")
        .add("_ingested_at", "timestamp")
    )
    metadata = (None, "train_date.csv", datetime(2026, 12, 2))
    return spark.createDataFrame([row + metadata for row in DATE_ROWS], schema)


def _rows(df, *order_by):
    return [tuple(row) for row in df.orderBy(*order_by).collect()]


def test_to_ticks_corrects_float_error_in_both_directions(spark):
    # In floating point 1.15 * 100 is just below 115 and 1.1 * 100 just above 110.
    df = spark.createDataFrame([(1.15,), (1.1,)], "t double")

    assert _rows(df.select(to_ticks(F.col("t")).alias("ts")), "ts") == [(110,), (115,)]


def test_station_entry_ticks(date_df):
    result = station_entry_ticks(date_df)

    assert result.dtypes == [("part_id", "int"), ("station", "int"), ("ts", "bigint")]
    assert _rows(result, "part_id", "station") == EXPECTED_TICKS


def test_station_visits(date_df):
    result = station_visits(date_df)

    assert result.dtypes == [
        ("part_id", "int"),
        ("station", "int"),
        ("first_ts", "bigint"),
        ("last_ts", "bigint"),
    ]
    assert _rows(result, "part_id", "station") == EXPECTED_VISITS


def test_add_timestamps_matches_on_part_and_station(spark):
    measurements = spark.createDataFrame(
        [(1, 0, 0, 0, 0.1), (1, 0, 0, 2, 0.2), (1, 1, 24, 679, 0.3), (2, 0, 0, 0, 0.4)],
        "part_id int, line int, station int, feature int, value double",
    )
    station_ticks = spark.createDataFrame(
        [(1, 0, 10), (1, 24, 20), (2, 0, 30)], "part_id int, station int, ts long"
    )

    result = add_timestamps(measurements, station_ticks)

    assert _rows(result, "part_id", "feature") == [
        (1, 0, 0, 0, 0.1, 10),
        (1, 0, 0, 2, 0.2, 10),
        (1, 1, 24, 679, 0.3, 20),
        (2, 0, 0, 0, 0.4, 30),
    ]


def test_add_timestamps_keeps_measurements_without_a_timestamp(spark):
    measurements = spark.createDataFrame(
        [(1, 0, 0, 0, 0.1), (1, 1, 24, 679, 0.3)],
        "part_id int, line int, station int, feature int, value double",
    )
    station_ticks = spark.createDataFrame(
        [(1, 0, 10)], "part_id int, station int, ts long"
    )

    # A missing timestamp must show up as null, not as a silently lost row.
    assert _rows(add_timestamps(measurements, station_ticks), "feature") == [
        (1, 0, 0, 0, 0.1, 10),
        (1, 1, 24, 679, 0.3, None),
    ]
