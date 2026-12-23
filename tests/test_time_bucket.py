from itertools import pairwise

import pytest
from pyspark.sql import functions as F

from linewerk.quality.checks import MAX_EXPECTED_TS
from linewerk.transforms.time_bucket import (
    TICKS_PER_WEEK,
    WEEK_BOUNDARY,
    week_id,
    week_rows,
)


def _week_ids(spark, ticks):
    df = spark.createDataFrame([(t,) for t in ticks], "ts long")
    return [
        row.week_id
        for row in df.select(week_id(F.col("ts")).alias("week_id")).collect()
    ]


def test_week_changes_at_the_boundary_tick(spark):
    b, w = WEEK_BOUNDARY, TICKS_PER_WEEK
    ticks = [0, b - 1, b, b + w - 1, b + w]

    assert _week_ids(spark, ticks) == [0, 0, 1, 1, 2]


def test_last_tick_of_the_data_is_in_week_102(spark):
    assert _week_ids(spark, [171849]) == [102]


def test_week_id_is_int_like_the_other_silver_keys(spark):
    df = spark.createDataFrame([(5,)], "ts long")

    assert dict(df.select(week_id(F.col("ts")).alias("w")).dtypes)["w"] == "int"


def test_negative_ticks_round_down_and_null_stays_null(spark):
    # -620 is a boundary (-620 mod 1680 = 1060); -621 belongs to the week before.
    assert _week_ids(spark, [-620, -621, None]) == [0, -1, None]


def test_week_rows_cover_the_known_range_in_103_weeks():
    rows = week_rows(0, MAX_EXPECTED_TS)

    assert len(rows) == 103
    assert [w for w, _, _ in rows] == list(range(103))
    assert rows[0] == (0, -620, WEEK_BOUNDARY)
    assert rows[0][1] <= 0 and MAX_EXPECTED_TS < rows[-1][2]


def test_week_rows_have_no_gaps_or_overlaps():
    rows = week_rows(0, MAX_EXPECTED_TS)

    assert all(end - start == TICKS_PER_WEEK for _, start, end in rows)
    # Half-open intervals: each week starts exactly where the one before ends.
    assert all(prev[2] == nxt[1] for prev, nxt in pairwise(rows))


def test_week_id_agrees_with_week_rows_at_first_and_last_tick(spark):
    rows = week_rows(0, MAX_EXPECTED_TS)
    ticks = [t for _, start, end in rows for t in (start, end - 1)]

    expected = [w for w, _, _ in rows for _ in range(2)]
    assert _week_ids(spark, ticks) == expected


def test_week_rows_rejects_a_reversed_range():
    with pytest.raises(ValueError):
        week_rows(10, 9)
