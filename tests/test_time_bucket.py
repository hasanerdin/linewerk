from pyspark.sql import functions as F

from linewerk.transforms.time_bucket import TICKS_PER_WEEK, WEEK_BOUNDARY, week_id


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
