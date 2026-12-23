from delta.tables import DeltaTable

from linewerk.quality.checks import (
    CONSTRAINTS,
    WARNINGS,
    count_matches,
    duplicate_key_count,
    ensure_constraints,
)

MEASUREMENT_SCHEMA = (
    "part_id int, line int, station int, feature int, value double, ts long"
)


def _violations(df, rules):
    """Rows a Delta CHECK would reject: the rule is false or null."""
    return count_matches(
        df, {name: f"NOT coalesce({rule}, false)" for name, rule in rules.items()}
    )


def test_count_matches_parts_warnings(spark):
    parts = spark.createDataFrame(
        [
            (1, 0, [0, 24, 29]),  # ascending
            (2, 1, [24, 0]),  # S24 before S0: counted
            (3, 0, [29]),  # single station
            (4, 0, None),  # no visit: null, must not count
            (5, None, [30, 2, 40]),  # counted
        ],
        "part_id int, response int, flow_path array<int>",
    )

    assert count_matches(parts, WARNINGS["parts"]) == {"flow_path_not_ascending": 2}


def test_count_matches_station_visits_warnings(spark):
    visits = spark.createDataFrame(
        [
            (1, 0, 100, 100),  # equal times
            (1, 30, 200, 205),  # S30, different times: counted
            (2, 24, 300, 314),  # S24, known exception: not counted
            (2, 25, 400, 419),  # S25, known exception: not counted
        ],
        "part_id int, station int, first_ts long, last_ts long",
    )

    assert count_matches(visits, WARNINGS["station_visits"]) == {"d_values_differ": 1}


def test_count_matches_several_rules_and_nulls(spark):
    measurements = spark.createDataFrame(
        [(171_849,), (171_850,), (200_000,), (0,), (None,)],
        "ts long",
    )
    rules = {
        **WARNINGS["measurements"],
        "ts_zero": "ts = 0",
        "never": "ts < 0",
    }

    assert count_matches(measurements, rules) == {
        "ts_after_known_range": 2,  # 171_849 itself is inside the range
        "ts_zero": 1,
        "never": 0,
    }


def test_count_matches_no_rules(spark):
    df = spark.createDataFrame([(1,)], "x int")

    assert count_matches(df, {}) == {}


def test_measurement_constraints(spark):
    measurements = spark.createDataFrame(
        [
            (1, 0, 0, 0, 0.5, 100),  # valid
            (None, 0, 0, 0, 0.5, 100),  # null key
            (2, 0, 0, 0, float("nan"), 100),
            (3, 0, 0, 0, float("-inf"), 100),
            (4, 0, 0, 0, None, 100),  # null value
            (5, 0, 0, 0, 0.5, -1),
            (6, 0, 0, 0, 0.5, None),  # no station time
        ],
        "part_id int, line int, station int, feature int, value double, ts long",
    )

    assert _violations(measurements, CONSTRAINTS["measurements"]) == {
        "part_id_not_null": 1,
        "line_not_null": 0,
        "station_not_null": 0,
        "feature_not_null": 0,
        "value_finite": 3,
        "ts_not_negative": 2,
    }


def test_station_visit_and_part_constraints(spark):
    visits = spark.createDataFrame(
        [
            (1, 0, 100, 100),
            (1, 24, 100, 99),
            (2, 0, -5, 10),
            (None, 0, 100, 100),  # null key
            (3, None, 100, 100),  # null key
        ],
        "part_id int, station int, first_ts long, last_ts long",
    )
    parts = spark.createDataFrame(
        [(1, 0), (2, 1), (3, None), (4, 2), (None, 0)], "part_id int, response int"
    )

    assert _violations(visits, CONSTRAINTS["station_visits"]) == {
        "part_id_not_null": 1,
        "station_not_null": 1,
        "first_ts_not_negative": 1,
        "last_ts_not_before_first": 1,
    }
    assert _violations(parts, CONSTRAINTS["parts"]) == {
        "part_id_not_null": 1,
        "response_is_label": 1,
    }


def _stored_constraints(spark, path):
    properties = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
    return {k: v for k, v in properties.items() if k.startswith("delta.constraints.")}


def test_ensure_constraints_creates_a_missing_table_empty(spark, tmp_path):
    path = tmp_path / "measurements"
    schema = spark.createDataFrame([], MEASUREMENT_SCHEMA).schema

    added = ensure_constraints(spark, path, schema, CONSTRAINTS["measurements"])

    assert added == list(CONSTRAINTS["measurements"])
    table = spark.read.format("delta").load(str(path))
    assert table.count() == 0
    assert table.schema.names == schema.names
    assert set(_stored_constraints(spark, path)) == {
        f"delta.constraints.{name}" for name in CONSTRAINTS["measurements"]
    }


def test_ensure_constraints_second_call_adds_nothing(spark, tmp_path):
    path = tmp_path / "measurements"
    schema = spark.createDataFrame([], MEASUREMENT_SCHEMA).schema
    ensure_constraints(spark, path, schema, CONSTRAINTS["measurements"])
    version = DeltaTable.forPath(spark, str(path)).history(1).first()["version"]

    # Delta stores the expressions re-spaced; that must not count as a change.
    assert ensure_constraints(spark, path, schema, CONSTRAINTS["measurements"]) == []
    assert DeltaTable.forPath(spark, str(path)).history(1).first()["version"] == version


def test_ensure_constraints_replaces_a_changed_expression(spark, tmp_path):
    path = tmp_path / "t"
    df = spark.createDataFrame([(5,)], "ts long")
    ensure_constraints(
        spark, path, df.schema, {"ts_floor": "ts >= 0", "keep": "ts < 10"}
    )
    df.write.format("delta").mode("overwrite").save(str(path))

    added = ensure_constraints(
        spark, path, df.schema, {"ts_floor": "ts >= 1", "keep": "ts < 10"}
    )

    assert added == ["ts_floor"]
    stored = _stored_constraints(spark, path)
    assert "".join(stored["delta.constraints.ts_floor"].split()) == "ts>=1"
    assert spark.read.format("delta").load(str(path)).count() == 1


def test_duplicate_key_count_counts_keys_not_rows(spark):
    df = spark.createDataFrame(
        [(1, 0), (1, 0), (1, 0), (1, 24), (2, 0), (2, 0)], "part_id int, station int"
    )

    # (1, 0) three times and (2, 0) twice: two duplicate keys.
    assert duplicate_key_count(df, ["part_id", "station"]) == 2
    assert duplicate_key_count(df, ["part_id"]) == 2
    assert duplicate_key_count(df.distinct(), ["part_id", "station"]) == 0
