import pytest
from pyspark.sql import functions as F

from linewerk.jobs.batch_silver import (
    bronze_inputs_ok,
    corrupt_record_count,
    duplicate_feature_numbers,
    duplicate_id_count,
    stations_on_several_lines,
)
from linewerk.quality.checks import CONSTRAINTS, ensure_constraints
from linewerk.quality.writes import overwrite_checked, unusable_input

MEASUREMENT_SCHEMA = (
    "part_id int, line int, station int, feature int, value double, ts long"
)


def _measurements(spark, value):
    return spark.createDataFrame([(1, 0, 0, 0, value, 100)], MEASUREMENT_SCHEMA)


def _read(spark, path):
    return spark.read.format("delta").load(str(path))


def test_nan_is_rejected_on_the_first_build(spark, tmp_path, capsys):
    target = tmp_path / "train_measurements"

    ok = overwrite_checked(
        spark, _measurements(spark, float("nan")), target, CONSTRAINTS["measurements"]
    )

    assert not ok
    assert "value_finite" in capsys.readouterr().out
    # The table ensure_constraints created stays, empty.
    assert _read(spark, target).count() == 0


def test_nan_is_rejected_on_an_overwrite_and_the_old_version_stays(spark, tmp_path):
    target = tmp_path / "train_measurements"
    rules = CONSTRAINTS["measurements"]
    assert overwrite_checked(spark, _measurements(spark, 0.5), target, rules)

    ok = overwrite_checked(spark, _measurements(spark, float("nan")), target, rules)

    assert not ok
    assert [r["value"] for r in _read(spark, target).collect()] == [0.5]
    # The failed overwrite added no commit and no constraint.
    assert (
        ensure_constraints(spark, target, _measurements(spark, 0.5).schema, rules) == []
    )


def test_station_visits_left_empty_by_a_failed_first_build_is_unusable(spark, tmp_path):
    target = tmp_path / "train_station_visits"
    bad = spark.createDataFrame(
        [(1, 0, 100, 99)], "part_id int, station int, first_ts long, last_ts long"
    )
    assert not overwrite_checked(spark, bad, target, CONSTRAINTS["station_visits"])

    assert target.exists()  # so exists() alone would let parts run
    assert "empty" in unusable_input(spark, target)
    assert "missing" in unusable_input(spark, tmp_path / "nope")

    good = spark.createDataFrame(
        [(1, 0, 100, 100)], "part_id int, station int, first_ts long, last_ts long"
    )
    assert overwrite_checked(spark, good, target, CONSTRAINTS["station_visits"])
    assert unusable_input(spark, target) is None


def test_overwrite_checked_writes_valid_rows(spark, tmp_path):
    target = tmp_path / "train_parts"
    parts = spark.createDataFrame(
        [(1, 0, [0, 24]), (2, None, None)],
        "part_id int, response int, flow_path array<int>",
    )

    assert overwrite_checked(spark, parts, target, CONSTRAINTS["parts"])
    assert _read(spark, target).count() == 2


def test_duplicate_feature_numbers():
    columns = ["Id", "L0_S0_F0", "L0_S0_F2", "L1_S24_F2", "L3_S29_F0", "Response"]

    assert duplicate_feature_numbers(columns) == [0, 2]
    assert duplicate_feature_numbers(["Id", "L0_S0_F0", "L0_S0_F2"]) == []


def test_stations_on_several_lines_clean_header():
    columns = [
        "Id",
        "L0_S0_F0",
        "L0_S0_D1",
        "L1_S24_F2",
        "L3_S29_D3",
        "Response",
        "_corrupt_record",
    ]

    assert stations_on_several_lines(columns) == {}


def test_stations_on_several_lines_finds_a_station_on_two_lines():
    columns = ["Id", "L0_S0_F0", "L3_S29_F2", "L2_S29_D3", "_corrupt_record"]

    assert stations_on_several_lines(columns) == {29: [2, 3]}


def _bronze(spark, rows):
    return spark.createDataFrame(
        rows, "Id int, L0_S0_F0 double, _corrupt_record string"
    )


def test_corrupt_record_and_duplicate_id_counts(spark):
    bronze = _bronze(
        spark,
        [
            (1, 0.1, None),
            (2, None, "2,x"),
            (2, 0.3, None),
            (3, 0.4, None),
            (3, 0.5, None),
        ],
    )

    assert corrupt_record_count(bronze) == 1
    assert duplicate_id_count(bronze) == 2


@pytest.mark.parametrize(
    "rows, columns",
    [
        ([(1, 0.1, "1,x")], None),  # corrupt record
        ([(1, 0.1, None), (1, 0.2, None)], None),  # duplicate Id
        ([(1, 0.1, None)], "L1_S24_F0"),  # feature number 0 twice
    ],
)
def test_bronze_inputs_ok_fails_and_writes_nothing(
    spark, tmp_path, capsys, rows, columns
):
    target = tmp_path / "train_measurements"
    bronze = _bronze(spark, rows)
    if columns is not None:
        bronze = bronze.withColumn(columns, F.lit(1.0))
    tables = {"train_numeric": bronze}

    assert not bronze_inputs_ok(target, tables, tables, tables, tables)
    assert "Nothing was written" in capsys.readouterr().out
    assert not target.exists()


def test_bronze_inputs_ok_passes_clean_input(spark, tmp_path):
    tables = {"train_numeric": _bronze(spark, [(1, 0.1, None), (2, None, None)])}

    assert bronze_inputs_ok(tmp_path / "t", tables, tables, tables, tables)


def test_bronze_inputs_ok_fails_on_a_station_on_two_lines(spark, tmp_path, capsys):
    target = tmp_path / "train_measurements"
    numeric = _bronze(spark, [(1, 0.1, None)])  # L0_S0_F0
    date = spark.createDataFrame(
        [(1, 5.0, None)], "Id int, L1_S0_D1 double, _corrupt_record string"
    )

    ok = bronze_inputs_ok(
        target, {}, {}, {}, {"train_numeric": numeric, "train_date": date}
    )

    out = capsys.readouterr().out
    assert not ok
    assert "train_numeric + train_date" in out
    assert "{0: [0, 1]}" in out
    assert "Nothing was written" in out
    assert not target.exists()
