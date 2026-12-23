import pytest

from linewerk.transforms.dimensions import build_dim_part, feature_rows, station_rows


def test_station_with_only_d_columns_is_in_dim_station():
    columns = ["Id", "L0_S0_F0", "L0_S0_D1", "L3_S30_D3", "L1_S24_F2", "Response"]

    assert station_rows(columns) == [(0, 0), (24, 1), (30, 3)]


def test_station_rows_fails_on_a_station_on_two_lines():
    columns = ["Id", "L0_S0_F0", "L3_S29_F2", "L2_S29_D3"]

    with pytest.raises(ValueError, match="29"):
        station_rows(columns)


def test_dim_feature_ignores_d_columns_and_collapses_train_and_test():
    train = ["Id", "L0_S0_F0", "L0_S0_D1", "L1_S24_F2", "Response"]
    test = ["Id", "L0_S0_F0", "L0_S0_D1", "L1_S24_F2", "L3_S29_F4"]

    assert feature_rows(train + test) == [
        (0, "L0_S0_F0", 0),
        (2, "L1_S24_F2", 24),
        (4, "L3_S29_F4", 29),
    ]


def test_feature_rows_fails_on_a_number_with_two_names():
    columns = ["Id", "L0_S0_F2", "L1_S24_F2"]

    with pytest.raises(ValueError, match="L0_S0_F2"):
        feature_rows(columns)


def test_build_dim_part_keeps_a_null_response(spark):
    parts = spark.createDataFrame(
        [(1, 0, [0, 24]), (2, 1, [29]), (3, None, None)],
        "part_id int, response int, flow_path array<int>",
    )

    result = build_dim_part(parts)

    assert result.dtypes == [("part_id", "int"), ("response", "int")]
    assert sorted(tuple(r) for r in result.collect()) == [
        (1, 0),
        (2, 1),
        (3, None),
    ]
