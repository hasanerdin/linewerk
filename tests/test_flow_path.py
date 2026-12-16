from linewerk.transforms.flow_path import flow_paths

# (part_id, station, first_ts, last_ts)
VISITS = [
    # Part 1: rows out of order. Visit order by first_ts is S0 -> S5 -> S24.
    (1, 24, 300, 310),
    (1, 0, 100, 110),
    (1, 5, 200, 210),
    # Part 2: entered S7 and S3 in the same tick; the tie goes to S3.
    (2, 7, 50, 60),
    (2, 3, 50, 55),
    (2, 12, 80, 90),
    # Part 3: a single station.
    (3, 29, 400, 400),
    # Part 4: station number runs backwards in time (S8 before S2). Sorting by
    # station alone would give [2, 8].
    (4, 2, 900, 910),
    (4, 8, 500, 510),
]

# (part_id, flow_path), written by hand from the rows above.
EXPECTED = [
    (1, [0, 5, 24]),
    (2, [3, 7, 12]),
    (3, [29]),
    (4, [8, 2]),
]


def test_flow_paths_orders_stations_by_first_ts(spark):
    visits = spark.createDataFrame(
        VISITS, "part_id int, station int, first_ts long, last_ts long"
    )

    result = flow_paths(visits)

    assert result.dtypes == [("part_id", "int"), ("flow_path", "array<int>")]
    assert [tuple(row) for row in result.orderBy("part_id").collect()] == EXPECTED
