from linewerk.transforms.parts import build_parts

VISITS_SCHEMA = "part_id int, station int, first_ts long, last_ts long"

# (part_id, station, first_ts, last_ts)
VISITS = [
    # Part 1: S24 entered before S0.
    (1, 0, 300, 310),
    (1, 24, 100, 150),
    # Part 2: a single station.
    (2, 29, 400, 400),
    # Part 3 has no visit. Part 9 is not in bronze and must not appear.
    (9, 0, 50, 50),
]


def _rows(df):
    return [tuple(row) for row in df.orderBy("part_id").collect()]


def test_build_parts_keeps_parts_without_a_visit(spark):
    numeric = spark.createDataFrame(
        [(1, 0.5, 0), (2, None, 1), (3, None, 0)],
        "Id int, L0_S0_F0 double, Response int",
    )
    visits = spark.createDataFrame(VISITS, VISITS_SCHEMA)

    result = build_parts(numeric, visits)

    assert result.dtypes == [
        ("part_id", "int"),
        ("response", "int"),
        ("flow_path", "array<int>"),
    ]
    assert _rows(result) == [
        (1, 0, [24, 0]),
        (2, 1, [29]),
        (3, 0, None),
    ]


def test_build_parts_without_response_column(spark):
    # The test split has no Response column.
    numeric = spark.createDataFrame([(1, 0.5), (3, None)], "Id int, L0_S0_F0 double")
    visits = spark.createDataFrame(VISITS, VISITS_SCHEMA)

    result = build_parts(numeric, visits)

    assert result.dtypes[1] == ("response", "int")
    assert _rows(result) == [
        (1, None, [24, 0]),
        (3, None, None),
    ]
