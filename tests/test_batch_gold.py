from linewerk.jobs.batch_gold import write_unique
from linewerk.quality.checks import CONSTRAINTS


def test_duplicate_key_stops_the_write(spark, tmp_path, capsys):
    target = tmp_path / "dim_station"
    df = spark.createDataFrame([(0, 0), (0, 1), (24, 1)], "station int, line int")

    ok = write_unique(spark, df, target, ["station"], CONSTRAINTS["dim_station"])

    assert not ok
    assert "1 duplicate (station) keys" in capsys.readouterr().out
    assert not target.exists()


def test_unique_key_is_written(spark, tmp_path):
    target = tmp_path / "dim_station"
    df = spark.createDataFrame([(0, 0), (24, 1)], "station int, line int")

    assert write_unique(spark, df, target, ["station"], CONSTRAINTS["dim_station"])
    rows = spark.read.format("delta").load(str(target)).orderBy("station").collect()
    assert [tuple(r) for r in rows] == [(0, 0), (24, 1)]
