from linewerk.jobs import batch_gold
from linewerk.jobs.batch_gold import build_dim_time_bucket, write_unique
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


def test_dim_time_bucket_is_written_with_its_constraints(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(batch_gold, "GOLD_DIR", tmp_path)

    assert build_dim_time_bucket(spark)
    df = spark.read.format("delta").load(str(tmp_path / "dim_time_bucket"))
    assert df.dtypes == [
        ("week_id", "int"),
        ("start_ts", "bigint"),
        ("end_ts", "bigint"),
    ]
    assert df.count() == 103
    properties = spark.sql(
        f"DESCRIBE DETAIL delta.`{tmp_path / 'dim_time_bucket'}`"
    ).first()["properties"]
    assert properties["delta.constraints.end_after_start"].replace(" ", "") == (
        "end_ts>start_ts"
    )
