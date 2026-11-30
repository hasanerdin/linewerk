import pytest
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

from linewerk.quality.id_mapping import IdCompleteness, id_completeness

SCHEMA = StructType(
    [StructField("Id", IntegerType()), StructField("L0_S0_F0", DoubleType())]
)


def _df(spark, ids):
    return spark.createDataFrame([(i, 0.5) for i in ids], SCHEMA)


def test_counts_duplicates_and_one_sided_ids(spark):
    result = id_completeness(
        _df(spark, [1, 2, 3, 4, 5, 5]), _df(spark, [1, 2, 3, 6, 7])
    )
    assert result == IdCompleteness(
        n_numeric=6,
        n_date=5,
        null_numeric=0,
        null_date=0,
        dup_numeric=1,
        dup_date=0,
        only_numeric=2,
        only_date=2,
        sample_only_numeric=(4, 5),
        sample_only_date=(6, 7),
    )


def test_null_id_is_counted_but_not_one_sided(spark):
    result = id_completeness(_df(spark, [1, 2, None]), _df(spark, [1, 2]))
    assert result.n_numeric == 3
    assert result.null_numeric == 1
    assert result.null_date == 0
    assert result.dup_numeric == 0
    assert result.only_numeric == 0
    assert result.only_date == 0
    assert result.sample_only_numeric == ()


def test_sample_size_limits_samples(spark):
    result = id_completeness(
        _df(spark, [1, 2, 3, 4, 5]), _df(spark, [1, 6, 7]), sample_size=1
    )
    assert result.only_numeric == 4
    assert result.only_date == 2
    assert result.sample_only_numeric == (2,)
    assert result.sample_only_date == (6,)


def test_missing_id_column_raises(spark):
    no_id = spark.createDataFrame([(0.5,)], "L0_S0_F0 double")
    with pytest.raises(ValueError, match="'Id'.*numeric"):
        id_completeness(no_id, _df(spark, [1]))
    with pytest.raises(ValueError, match="'Id'.*date"):
        id_completeness(_df(spark, [1]), no_id)


def test_empty_dataframe_raises(spark):
    with pytest.raises(ValueError, match="numeric DataFrame is empty"):
        id_completeness(_df(spark, []), _df(spark, [1]))
    with pytest.raises(ValueError, match="date DataFrame is empty"):
        id_completeness(_df(spark, [1]), _df(spark, []))
