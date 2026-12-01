"""Id completeness between the numeric and date files, checked before joining them.

A part missing on one side would make the numeric <-> date join (W2S2) lose rows
silently, so id_completeness counts nulls, duplicates and one-sided Ids per side.
It works on any two DataFrames with an Id column (train or test alike).
"""

from contextlib import ExitStack
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ID = "Id"


@dataclass(frozen=True)
class IdCompleteness:
    n_numeric: int
    n_date: int
    null_numeric: int
    null_date: int
    dup_numeric: int
    dup_date: int
    only_numeric: int
    only_date: int
    sample_only_numeric: tuple[int, ...]
    sample_only_date: tuple[int, ...]


def id_completeness(
    numeric_df: DataFrame, date_df: DataFrame, sample_size: int = 10
) -> IdCompleteness:
    """Compare the Id sets of the numeric and date DataFrames.

    Rows and nulls are counted per side; dup_* is the number of distinct Ids
    that appear more than once on that side. only_* compare distinct non-null
    Ids (left anti-join in both directions), with up to sample_size example Ids
    each, sorted ascending. Only the Id column is read, and nothing larger than
    the counts and the limited samples is collected to the driver.

    Raises ValueError if either DataFrame has no Id column or no rows.
    """
    # Both Id-only DataFrames are cached (see _ids) and read by several jobs;
    # the ExitStack unpersists them on every exit, including when the date
    # side fails validation after the numeric side was already cached.
    with ExitStack() as cached:
        numeric_ids = _ids(numeric_df, "numeric")
        cached.callback(numeric_ids.unpersist)
        date_ids = _ids(date_df, "date")
        cached.callback(date_ids.unpersist)

        n_numeric, null_numeric, dup_numeric = _side_counts(numeric_ids)
        n_date, null_date, dup_date = _side_counts(date_ids)

        numeric_distinct = numeric_ids.where(F.col(ID).isNotNull()).distinct()
        date_distinct = date_ids.where(F.col(ID).isNotNull()).distinct()
        only_numeric, sample_only_numeric = _one_sided(
            numeric_distinct, date_distinct, sample_size
        )
        only_date, sample_only_date = _one_sided(
            date_distinct, numeric_distinct, sample_size
        )

    return IdCompleteness(
        n_numeric=n_numeric,
        n_date=n_date,
        null_numeric=null_numeric,
        null_date=null_date,
        dup_numeric=dup_numeric,
        dup_date=dup_date,
        only_numeric=only_numeric,
        only_date=only_date,
        sample_only_numeric=sample_only_numeric,
        sample_only_date=sample_only_date,
    )


def _ids(df: DataFrame, side: str) -> DataFrame:
    """The Id column alone, cached; ValueError if it is missing or df has no rows.

    The caller owns the cache and must unpersist the result. On the empty-df
    error the cache is released here, since the caller never gets the handle.
    """
    if ID not in df.columns:
        raise ValueError(f"No {ID!r} column in the {side} DataFrame")
    ids = df.select(ID).cache()
    if ids.isEmpty():
        ids.unpersist()
        raise ValueError(f"The {side} DataFrame is empty")
    return ids


def _side_counts(ids: DataFrame) -> tuple[int, int, int]:
    """(rows, null Ids, distinct non-null Ids appearing more than once)."""
    n_rows, n_null = ids.agg(
        F.count(F.lit(1)), F.count(F.when(F.col(ID).isNull(), 1))
    ).first()
    n_dup = (
        ids.where(F.col(ID).isNotNull())
        .groupBy(ID)
        .count()
        .where(F.col("count") > 1)
        .count()
    )
    return n_rows, n_null, n_dup


def _one_sided(
    left: DataFrame, right: DataFrame, sample_size: int
) -> tuple[int, tuple[int, ...]]:
    """Count of distinct Ids in left but not in right, plus a sorted sample."""
    only = left.join(right, on=ID, how="left_anti")
    n_only = only.count()
    # orderBy + limit is a top-k: only sample_size rows reach the driver.
    sample = tuple(row[ID] for row in only.orderBy(ID).limit(sample_size).collect())
    return n_only, sample
