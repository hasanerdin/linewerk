"""Wide bronze numeric table -> long measurements (one row per filled cell)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS
from linewerk.transforms.parsing import ColumnInfo, build_column_lookup


def unpivot_features(df: DataFrame, feature_columns: list[str]) -> DataFrame:
    """Return (part_id, column_name, value) with one row per non-null feature cell.

    A part without any measurement has no rows in the result.
    """
    return (
        df.unpivot(
            ids=F.col("Id").alias("part_id"),
            values=feature_columns,
            variableColumnName="column_name",
            valueColumnName="value",
        )
        # unpivot keeps null cells; ~81% of the numeric cells are empty.
        .where(F.col("value").isNotNull())
    )


def add_feature_info(
    long_df: DataFrame, lookup: list[tuple[str, ColumnInfo]]
) -> DataFrame:
    """Replace column_name by its parsed line, station and feature number."""
    lookup_df = long_df.sparkSession.createDataFrame(
        [(name, info.line, info.station, info.number) for name, info in lookup],
        "column_name string, line int, station int, feature int",
    )
    # Explicit broadcast: Spark has no size estimate for a DataFrame built from a
    # Python list, so it would not broadcast this ~1,000-row table by itself.
    # Left join: a column missing from the lookup gives null keys, not lost rows.
    # Nothing here rejects those nulls; that is the job of the silver key checks.
    return long_df.join(F.broadcast(lookup_df), on="column_name", how="left").select(
        "part_id", "line", "station", "feature", "value"
    )


def to_measurements(df: DataFrame) -> DataFrame:
    """Turn a bronze numeric table into (part_id, line, station, feature, value).

    Raises ValueError if df has a column that is not a feature, Id, Response or
    a bronze metadata column.
    """
    # Excluded by name, not by pattern, so an unexpected column still fails.
    source_columns = [c for c in df.columns if c not in BRONZE_METADATA_COLUMNS]
    lookup = build_column_lookup(source_columns)
    feature_columns = [name for name, _ in lookup]
    return add_feature_info(unpivot_features(df, feature_columns), lookup)
