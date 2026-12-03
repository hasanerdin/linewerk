"""Station entry times from the wide bronze date table, joined to measurements."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS
from linewerk.transforms.date_columns import d_columns_by_station, row_min_max

TICKS_PER_UNIT = 100  # the raw timestamps have a resolution of 0.01


def to_ticks(t: Column) -> Column:
    """Convert a raw time (double, 0.01 steps) to whole ticks (long)."""
    return F.round(t * TICKS_PER_UNIT).cast(LongType())


def station_entry_ticks(date_df: DataFrame) -> DataFrame:
    """Return (part_id, station, ts), one row per station a part visited.

    ts is the earliest D value of the station (DEC-015), in ticks of 0.01.
    """
    source_columns = [c for c in date_df.columns if c not in BRONZE_METADATA_COLUMNS]

    # One column per station, named by its number: "0", "1", ... "51".
    # Station numbers are unique across lines, so the line is not needed.
    entry_columns = {}
    for (_, station), columns in d_columns_by_station(source_columns).items():
        entry_time, _ = row_min_max(columns)
        entry_columns[str(station)] = to_ticks(entry_time)

    wide = date_df.select(
        F.col("Id").alias("part_id"),
        *[entry.alias(name) for name, entry in entry_columns.items()],
    )
    long_df = wide.unpivot(
        ids="part_id",
        values=list(entry_columns),
        variableColumnName="station",
        valueColumnName="ts",
    ).where(F.col("ts").isNotNull())

    # unpivot gives the column names as strings; measurements has station as int.
    return long_df.select("part_id", F.col("station").cast("int"), "ts")


def add_timestamps(measurements: DataFrame, station_ticks: DataFrame) -> DataFrame:
    """Append ts to every measurement, matched on part and station."""
    # Left join: a measurement without a station time gets a null ts, it is not lost.
    # Nothing here rejects those nulls; that is the job of the silver key checks.
    return measurements.join(
        station_ticks, on=["part_id", "station"], how="left"
    ).select("part_id", "line", "station", "feature", "value", "ts")
