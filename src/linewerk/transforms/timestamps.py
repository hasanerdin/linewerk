"""Station visit times from the wide bronze date table, joined to measurements."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS
from linewerk.transforms.date_columns import d_columns_by_station, row_min_max

TICKS_PER_UNIT = 100  # the raw timestamps have a resolution of 0.01


def to_ticks(t: Column) -> Column:
    """Convert a raw time (double, 0.01 steps) to whole ticks (long)."""
    return F.round(t * TICKS_PER_UNIT).cast(LongType())


def station_visits(date_df: DataFrame) -> DataFrame:
    """Return (part_id, station, first_ts, last_ts), one row per station a part visited.

    A station counts as visited if at least one of its D values is not null.
    first_ts / last_ts are the earliest / latest D value of the station, in ticks
    of 0.01 (DEC-015). Row-wise only: no groupBy, so no shuffle.
    """
    source_columns = [c for c in date_df.columns if c not in BRONZE_METADATA_COLUMNS]

    # Still wide: one struct column per station, named by its number: "0", ... "51".
    # Station numbers are unique across lines, so the line is not needed.
    visit_columns = {}
    for (_, station), columns in d_columns_by_station(source_columns).items():
        first, last = row_min_max(columns)
        visit_columns[str(station)] = F.struct(
            to_ticks(first).alias("first_ts"), to_ticks(last).alias("last_ts")
        )

    wide = date_df.select(
        F.col("Id").alias("part_id"),
        *[visit.alias(name) for name, visit in visit_columns.items()],
    )
    # Then long. least / greatest are null only if every D value is null, so a
    # null first_ts means "not visited" and last_ts is null with it.
    long_df = wide.unpivot(
        ids="part_id",
        values=list(visit_columns),
        variableColumnName="station",
        valueColumnName="visit",
    ).where(F.col("visit.first_ts").isNotNull())

    # unpivot gives the column names as strings; measurements has station as int.
    return long_df.select(
        "part_id",
        F.col("station").cast("int"),
        F.col("visit.first_ts").alias("first_ts"),
        F.col("visit.last_ts").alias("last_ts"),
    )


def station_entry_ticks(date_df: DataFrame) -> DataFrame:
    """Return (part_id, station, ts), one row per station a part visited.

    ts is the earliest D value of the station (DEC-015), in ticks of 0.01.
    """
    return station_visits(date_df).select(
        "part_id", "station", F.col("first_ts").alias("ts")
    )


def add_timestamps(measurements: DataFrame, station_ticks: DataFrame) -> DataFrame:
    """Append ts to every measurement, matched on part and station."""
    # Left join: a measurement without a station time gets a null ts, it is not lost.
    # Nothing here rejects those nulls; that is the job of the silver key checks.
    return measurements.join(
        station_ticks, on=["part_id", "station"], how="left"
    ).select("part_id", "line", "station", "feature", "value", "ts")
