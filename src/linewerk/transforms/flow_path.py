"""Station visits -> flow path (the ordered list of stations a part visits)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def flow_paths(visits: DataFrame) -> DataFrame:
    """Return (part_id, flow_path), one row per part with at least one visit.

    flow_path lists the stations by first_ts; ties are broken by station number.
    """
    return (
        visits.groupBy("part_id")
        # sort_array compares structs field by field, so the field order is the
        # sort key: first_ts first, station only as the tie-breaker.
        .agg(
            F.sort_array(F.collect_list(F.struct("first_ts", "station"))).alias(
                "ordered_visits"
            )
        )
        .select(
            "part_id", F.col("ordered_visits").getField("station").alias("flow_path")
        )
    )
