"""One row per part: label and flow path."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from linewerk.transforms.flow_path import flow_paths


def build_parts(numeric_df: DataFrame, visits: DataFrame) -> DataFrame:
    """Return (part_id, response, flow_path), one row per part in numeric_df.

    visits is (part_id, station, first_ts, last_ts), as from station_visits.
    A part without any visit keeps its row, with a null flow_path. The test split
    has no Response column; there response is null.
    """
    if "Response" in numeric_df.columns:
        response = F.col("Response").cast(IntegerType())
    else:
        response = F.lit(None).cast(IntegerType())
    parts = numeric_df.select(F.col("Id").alias("part_id"), response.alias("response"))

    # Left join from the bronze parts: flow_paths only has parts with a visit.
    return parts.join(flow_paths(visits), on="part_id", how="left").select(
        "part_id", "response", "flow_path"
    )
