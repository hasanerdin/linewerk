"""Helpers for the D (timestamp) columns, shared by quality/ and transforms/."""

from collections import defaultdict

from pyspark.sql import Column
from pyspark.sql import functions as F

from linewerk.transforms.parsing import build_column_lookup


def row_min_max(columns: list[str]) -> tuple[Column, Column]:
    """Smallest / largest non-null value across the columns, within one row.

    least / greatest skip nulls and return null only if every input is null.
    They need at least two arguments, so a one-column station uses the column
    itself for both.
    """
    if len(columns) == 1:
        col = F.col(columns[0])
        return col, col
    cols = [F.col(c) for c in columns]
    return F.least(*cols), F.greatest(*cols)


def d_columns_by_station(columns: list[str]) -> dict[tuple[int, int], list[str]]:
    """(line, station) -> D column names. Raises ValueError if there are none."""
    d_columns: dict[tuple[int, int], list[str]] = defaultdict(list)
    for name, info in build_column_lookup(columns):
        if info.kind == "D":
            d_columns[(info.line, info.station)].append(name)
    if not d_columns:
        raise ValueError("No D columns among the given columns")

    return dict(d_columns)
