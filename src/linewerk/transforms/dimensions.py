"""Rows of the gold dimensions (DEC-027). Pure functions, no I/O.

station_rows and feature_rows work on column names only, as build_column_lookup
parses them. The caller removes the bronze metadata columns first; Id and
Response are skipped by build_column_lookup.
"""

from collections import defaultdict

from pyspark.sql import DataFrame

from linewerk.transforms.parsing import build_column_lookup


def station_rows(columns: list[str]) -> list[tuple[int, int]]:
    """Return (station, line), one row per station, sorted by station.

    Both F and D columns count, so a station with only D columns is kept.
    Raises ValueError if a station appears on more than one line (DEC-014).
    """
    lines: dict[int, set[int]] = defaultdict(set)
    for _, info in build_column_lookup(columns):
        lines[info.station].add(info.line)
    conflicts = {s: sorted(found) for s, found in lines.items() if len(found) > 1}
    if conflicts:
        raise ValueError(
            f"stations on more than one line (DEC-014), station: lines "
            f"{dict(sorted(conflicts.items()))}"
        )
    return [(station, found.pop()) for station, found in sorted(lines.items())]


def feature_rows(columns: list[str]) -> list[tuple[int, str, int]]:
    """Return (feature, feature_name, station), one row per feature, sorted.

    Only F columns are features; D columns are ignored. The same column in
    several tables (train and test) gives one row. Raises ValueError if a
    feature number belongs to more than one column name.
    """
    names: dict[int, set[str]] = defaultdict(set)
    stations: dict[int, int] = {}
    for name, info in build_column_lookup(columns):
        if info.kind != "F":
            continue
        names[info.number].add(name)
        stations[info.number] = info.station
    conflicts = {n: sorted(found) for n, found in names.items() if len(found) > 1}
    if conflicts:
        raise ValueError(
            f"feature numbers with more than one column name: "
            f"{dict(sorted(conflicts.items()))}"
        )
    # One name per number, and the name fixes the station.
    return [
        (number, found.pop(), stations[number])
        for number, found in sorted(names.items())
    ]


def build_dim_part(parts: DataFrame) -> DataFrame:
    """Return (part_id, response) from silver parts, one row per input row.

    A null response (the test split) is kept as null.
    """
    return parts.select("part_id", "response")
