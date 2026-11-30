"""Failure rates (Response = 1) overall and per production line.

One aggregation pass over the numeric file; only the single aggregated row is
collected to the driver.
"""

from collections import defaultdict
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from linewerk.transforms.parsing import build_column_lookup

RESPONSE = "Response"

RATES_SCHEMA = StructType(
    [
        StructField("scope", StringType(), nullable=False),
        StructField("parts", LongType(), nullable=False),
        StructField("failures", LongType(), nullable=False),
        StructField("failure_rate", DoubleType(), nullable=True),
    ]
)


def _count_if(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0)).cast("long")


def failure_rates(df: DataFrame) -> tuple[DataFrame, int]:
    """Failure rate over all labelled parts and per line.

    Input: train_numeric read with the explicit schema (Id, L<l>_S<s>_F<n>
    doubles where null = not measured, Response 0/1).

    Returns (rates, no_feature_parts):
      rates: one row per scope, "ALL" first, then "L0", "L1", ... in line order,
        with columns scope, parts, failures, failure_rate (= failures / parts,
        unrounded; null if a line has feature columns but no visiting parts).
      no_feature_parts: parts where every feature column is null.

    A part visited line L if at least one of its L-features is non-null.
    "ALL" counts every labelled part, including the no-feature parts.
    Only lines with at least one feature column in the input appear.

    The per-line rows overlap: a part that visited several lines is counted in
    each of them. Do NOT sum parts or failures across lines; use the "ALL" row
    for totals.

    Raises ValueError if Response is missing (e.g. test_numeric was passed),
    the DataFrame is empty, any Response is null, or there are no feature
    columns. Unknown column names raise ValueError from the column parser.
    """
    if RESPONSE not in df.columns:
        raise ValueError(
            f"Column '{RESPONSE}' not found; failure_rates needs a labelled "
            "file (train_numeric), not test_numeric."
        )

    columns_by_line: dict[int, list[str]] = defaultdict(list)
    for name, info in build_column_lookup(df.columns):
        columns_by_line[info.line].append(name)
    if not columns_by_line:
        raise ValueError("No feature columns (L<line>_S<station>_F<n>) found.")

    if df.isEmpty():
        raise ValueError("DataFrame is empty; cannot compute failure rates.")

    lines = sorted(columns_by_line)
    # One expression per line: coalesce is non-null iff any feature is non-null.
    visited = {
        line: F.coalesce(*(F.col(c) for c in columns_by_line[line])).isNotNull()
        for line in lines
    }
    any_visited = reduce(lambda a, b: a | b, visited.values())
    failed = F.col(RESPONSE) == 1

    aggregates = [
        F.count(F.lit(1)).alias("parts"),
        _count_if(failed).alias("failures"),
        _count_if(F.col(RESPONSE).isNull()).alias("null_response"),
        _count_if(~any_visited).alias("no_feature_parts"),
    ]
    for line in lines:
        aggregates.append(_count_if(visited[line]).alias(f"parts_L{line}"))
        aggregates.append(_count_if(visited[line] & failed).alias(f"failures_L{line}"))

    row = df.agg(*aggregates).first()
    df.agg(*aggregates).explain()

    if row["null_response"]:
        raise ValueError(
            f"{row['null_response']} part(s) have a null {RESPONSE}; "
            "every part must be labelled 0 or 1."
        )

    def _rate(failures: int, parts: int) -> float | None:
        return failures / parts if parts else None

    records = [("ALL", row["parts"], row["failures"])]
    records += [
        (f"L{line}", row[f"parts_L{line}"], row[f"failures_L{line}"]) for line in lines
    ]
    rates = df.sparkSession.createDataFrame(
        [(scope, p, f, _rate(f, p)) for scope, p, f in records],
        schema=RATES_SCHEMA,
    )
    return rates, int(row["no_feature_parts"])
