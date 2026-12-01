"""Time-unit profiling: how many parts start in each time bin.

The timestamps are anonymised: one unit of the D columns has no known length.
A periodic production rhythm (e.g. a weekly pattern) shows up as a peak in the
autocorrelation of parts-per-bin, which gives a length for one time unit.
part_start_histogram produces that series; the autocorrelation is done by the
caller on the collected result.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from linewerk.transforms.parsing import build_column_lookup

# floor(start / bin_width) on doubles is not exact: 0.29 / 0.01 is
# 28.999999999999996, which floors into the bin below. The D values are
# multiples of 0.01, so with bin_width 0.01 every value sits exactly on a bin
# edge and about half of them would land one bin too low. Adding EPS (in bins)
# before the floor absorbs that rounding error. The quotient goes up to ~1.7e5
# here, where a double's error is ~1e-11, far below EPS; a genuine value is
# moved up only if it lies within 1e-9 bins below an edge.
EPS = 1e-9


def part_start_histogram(date_df: DataFrame, bin_width: float) -> tuple[DataFrame, int]:
    """Parts per time bin, by the time each part starts.

    Input: a date file (Id, L<l>_S<s>_D<n> doubles, null = no timestamp).
    A part's start is the smallest non-null value over all its D columns.

    Returns (histogram, no_timestamp_parts):
      histogram: columns bin (long) = floor(start / bin_width), bin_start
        (double) = bin * bin_width, parts (long); sorted by bin, only bins that
        hold at least one part. Small (one row per occupied bin), so the caller
        may collect it.
      no_timestamp_parts: parts where every D column is null; they are not in
        the histogram.

    Reads the input once: the grouped result is materialised with an eager
    localCheckpoint, and the returned histogram reads from that checkpoint.

    Raises ValueError if bin_width <= 0 or df has no D columns (both before any
    Spark work), or if df is empty. F columns are ignored; an unknown column
    name raises ValueError from the column parser.
    """
    if bin_width <= 0:
        raise ValueError(f"bin_width must be > 0, got {bin_width}")

    d_columns = [
        F.col(name)
        for name, info in build_column_lookup(date_df.columns)
        if info.kind == "D"
    ]
    if not d_columns:
        raise ValueError("No D columns among the given columns")

    # least skips nulls and is null only if every input is; it needs >= 2 args.
    start = F.least(*d_columns) if len(d_columns) > 1 else d_columns[0]
    # A null start gives a null bin: the no-timestamp parts form one group.
    bin_ = F.floor(start / F.lit(bin_width) + F.lit(EPS)).cast("long")

    grouped = (
        date_df.groupBy(bin_.alias("bin"))
        .agg(F.count(F.lit(1)).alias("parts"))
        .localCheckpoint(eager=True)  # the one pass over the input
    )

    if grouped.isEmpty():
        raise ValueError("DataFrame is empty; cannot build a part-start histogram.")

    null_row = grouped.filter(F.col("bin").isNull()).first()
    no_timestamp_parts = int(null_row["parts"]) if null_row else 0

    histogram = (
        grouped.filter(F.col("bin").isNotNull())
        .select(
            "bin",
            (F.col("bin") * F.lit(bin_width)).cast("double").alias("bin_start"),
            F.col("parts").cast("long").alias("parts"),
        )
        .orderBy("bin")
    )
    return histogram, no_timestamp_parts
