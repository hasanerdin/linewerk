"""W2S2: build silver measurements (long, with station entry time) from bronze.

Reads bronze/<split>_numeric and bronze/<split>_date and overwrites
silver/<split>_measurements, or silver/<split>_measurements_l<line> with --line.
Before writing, the job checks that the timestamp side of the join is unique per
(part_id, station). If not, it exits non-zero and leaves the target untouched.
Null timestamps and the expected row count are only reported.

Run:  uv run python -m linewerk.jobs.batch_silver [--split {train,test}] [--line N]
      --split    which split to build (default: train)
      --line     build a single line, 0 to 3
      --hold-ui  keep the Spark UI open at the end until Enter is pressed
"""

import argparse
import json
import sys
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from linewerk.config import BRONZE_DIR, RAW_DIR, SILVER_DIR
from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS
from linewerk.jobs.non_null_profile import cache_path, stale_reason
from linewerk.quality.fill_ratio import total_filled_cells
from linewerk.spark import get_spark
from linewerk.transforms.parsing import build_column_lookup, parse_column
from linewerk.transforms.timestamps import add_timestamps, station_entry_ticks
from linewerk.transforms.unpivot import to_measurements


def select_line(df: DataFrame, line: int) -> DataFrame:
    """Keep Id and the F (numeric) or D (date) columns of one line."""
    source_columns = [c for c in df.columns if c not in BRONZE_METADATA_COLUMNS]
    lookup = build_column_lookup(source_columns)
    return df.select("Id", *[name for name, info in lookup if info.line == line])


def duplicate_key_count(station_ticks: DataFrame) -> int:
    """Number of (part_id, station) keys with more than one row. Runs a Spark job."""
    return (
        station_ticks.groupBy("part_id", "station")
        .count()
        .where(F.col("count") > 1)
        .count()
    )


def expected_rows(split: str, line: int | None) -> int | None:
    """Filled numeric cells from the non_null_profile cache.

    Returns None, and prints why, if the cache is missing or no longer matches
    the raw file: an outdated number is worse than none.
    """
    csv_path = RAW_DIR / f"{split}_numeric.csv"
    path = cache_path(csv_path.name)
    if not path.exists() or not csv_path.exists():
        print(f"No expected row count: {path.name} or {csv_path.name} is missing")
        return None
    cached = json.loads(path.read_text())
    reason = stale_reason(cached, csv_path)
    if reason is not None:
        print(f"No expected row count: {path.name} is stale ({reason})")
        return None
    return total_filled_cells(
        {
            name: n
            for name, n in cached["non_null"].items()
            if line is None or parse_column(name).line == line
        }
    )


def build_table(spark: SparkSession, split: str, line: int | None) -> bool:
    """Check, write and report one silver table; return False if nothing was written."""
    suffix = "" if line is None else f"_l{line}"
    target = SILVER_DIR / f"{split}_measurements{suffix}"

    numeric = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_numeric"))
    date = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_date"))
    if line is not None:
        numeric = select_line(numeric, line)
        date = select_line(date, line)
    station_ticks = station_entry_ticks(date)

    # A left join on a unique right key cannot add or drop rows, so checking the
    # small side up front replaces counting the measurements before and after.
    start = time.perf_counter()
    duplicates = duplicate_key_count(station_ticks)
    guarded = time.perf_counter()
    if duplicates > 0:
        print(
            f"ERROR [{target.name}] {duplicates:,} duplicate (part_id, station) keys "
            f"in the timestamps; the join would multiply rows. Nothing was written."
        )
        return False

    silver = add_timestamps(to_measurements(numeric), station_ticks)
    silver.write.format("delta").mode("overwrite").save(str(target))
    written = time.perf_counter()

    # Read the table back: counting silver itself would run the join again.
    counts = (
        spark.read.format("delta")
        .load(str(target))
        .agg(
            F.count("*").alias("rows"),
            F.count_if(F.col("ts").isNull()).alias("null_ts"),
        )
        .first()
    )
    checked = time.perf_counter()

    rows = counts["rows"]
    expected = expected_rows(split, line)
    print(f"\n[{target.name}]")
    print(f"rows written:      {rows:,}")
    if expected is not None:
        print(f"expected rows:     {expected:,} (difference: {rows - expected:+,})")
    print(f"rows with null ts: {counts['null_ts']:,}")
    print(
        f"key check: {guarded - start:.1f} s | "
        f"join + write: {written - guarded:.1f} s | "
        f"read back: {checked - written:.1f} s"
    )
    return True


def main(split: str, line: int | None, hold_ui: bool) -> bool:
    spark = get_spark("linewerk-batch-silver")
    try:
        ok = build_table(spark, split, line)
        if hold_ui:
            input("\nSpark UI at http://localhost:4040 - press Enter to stop Spark ")
        return ok
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=["train", "test"], default="train")
    parser.add_argument("--line", type=int, choices=[0, 1, 2, 3], help="only this line")
    parser.add_argument(
        "--hold-ui", action="store_true", help="keep the Spark UI open until Enter"
    )
    args = parser.parse_args()
    sys.exit(0 if main(args.split, args.line, args.hold_ui) else 1)
