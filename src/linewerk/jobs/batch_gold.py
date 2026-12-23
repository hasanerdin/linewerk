"""Build the first gold dimensions (DEC-027), in this order:

1. gold/dim_station  (station, line), from the column names of all four bronze
   tables. Exits non-zero, before writing, if a station appears on more than
   one line (DEC-014).
2. gold/dim_feature  (feature, feature_name, station), from the F column names
   of all four bronze tables. Exits non-zero, before writing, if a feature
   number belongs to two column names.
3. gold/train_dim_part and gold/test_dim_part  (part_id, response), from
   silver/<split>_parts. Exits non-zero, before writing, if the silver table is
   missing or empty, and after writing if its row count differs from silver.
4. gold/dim_time_bucket  (week_id, start_ts, end_ts), one row per production
   week (DEC-028) covering ticks 0..MAX_EXPECTED_TS. Generated, reads no data.

dim_station, dim_feature and dim_time_bucket are shared by train, test and the
stream; they use
only df.columns of bronze, which Delta reads from the log without scanning data.

Before each write the job checks that the key is unique; if not, it exits
non-zero and leaves the target untouched. Every write is checked by Delta
against quality.checks.CONSTRAINTS (see batch_silver). The job stops at the
first table that fails. Every table is a Delta overwrite without partitioning.

Run:  uv run python -m linewerk.jobs.batch_gold [--only TABLE]
      --only  build only this table: dim_station, dim_feature, train_dim_part,
              test_dim_part or dim_time_bucket
"""

import argparse
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from linewerk.config import BRONZE_DIR, GOLD_DIR, SILVER_DIR
from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS
from linewerk.quality.checks import (
    CONSTRAINTS,
    MAX_EXPECTED_TS,
    duplicate_key_count,
)
from linewerk.quality.writes import overwrite_checked, unusable_input
from linewerk.spark import get_spark
from linewerk.transforms.dimensions import build_dim_part, feature_rows, station_rows
from linewerk.transforms.time_bucket import week_rows

TABLES = [
    "dim_station",
    "dim_feature",
    "train_dim_part",
    "test_dim_part",
    "dim_time_bucket",
]
BRONZE_TABLES = ["train_numeric", "train_date", "test_numeric", "test_date"]


def write_unique(
    spark: SparkSession,
    df: DataFrame,
    target: Path,
    key: list[str],
    rules: dict[str, str],
) -> bool:
    """Overwrite target with df if key is unique; return False if nothing was written."""
    duplicates = duplicate_key_count(df, key)
    if duplicates > 0:
        print(
            f"ERROR [{target.name}] {duplicates:,} duplicate ({', '.join(key)}) keys. "
            f"Nothing was written."
        )
        return False
    return overwrite_checked(spark, df, target, rules)


def bronze_columns(spark: SparkSession, target: Path) -> list[str] | None:
    """Source column names of all four bronze tables, or None if one is missing.

    Reads the Delta schema only. Bronze metadata columns are removed; a column
    in several tables appears several times.
    """
    columns = []
    for name in BRONZE_TABLES:
        path = BRONZE_DIR / name
        if not path.exists():
            print(
                f"ERROR [{target.name}] bronze {name} is missing. Nothing was written."
            )
            return None
        df = spark.read.format("delta").load(str(path))
        columns.extend(c for c in df.columns if c not in BRONZE_METADATA_COLUMNS)
    return columns


def written_rows(spark: SparkSession, target: Path) -> int:
    return spark.read.format("delta").load(str(target)).count()


def build_dim_station(spark: SparkSession) -> bool:
    """Check, write and report dim_station; return False if nothing was written."""
    target = GOLD_DIR / "dim_station"
    columns = bronze_columns(spark, target)
    if columns is None:
        return False
    try:
        rows = station_rows(columns)
    except ValueError as error:
        print(f"ERROR [{target.name}] {error}. Nothing was written.")
        return False

    start = time.perf_counter()
    # 52 rows: one file, not one per default partition.
    df = spark.createDataFrame(rows, "station int, line int").coalesce(1)
    if not write_unique(spark, df, target, ["station"], CONSTRAINTS["dim_station"]):
        return False
    written = time.perf_counter()

    print(f"\n[{target.name}]")
    print(f"rows written: {written_rows(spark, target):,}")
    print(f"key check + write: {written - start:.1f} s")
    return True


def build_dim_feature(spark: SparkSession) -> bool:
    """Check, write and report dim_feature; return False if nothing was written."""
    target = GOLD_DIR / "dim_feature"
    columns = bronze_columns(spark, target)
    if columns is None:
        return False
    try:
        rows = feature_rows(columns)
    except ValueError as error:
        print(f"ERROR [{target.name}] {error}. Nothing was written.")
        return False

    start = time.perf_counter()
    df = spark.createDataFrame(
        rows, "feature int, feature_name string, station int"
    ).coalesce(1)
    if not write_unique(spark, df, target, ["feature"], CONSTRAINTS["dim_feature"]):
        return False
    written = time.perf_counter()

    print(f"\n[{target.name}]")
    print(f"rows written: {written_rows(spark, target):,}")
    print(f"key check + write: {written - start:.1f} s")
    return True


def build_dim_part_table(spark: SparkSession, split: str) -> bool:
    """Write and report <split>_dim_part; return False if its rows differ from silver."""
    target = GOLD_DIR / f"{split}_dim_part"
    parts_path = SILVER_DIR / f"{split}_parts"
    reason = unusable_input(spark, parts_path)
    if reason is not None:
        print(f"ERROR [{target.name}] {reason}; build silver parts first.")
        return False
    parts = spark.read.format("delta").load(str(parts_path))

    start = time.perf_counter()
    dim = build_dim_part(parts)
    if not write_unique(spark, dim, target, ["part_id"], CONSTRAINTS["dim_part"]):
        return False
    written = time.perf_counter()

    silver_rows = parts.count()
    counts = (
        spark.read.format("delta")
        .load(str(target))
        .agg(F.count("*").alias("rows"), F.sum("response").alias("response_sum"))
        .first()
    )
    checked = time.perf_counter()

    rows = counts["rows"]
    # sum over an all-null column (the test split) is null.
    response_sum = counts["response_sum"]
    print(f"\n[{target.name}]")
    print(f"rows written:   {rows:,}")
    print(f"silver rows:    {silver_rows:,} (difference: {rows - silver_rows:+,})")
    print(f"sum(response):  {'null' if response_sum is None else f'{response_sum:,}'}")
    print(
        f"key check + write: {written - start:.1f} s | counts: {checked - written:.1f} s"
    )
    if rows != silver_rows:
        print(f"ERROR [{target.name}] row count differs from silver.")
        return False
    return True


def build_dim_time_bucket(spark: SparkSession) -> bool:
    """Write and report dim_time_bucket; return False if nothing was written."""
    target = GOLD_DIR / "dim_time_bucket"
    rows = week_rows(0, MAX_EXPECTED_TS)

    start = time.perf_counter()
    # 103 rows: one file, not one per default partition.
    df = spark.createDataFrame(
        rows, "week_id int, start_ts long, end_ts long"
    ).coalesce(1)
    if not write_unique(spark, df, target, ["week_id"], CONSTRAINTS["dim_time_bucket"]):
        return False
    written = time.perf_counter()

    first, last = rows[0], rows[-1]
    print(f"\n[{target.name}]")
    print(f"rows written: {written_rows(spark, target):,}")
    print(f"weeks: {first[0]}..{last[0]} covering [{first[1]:,}, {last[2]:,})")
    print(f"key check + write: {written - start:.1f} s")
    return True


def build_table(spark: SparkSession, table: str) -> bool:
    if table == "dim_station":
        return build_dim_station(spark)
    if table == "dim_feature":
        return build_dim_feature(spark)
    if table == "dim_time_bucket":
        return build_dim_time_bucket(spark)
    return build_dim_part_table(spark, table.removesuffix("_dim_part"))


def main(only: str | None) -> bool:
    tables = TABLES if only is None else [only]
    spark = get_spark("linewerk-batch-gold")
    try:
        # all() stops at the first table that fails.
        return all(build_table(spark, table) for table in tables)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", choices=TABLES, help="build only this table")
    args = parser.parse_args()
    sys.exit(0 if main(args.only) else 1)
