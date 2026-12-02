"""W2S1: land the raw CSVs as bronze Delta tables, one table per file.

Each table is overwritten, then read back to check its row count. The job exits
non-zero if any count differs from docs/profiling.md; corrupt rows only warn.

Run:  uv run python -m linewerk.jobs.batch_bronze [--only NAME]
      --only NAME  load a single table, e.g. train_numeric
"""

import argparse
import sys
import time
from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from linewerk.config import BRONZE_DIR, RAW_DIR
from linewerk.ingest.bronze import (
    CORRUPT_RECORD_COLUMN,
    add_lineage,
    bronze_schema,
    read_raw_csv,
    write_bronze,
)
from linewerk.ingest.schema import schema_for_file
from linewerk.spark import get_spark

EXPECTED_ROWS = {
    "train_numeric": 1_183_747,
    "test_numeric": 1_183_748,
    "train_date": 1_183_747,
    "test_date": 1_183_748,
}


@dataclass(frozen=True)
class LoadResult:
    name: str
    rows: int
    corrupt_rows: int
    write_seconds: float  # CSV read + Delta write: the bronze build time
    check_seconds: float  # reading the table back to count rows


def load_table(spark: SparkSession, name: str) -> LoadResult:
    """Write data/raw/<name>.csv to BRONZE_DIR/<name>, then count what landed."""
    source = RAW_DIR / f"{name}.csv"
    target = BRONZE_DIR / name

    start = time.perf_counter()
    raw = read_raw_csv(spark, source, bronze_schema(schema_for_file(source)))
    write_bronze(add_lineage(raw), target)
    written = time.perf_counter()

    counts = (
        spark.read.format("delta")
        .load(str(target))
        .agg(
            F.count("*").alias("rows"),
            F.count(CORRUPT_RECORD_COLUMN).alias("corrupt_rows"),  # non-null only
        )
        .first()
    )
    return LoadResult(
        name=name,
        rows=counts["rows"],
        corrupt_rows=counts["corrupt_rows"],
        write_seconds=written - start,
        check_seconds=time.perf_counter() - written,
    )


def report(result: LoadResult) -> bool:
    """Print the result of one load; return False if the row count is wrong."""
    print(
        f"[{result.name}] rows: {result.rows:,} | "
        f"corrupt rows: {result.corrupt_rows:,} | "
        f"write: {result.write_seconds:.1f} s | check: {result.check_seconds:.1f} s"
    )
    if result.corrupt_rows > 0:
        print(f"WARNING [{result.name}] {result.corrupt_rows:,} corrupt rows")

    expected = EXPECTED_ROWS[result.name]
    if result.rows != expected:
        print(f"ERROR [{result.name}] expected {expected:,} rows, got {result.rows:,}")
        return False
    return True


def main(names: list[str]) -> bool:
    """Load every table in names; return True if all row counts match."""
    spark = get_spark("linewerk-batch-bronze")
    try:
        # Not all(generator): one bad row count must not skip the remaining loads.
        ok = True
        for name in names:
            ok = report(load_table(spark, name)) and ok
        return ok
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--only", choices=list(EXPECTED_ROWS), help="load only this table"
    )
    args = parser.parse_args()
    sys.exit(0 if main([args.only] if args.only else list(EXPECTED_ROWS)) else 1)
