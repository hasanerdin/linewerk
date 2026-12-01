"""W1S4 catch-up: failure rates and numeric <-> date Id completeness.

Step 1 (train_numeric): failure rate overall and per line, plus the number of
  parts with no feature at all.
Step 2 (train and test): Id completeness between <split>_numeric and <split>_date.
Each step prints its wall-clock time.

Run:  uv run python -m linewerk.jobs.profile_labels [--sample N] [--hold]
      --sample N  read only the first N rows of each file (quick dry run)
      --hold      wait for Enter before stopping Spark, to inspect the UI
                  at http://localhost:4040
"""

import argparse
import time
from collections.abc import Callable
from dataclasses import fields

from pyspark.sql import DataFrame, SparkSession

from linewerk.config import RAW_DIR
from linewerk.ingest.schema import schema_for_file
from linewerk.quality.id_mapping import id_completeness
from linewerk.quality.labels import failure_rates
from linewerk.spark import get_spark

SPLITS = ["train", "test"]


def timed[T](fn: Callable[[], T]) -> tuple[T, float]:
    """Run fn and return (its result, wall-clock seconds)."""
    start = time.perf_counter()
    result = fn()
    return result, time.perf_counter() - start


def read_csv(spark: SparkSession, stem: str, sample: int | None) -> DataFrame:
    """Read data/raw/<stem>.csv with its explicit schema, optionally the first N rows."""
    path = RAW_DIR / f"{stem}.csv"
    df = spark.read.csv(str(path), header=True, schema=schema_for_file(path))
    return df.limit(sample) if sample is not None else df


def report_failure_rates(spark: SparkSession, sample: int | None) -> None:
    df = read_csv(spark, "train_numeric", sample)

    # rates is a tiny driver-built DataFrame: show/collect on it do not rescan the file.
    (rates, no_feature_parts), seconds = timed(lambda: failure_rates(df))
    rows = rates.collect()

    print("\n## Failure rates (train_numeric)\n")
    rates.show(n=len(rows), truncate=False)
    print("| scope | parts | failures | failure_rate |")
    print("|---|---:|---:|---:|")
    for r in rows:
        pct = "-" if r["failure_rate"] is None else f"{r['failure_rate'] * 100:.3f}%"
        print(f"| {r['scope']} | {r['parts']:,} | {r['failures']:,} | {pct} |")
    print(f"\nno_feature_parts: {no_feature_parts:,}")
    print(f"seconds: {seconds:.1f}")


def report_id_completeness(spark: SparkSession, split: str, sample: int | None) -> None:
    numeric = read_csv(spark, f"{split}_numeric", sample)
    date = read_csv(spark, f"{split}_date", sample)

    result, seconds = timed(lambda: id_completeness(numeric, date))

    print(f"\n## Id completeness ({split}_numeric <-> {split}_date)\n")
    for f in fields(result):
        print(f"{f.name}: {getattr(result, f.name)}")
    print(f"seconds: {seconds:.1f}")


def main(sample: int | None, hold: bool) -> None:
    spark = get_spark("linewerk-profile-labels")
    try:
        if sample is not None:
            print(f"(dry run: first {sample:,} rows of each file)")
        report_failure_rates(spark, sample)
        for split in SPLITS:
            report_id_completeness(spark, split, sample)
        if hold:
            input("\nSpark UI at http://localhost:4040 - press Enter to stop Spark ")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--sample",
        type=int,
        metavar="N",
        help="read only the first N rows of each file",
    )
    parser.add_argument(
        "--hold", action="store_true", help="wait for Enter before spark.stop()"
    )
    args = parser.parse_args()
    if args.sample is not None and args.sample <= 0:
        parser.error("--sample must be a positive integer")
    main(sample=args.sample, hold=args.hold)
