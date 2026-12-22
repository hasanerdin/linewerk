"""Build the silver tables of one split from bronze, in this order:

1. silver/<split>_station_visits  (part_id, station, first_ts, last_ts), from
   bronze/<split>_date. Before writing, the job checks that (part_id, station)
   is unique; if not, it exits non-zero and leaves the target untouched.
2. silver/<split>_parts  (part_id, response, flow_path), from
   bronze/<split>_numeric and the station_visits table read back from Delta.
   Exits non-zero, before writing, if station_visits is missing or empty (a
   failed first build leaves an empty table behind), and after writing if its
   row count differs from the bronze part count.
3. silver/<split>_measurements, or silver/<split>_measurements_l<line> with
   --line, from bronze/<split>_numeric and bronze/<split>_date. Same key check
   as 1 on the timestamp side of the join. Null timestamps and the expected row
   count are only reported.

Before writing a table, the job checks its bronze inputs and exits
non-zero, leaving the target untouched, if a bronze input has a non-null
_corrupt_record, if bronze numeric has a duplicate Id (parts, measurements), if
two numeric columns share a feature number (measurements), or if a station
appears on more than one line (DEC-014): in the date header (station_visits)
or the numeric and date headers together (measurements).

Every write is checked by Delta against quality.checks.CONSTRAINTS: before each
overwrite, ensure_constraints creates a missing target empty and brings its
CHECK constraints up to date. A violating row fails the commit and the previous
version stays live. After each write, the WARNINGS rule counts are printed;
they never change the exit code.

The job stops at the first table that fails. Every table is a Delta overwrite
without partitioning (DEC-023).

Run:  uv run python -m linewerk.jobs.batch_silver [--split {train,test}]
          [--only {station_visits,parts,measurements}] [--line N]
      --split    which split to build (default: train)
      --only     build only this table
      --line     build a single line, 0 to 3; needs --only measurements
      --hold-ui  keep the Spark UI open at the end until Enter is pressed
"""

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from linewerk.config import BRONZE_DIR, RAW_DIR, SILVER_DIR
from linewerk.ingest.bronze import BRONZE_METADATA_COLUMNS, CORRUPT_RECORD_COLUMN
from linewerk.jobs.non_null_profile import cache_path, stale_reason
from linewerk.quality.checks import (
    CONSTRAINTS,
    WARNINGS,
    count_matches,
    ensure_constraints,
)
from linewerk.quality.fill_ratio import total_filled_cells
from linewerk.spark import get_spark
from linewerk.transforms.parsing import build_column_lookup, parse_column
from linewerk.transforms.parts import build_parts
from linewerk.transforms.timestamps import (
    add_timestamps,
    station_entry_ticks,
    station_visits,
)
from linewerk.transforms.unpivot import to_measurements

TABLES = ["station_visits", "parts", "measurements"]  # in build order


def select_line(df: DataFrame, line: int) -> DataFrame:
    """Keep Id and the F (numeric) or D (date) columns of one line."""
    source_columns = [c for c in df.columns if c not in BRONZE_METADATA_COLUMNS]
    lookup = build_column_lookup(source_columns)
    return df.select("Id", *[name for name, info in lookup if info.line == line])


def duplicate_key_count(per_station: DataFrame) -> int:
    """Number of (part_id, station) keys with more than one row. Runs a Spark job."""
    return (
        per_station.groupBy("part_id", "station")
        .count()
        .where(F.col("count") > 1)
        .count()
    )


def corrupt_record_count(bronze: DataFrame) -> int:
    """Rows bronze could not parse (non-null _corrupt_record). Runs a Spark job."""
    return bronze.where(F.col(CORRUPT_RECORD_COLUMN).isNotNull()).count()


def duplicate_id_count(bronze: DataFrame) -> int:
    """Number of Ids with more than one row. Runs a Spark job."""
    return bronze.groupBy("Id").count().where(F.col("count") > 1).count()


def duplicate_feature_numbers(columns: list[str]) -> list[int]:
    """Feature numbers used by more than one column. Plain Python, no Spark job.

    measurements keys a value by (part_id, feature), so two columns with the same
    number would give one part two values for one feature.
    """
    source_columns = [c for c in columns if c not in BRONZE_METADATA_COLUMNS]
    numbers = Counter(info.number for _, info in build_column_lookup(source_columns))
    return sorted(number for number, n in numbers.items() if n > 1)


def stations_on_several_lines(columns: list[str]) -> dict[int, list[int]]:
    """Stations whose columns name more than one line, with those lines sorted.

    Plain Python, no Spark job. station is the natural key of dim_station and
    line an attribute (DEC-014), so each station must belong to exactly one line.
    """
    source_columns = [c for c in columns if c not in BRONZE_METADATA_COLUMNS]
    lines: dict[int, set[int]] = defaultdict(set)
    for _, info in build_column_lookup(source_columns):
        lines[info.station].add(info.line)
    return {
        station: sorted(found)
        for station, found in sorted(lines.items())
        if len(found) > 1
    }


def bronze_inputs_ok(
    target: Path,
    corrupt_checked: dict[str, DataFrame],
    id_checked: dict[str, DataFrame],
    header_checked: dict[str, DataFrame],
    line_checked: dict[str, DataFrame],
) -> bool:
    """Run the bronze checks for one target; print every failure, then return ok.

    Each dict maps a bronze table name to the full bronze DataFrame (not a line
    selection, which has no _corrupt_record). The station -> line check runs on
    the columns of all line_checked tables together.
    """
    errors = []
    if line_checked:  # an empty dict means the target uses no line or station
        columns = [c for df in line_checked.values() for c in df.columns]
        stations = stations_on_several_lines(columns)
        if stations:
            names = " + ".join(line_checked)
            errors.append(
                f"{names}: stations on more than one line (DEC-014), "
                f"station: lines {stations}"
            )
    for name, df in header_checked.items():
        numbers = duplicate_feature_numbers(df.columns)
        if numbers:
            errors.append(
                f"{name}: feature numbers used twice in the header: {numbers}"
            )
    for name, df in corrupt_checked.items():
        n = corrupt_record_count(df)
        if n > 0:
            errors.append(f"{name}: {n:,} rows with a non-null {CORRUPT_RECORD_COLUMN}")
    for name, df in id_checked.items():
        n = duplicate_id_count(df)
        if n > 0:
            errors.append(f"{name}: {n:,} duplicate Ids")
    for error in errors:
        print(f"ERROR [{target.name}] {error}. Nothing was written.")
    return not errors


def constraint_violation(error: Py4JJavaError) -> str | None:
    """The message of a Delta CHECK / NOT NULL violation in error, else None."""
    cause = error.java_exception
    while cause is not None:
        if cause.getClass().getName().endswith("DeltaInvariantViolationException"):
            return cause.getMessage()
        cause = cause.getCause()
    return None


def overwrite_checked(
    spark: SparkSession, df: DataFrame, target: Path, rules: dict[str, str]
) -> bool:
    """Overwrite target with df under the CHECK constraints in rules.

    Returns False if a row violates a constraint: Delta then commits nothing and
    the previous version (or the empty table of a first build) stays live.
    """
    added = ensure_constraints(spark, target, df.schema, rules)
    if added:
        print(f"[{target.name}] constraints added: {', '.join(added)}")
    try:
        df.write.format("delta").mode("overwrite").save(str(target))
    except Py4JJavaError as error:
        message = constraint_violation(error)
        if message is None:
            raise
        print(f"ERROR [{target.name}] {message}")
        print(
            f"ERROR [{target.name}] nothing was committed; the previous version is kept."
        )
        return False
    return True


def report_warnings(spark: SparkSession, target: Path, rules: dict[str, str]) -> None:
    """Print how many rows of the written table match each warning rule."""
    if not rules:
        return
    table = spark.read.format("delta").load(str(target))
    for name, n in count_matches(table, rules).items():
        print(f"warning {name}: {n:,}")


def unusable_input(spark: SparkSession, path: Path) -> str | None:
    """Why a silver table cannot be read as an input, or None if it can.

    Existence is not enough: ensure_constraints creates a target empty before
    its first write, and a rejected first write leaves it that way. Joining to
    an empty station_visits would give every part a null flow_path, with the
    row count still matching bronze.
    """
    if not path.exists():
        return f"{path.name} is missing"
    if spark.read.format("delta").load(str(path)).limit(1).count() == 0:
        return f"{path.name} is empty (did its last build fail?)"
    return None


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


def build_station_visits(spark: SparkSession, split: str) -> bool:
    """Check, write and report station_visits; return False if nothing was written."""
    target = SILVER_DIR / f"{split}_station_visits"
    date = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_date"))
    # station_visits keys a visit by station alone; d_columns_by_station groups by
    # (line, station), so a station on two lines would overwrite one of them.
    bronze = {f"{split}_date": date}
    if not bronze_inputs_ok(target, bronze, {}, {}, bronze):
        return False
    visits = station_visits(date)

    start = time.perf_counter()
    duplicates = duplicate_key_count(visits)
    guarded = time.perf_counter()
    if duplicates > 0:
        print(
            f"ERROR [{target.name}] {duplicates:,} duplicate (part_id, station) keys. "
            f"Nothing was written."
        )
        return False

    if not overwrite_checked(spark, visits, target, CONSTRAINTS["station_visits"]):
        return False
    written = time.perf_counter()

    rows = spark.read.format("delta").load(str(target)).count()
    print(f"\n[{target.name}]")
    print(f"rows written: {rows:,}")
    report_warnings(spark, target, WARNINGS.get("station_visits", {}))
    print(f"key check: {guarded - start:.1f} s | write: {written - guarded:.1f} s")
    return True


def build_parts_table(spark: SparkSession, split: str) -> bool:
    """Write and report parts; return False if its rows differ from bronze."""
    target = SILVER_DIR / f"{split}_parts"
    visits_path = SILVER_DIR / f"{split}_station_visits"
    reason = unusable_input(spark, visits_path)
    if reason is not None:
        print(f"ERROR [{target.name}] {reason}; build station_visits first.")
        return False

    numeric = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_numeric"))
    bronze = {f"{split}_numeric": numeric}
    # Stations come from station_visits, checked when it was built.
    if not bronze_inputs_ok(target, bronze, bronze, {}, {}):
        return False
    visits = spark.read.format("delta").load(str(visits_path))

    start = time.perf_counter()
    parts = build_parts(numeric, visits)
    if not overwrite_checked(spark, parts, target, CONSTRAINTS["parts"]):
        return False
    written = time.perf_counter()

    bronze_rows = numeric.count()
    counts = (
        spark.read.format("delta")
        .load(str(target))
        .agg(
            F.count("*").alias("rows"),
            F.count_if(F.col("flow_path").isNull()).alias("null_flow_path"),
            F.sum("response").alias("response_sum"),
        )
        .first()
    )
    checked = time.perf_counter()

    rows = counts["rows"]
    # sum over an all-null column (the test split) is null.
    response_sum = counts["response_sum"]
    print(f"\n[{target.name}]")
    print(f"rows written:       {rows:,}")
    print(f"bronze rows:        {bronze_rows:,} (difference: {rows - bronze_rows:+,})")
    print(f"null flow_path:     {counts['null_flow_path']:,}")
    print(
        f"sum(response):      {'null' if response_sum is None else f'{response_sum:,}'}"
    )
    report_warnings(spark, target, WARNINGS.get("parts", {}))
    print(f"join + write: {written - start:.1f} s | counts: {checked - written:.1f} s")
    if rows != bronze_rows:
        print(f"ERROR [{target.name}] row count differs from bronze.")
        return False
    return True


def build_measurements(spark: SparkSession, split: str, line: int | None) -> bool:
    """Check, write and report measurements; return False if nothing was written."""
    suffix = "" if line is None else f"_l{line}"
    target = SILVER_DIR / f"{split}_measurements{suffix}"

    numeric = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_numeric"))
    date = spark.read.format("delta").load(str(BRONZE_DIR / f"{split}_date"))
    # On the full bronze tables: a line selection drops _corrupt_record.
    if not bronze_inputs_ok(
        target,
        corrupt_checked={f"{split}_numeric": numeric, f"{split}_date": date},
        id_checked={f"{split}_numeric": numeric},
        header_checked={f"{split}_numeric": numeric},
        line_checked={f"{split}_numeric": numeric, f"{split}_date": date},
    ):
        return False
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
    if not overwrite_checked(spark, silver, target, CONSTRAINTS["measurements"]):
        return False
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
    report_warnings(spark, target, WARNINGS.get("measurements", {}))
    print(
        f"key check: {guarded - start:.1f} s | "
        f"join + write: {written - guarded:.1f} s | "
        f"read back: {checked - written:.1f} s"
    )
    return True


def build_table(spark: SparkSession, table: str, split: str, line: int | None) -> bool:
    if table == "station_visits":
        return build_station_visits(spark, split)
    if table == "parts":
        return build_parts_table(spark, split)
    return build_measurements(spark, split, line)


def main(split: str, only: str | None, line: int | None, hold_ui: bool) -> bool:
    tables = TABLES if only is None else [only]
    spark = get_spark("linewerk-batch-silver")
    try:
        # all() stops at the first table that fails: later tables may depend on it.
        ok = all(build_table(spark, table, split, line) for table in tables)
        if hold_ui:
            input("\nSpark UI at http://localhost:4040 - press Enter to stop Spark ")
        return ok
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=["train", "test"], default="train")
    parser.add_argument("--only", choices=TABLES, help="build only this table")
    parser.add_argument(
        "--line",
        type=int,
        choices=[0, 1, 2, 3],
        help="only this line (with --only measurements)",
    )
    parser.add_argument(
        "--hold-ui", action="store_true", help="keep the Spark UI open until Enter"
    )
    args = parser.parse_args()
    if args.line is not None and args.only != "measurements":
        parser.error("--line needs --only measurements")
    sys.exit(0 if main(args.split, args.only, args.line, args.hold_ui) else 1)
