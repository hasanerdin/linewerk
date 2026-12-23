"""Checked Delta writes and input checks shared by the silver and gold jobs."""

from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame, SparkSession

from linewerk.quality.checks import count_matches, ensure_constraints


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
