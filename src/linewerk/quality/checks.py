"""Rules for the silver and gold tables: hard constraints and soft warnings.

The two dicts read in opposite directions:
- a CONSTRAINTS expression must be true for every row (Delta CHECK semantics);
- a WARNINGS expression is true for the rows worth reporting.
"""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

# Latest D value in train and test is 1718.49 units (profiling.md), in ticks of 0.01.
MAX_EXPECTED_TS = 171_849

# Enforced by Delta at commit time. SQL expressions; null counts as a violation.
CONSTRAINTS: dict[str, dict[str, str]] = {
    "measurements": {
        "part_id_not_null": "part_id IS NOT NULL",
        "line_not_null": "line IS NOT NULL",
        "station_not_null": "station IS NOT NULL",
        "feature_not_null": "feature IS NOT NULL",
        # NaN compares greater than Infinity in Spark, so this rejects NaN too.
        "value_finite": "abs(value) < double('Infinity')",
        # A null ts (measurement without a station time) is a violation as well.
        "ts_not_negative": "ts >= 0",
    },
    "station_visits": {
        "part_id_not_null": "part_id IS NOT NULL",
        "station_not_null": "station IS NOT NULL",
        "first_ts_not_negative": "first_ts >= 0",
        "last_ts_not_before_first": "last_ts >= first_ts",
    },
    "parts": {
        # A single null Id is not a duplicate, so only this catches it.
        "part_id_not_null": "part_id IS NOT NULL",
        # Written null-safe: the test split has no labels.
        "response_is_label": "response IS NULL OR response IN (0, 1)",
    },
    "dim_station": {
        "station_not_null": "station IS NOT NULL",
        "line_not_null": "line IS NOT NULL",
    },
    "dim_feature": {
        "feature_not_null": "feature IS NOT NULL",
        "feature_name_not_null": "feature_name IS NOT NULL",
        # Reference to dim_station.
        "station_not_null": "station IS NOT NULL",
    },
    # train_dim_part and test_dim_part. The test split has no labels.
    "dim_part": {
        "part_id_not_null": "part_id IS NOT NULL",
        "response_is_label": "response IS NULL OR response IN (0, 1)",
    },
    # Half-open [start_ts, end_ts): an empty or reversed week is a violation.
    "dim_time_bucket": {
        "week_id_not_null": "week_id IS NOT NULL",
        "start_ts_not_null": "start_ts IS NOT NULL",
        "end_ts_not_null": "end_ts IS NOT NULL",
        "end_after_start": "end_ts > start_ts",
    },
}

# Reported after the write; never stops the job.
WARNINGS: dict[str, dict[str, str]] = {
    "measurements": {
        "ts_after_known_range": f"ts > {MAX_EXPECTED_TS}",
    },
    "station_visits": {
        # D values of a part are equal within a station (DEC-015). S24 and S25
        # are known exceptions (DEC-015), so they are not counted.
        "d_values_differ": "last_ts != first_ts AND station NOT IN (24, 25)",
    },
    "parts": {
        # Station numbers increase along the line, so a descending step means the
        # part went back. A null flow_path (no visit) gives null: not counted.
        "flow_path_not_ascending": "flow_path != array_sort(flow_path)",
    },
}


def count_matches(df: DataFrame, rules: dict[str, str]) -> dict[str, int]:
    """Return rule name -> number of rows where the rule is true, in one pass.

    A rule that evaluates to null for a row does not count that row.
    """
    if not rules:
        return {}
    # count_if counts true only, so false and null both drop out.
    row = df.agg(
        *[F.count_if(F.expr(rule)).alias(name) for name, rule in rules.items()]
    ).first()
    return {name: row[name] for name in rules}


def duplicate_key_count(df: DataFrame, key: list[str]) -> int:
    """Number of key values with more than one row. Runs a Spark job."""
    return df.groupBy(*key).count().where(F.col("count") > 1).count()


# Delta keeps each CHECK constraint as a table property under this prefix.
CONSTRAINT_PROPERTY_PREFIX = "delta.constraints."


def _same_expression(stored: str, rule: str) -> bool:
    """Compare a stored constraint with a rule, ignoring whitespace.

    Delta stores the parsed tokens joined by spaces ("abs ( value ) < ..."), so
    the text never equals the rule as written. Whitespace inside a string
    literal is ignored as well; no rule here depends on it.
    """
    return "".join(stored.split()) == "".join(rule.split())


def ensure_constraints(
    spark: SparkSession, path: Path | str, schema: StructType, rules: dict[str, str]
) -> list[str]:
    """Give the Delta table at path one CHECK constraint per rule.

    A missing table is first created empty with schema, so the first real write
    is already checked. A missing constraint is added; one whose expression
    changed is dropped and added again. Constraints not in rules are kept.
    Returns the names added, in rule order: empty if the table was up to date.

    Adding a constraint checks the rows already in the table; Delta refuses it
    if any row violates the rule. After a drop, that leaves the rule missing.
    """
    path = str(path)
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], schema).write.format("delta").save(path)

    properties = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["properties"]
    stored = {
        key.removeprefix(CONSTRAINT_PROPERTY_PREFIX): expression
        for key, expression in properties.items()
        if key.startswith(CONSTRAINT_PROPERTY_PREFIX)
    }

    added = []
    for name, rule in rules.items():
        key = name.lower()  # Delta stores constraint names in lower case
        if key in stored:
            if _same_expression(stored[key], rule):
                continue
            spark.sql(f"ALTER TABLE delta.`{path}` DROP CONSTRAINT {key}")
        spark.sql(f"ALTER TABLE delta.`{path}` ADD CONSTRAINT {key} CHECK ({rule})")
        added.append(name)
    return added
