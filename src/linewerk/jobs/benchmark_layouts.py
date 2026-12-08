"""W2S3: physical layout benchmark of silver train_measurements.

Layouts (train only):
  A  the existing silver table: no partitioning, as written by batch_silver
  B  partitionBy("station")                   -> benchmark/B
  C  liquid clustering (station, part_id) + OPTIMIZE -> benchmark/C
  D  as C, but OPTIMIZE with a 64 MiB target file size -> benchmark/D

B, C and D are rebuilt from A with mode("overwrite") on every run, so the job is
idempotent. An overwrite drops the clustering columns, so C and D are always
built as write -> ALTER TABLE ... CLUSTER BY -> OPTIMIZE, and the job fails if
DESCRIBE DETAIL does not show the clustering columns afterwards.

D asks: does station skipping work on a clustered table once it has more than
one file? C's OPTIMIZE writes a single file (the whole table is below the 1 GiB
default target), so no file can ever be skipped. D sets
spark.databricks.delta.optimize.maxFileSize to 64 MiB for its OPTIMIZE only.
Delta OSS docs do not name this config; it was checked in delta-spark 4.3.1
itself: DeltaSQLConf describes it as "Target file size produced by the OPTIMIZE
command", and OptimizeExecutor uses it on clustered tables too, to derive the
number of files (approxNumFiles) that MultiDimClustering.cluster writes.

Each (layout, query) pair runs 1 warm-up + MEASURED_RUNS measured runs; the
median is reported. Q1, Q1b and Q2 are fully executed with a noop write
(nothing reaches the driver), Q3 is collected (one row per station).

Q1 and Q1b are the same query on two stations: the biggest one (~30% of the
rows, the worst case for skipping: even a perfect layout reads ~30% of the
data) and a median-sized one (~0.5%), which is the typical control-chart case.

Clustering evidence: clusteringColumns only proves the metadata. For each
layout the job also counts the files whose [min, max] station range (from the
per-file stats in the Delta log, the same numbers data skipping uses) covers
station 30 / 6. A file whose range covers the station cannot be skipped.

Every run carries a job description such as "B Q1 run 2", so it is easy to find
in the SQL tab of the Spark UI ("number of files read" on the scan node).

Output:
  docs/benchmark.md     generated, overwritten on every run
  docs/benchmark_ui.md  numbers copied by hand from the Spark UI; the job only
                        creates it when it is missing and never overwrites it

Run:  uv run python -m linewerk.jobs.benchmark_layouts [--hold-ui]
      --hold-ui  keep the Spark UI open at the end until Enter is pressed
"""

import argparse
import os
import statistics
import time
from dataclasses import dataclass
from datetime import date
from importlib.metadata import version
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from linewerk.config import BRONZE_DIR, DATA_DIR, ROOT_DIR, SILVER_DIR
from linewerk.spark import get_spark

# Filled cells per station from data/profiling/train_numeric_non_null.json
# (station_fill); 216,741,930 measurements in total.
# Q1: the station with the most measurements, L3 S30: 66,237,501 (30.6%).
STATION = 30
# Q1b: median-sized station, L0 S6: 1,016,964 (0.47%). 50 stations, so the
# median falls between S6 (1,016,964) and S14 (1,085,625); S6, the lower one.
STATION_MEDIAN = 6
# A part that visited many stations: 23 distinct stations, 155 measurements
# (the maximum in train; the median part visits 13). Lowest part_id among the ties.
PART_ID = 238719

CLUSTER_COLUMNS = ["station", "part_id"]
# D: ~660 MiB / 64 MiB -> ~10 files
OPTIMIZE_MAX_FILE_SIZE_CONF = "spark.databricks.delta.optimize.maxFileSize"
D_MAX_FILE_SIZE = 64 * 2**20
WARMUP_RUNS = 1
MEASURED_RUNS = 3

SOURCE = SILVER_DIR / "train_measurements"
BENCHMARK_DIR = DATA_DIR / "lakehouse" / "benchmark"
LABELS = BRONZE_DIR / "train_numeric"
REPORT = ROOT_DIR / "docs" / "benchmark.md"
UI_REPORT = ROOT_DIR / "docs" / "benchmark_ui.md"

# Q1 / Q1b: one station's measurements over time (control-chart input)
STATION_QUERY = """
    SELECT feature, ts, value
    FROM delta.`{table}`
    WHERE station = {station}
    ORDER BY feature, ts
"""

QUERIES = {
    "Q1": STATION_QUERY,
    "Q1b": STATION_QUERY,
    # Q2: one part's full history
    "Q2": """
        SELECT station, feature, ts, value
        FROM delta.`{table}`
        WHERE part_id = {part_id}
        ORDER BY ts, station, feature
    """,
    # Q3: failure rate per station (control query: no filter)
    "Q3": """
        WITH visits AS (
            SELECT DISTINCT part_id, station
            FROM delta.`{table}`
        ),
        labels AS (
            SELECT Id AS part_id, Response          -- temporary: silver_parts comes in W2S4
            FROM delta.`{labels}`
        )
        SELECT v.station,
               COUNT(*)                   AS parts,
               SUM(l.Response)            AS failed_parts,
               SUM(l.Response) / COUNT(*) AS failure_rate
        FROM visits v
        JOIN labels l USING (part_id)
        GROUP BY v.station
        ORDER BY v.station
    """,
}
# Bound by str.format, not spark.sql(args=...): named parameters fail with
# UNBOUND_SQL_PARAMETER under the Delta session extension (Spark 4.1.1, Delta 4.3.1),
# even on a temp view. All values are int constants, so a literal is safe, and
# the optimizer sees the same literal filter a bound parameter would give.
PARAMS = {
    "Q1": {"station": STATION},
    "Q1b": {"station": STATION_MEDIAN},
    "Q2": {"part_id": PART_ID},
    "Q3": {},
}


@dataclass
class LayoutResult:
    name: str
    description: str
    path: Path
    build_s: float | None  # None: existing table, not built here
    num_files: int = 0
    size_bytes: int = 0
    file_min: int = 0
    file_median: float = 0.0
    file_max: int = 0
    # station -> number of files whose [min, max] station range covers it
    files_covering: dict[int, int] | None = None
    query_s: dict[str, float] | None = None


# ---------- build ----------


def build_partitioned(spark: SparkSession, target: Path) -> None:
    source = spark.read.format("delta").load(str(SOURCE))
    (
        source.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("station")
        .save(str(target))
    )


def build_clustered(
    spark: SparkSession, target: Path, max_file_size: int | None = None
) -> None:
    """Write, CLUSTER BY, OPTIMIZE. max_file_size: OPTIMIZE target, None = default."""
    name = target.name
    source = spark.read.format("delta").load(str(SOURCE))
    (
        source.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(target))
    )
    spark.sql(f"ALTER TABLE delta.`{target}` CLUSTER BY ({', '.join(CLUSTER_COLUMNS)})")
    # Session conf, so set it only around this OPTIMIZE and restore it after.
    previous = spark.conf.get(OPTIMIZE_MAX_FILE_SIZE_CONF, None)
    if max_file_size is not None:
        spark.conf.set(OPTIMIZE_MAX_FILE_SIZE_CONF, str(max_file_size))
    try:
        metrics = (
            spark.sql(f"OPTIMIZE delta.`{target}`")
            .select("metrics.numFilesAdded", "metrics.numFilesRemoved")
            .first()
        )
    finally:
        if previous is None:
            spark.conf.unset(OPTIMIZE_MAX_FILE_SIZE_CONF)
        else:
            spark.conf.set(OPTIMIZE_MAX_FILE_SIZE_CONF, previous)
    print(
        f"[{name}] OPTIMIZE: {metrics['numFilesRemoved']} files removed, "
        f"{metrics['numFilesAdded']} added"
    )

    clustering = describe_detail(spark, target)["clusteringColumns"]
    if list(clustering or []) != CLUSTER_COLUMNS:
        raise RuntimeError(
            f"[{name}] clusteringColumns is {clustering}, expected {CLUSTER_COLUMNS}"
        )
    print(f"[{name}] clusteringColumns: {clustering}")


def build_clustered_small_files(spark: SparkSession, target: Path) -> None:
    build_clustered(spark, target, max_file_size=D_MAX_FILE_SIZE)


def timed_build(spark: SparkSession, name: str, build, target: Path) -> float:
    spark.sparkContext.setJobDescription(f"{name} build")
    start = time.perf_counter()
    build(spark, target)
    seconds = time.perf_counter() - start
    spark.sparkContext.setJobDescription(None)
    print(f"[{name}] build: {seconds:.1f} s")
    return seconds


# ---------- layout metrics ----------


def describe_detail(spark: SparkSession, path: Path):
    return spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()


def file_sizes(spark: SparkSession, path: Path) -> list[int]:
    """Sizes of the data files in the current table version (local filesystem)."""
    files = spark.read.format("delta").load(str(path)).inputFiles()
    return [os.path.getsize(unquote(urlparse(f).path)) for f in files]


def file_station_ranges(spark: SparkSession, path: Path) -> DataFrame:
    """One row per data file of the current version: station_min, station_max.

    Read from the AddFile actions of the Delta log, i.e. the per-file stats that
    data skipping uses. DeltaLog is Delta's internal Scala API (no public Python
    API exposes per-file stats); it works on delta-spark 4.3.1. In a table
    partitioned by station (B), station is not in the stats but in partitionValues.
    """
    jvm = spark._jvm
    snapshot = jvm.org.apache.spark.sql.delta.DeltaLog.forTable(
        spark._jsparkSession, str(path)
    ).update(False, jvm.scala.Option.empty(), jvm.scala.Option.empty())
    files = DataFrame(snapshot.allFiles().toDF(), spark)
    stats = F.from_json(
        "stats",
        "minValues STRUCT<station: INT>, maxValues STRUCT<station: INT>",
    )
    partition_station = F.col("partitionValues")["station"].cast("int")
    return files.select(
        F.coalesce(stats["minValues"]["station"], partition_station).alias(
            "station_min"
        ),
        F.coalesce(stats["maxValues"]["station"], partition_station).alias(
            "station_max"
        ),
    )


def files_covering(ranges: DataFrame, stations: list[int]) -> dict[int, int]:
    """Files that cannot be skipped for `station = s`; a file without stats counts."""
    row = ranges.agg(
        *[
            F.count_if(
                F.col("station_min").isNull()
                | F.col("station_max").isNull()
                | F.lit(s).between(F.col("station_min"), F.col("station_max"))
            ).alias(str(s))
            for s in stations
        ]
    ).first()
    return {s: row[str(s)] for s in stations}


def collect_metrics(spark: SparkSession, layout: LayoutResult) -> None:
    detail = describe_detail(spark, layout.path)
    sizes = file_sizes(spark, layout.path)
    if len(sizes) != detail["numFiles"]:
        raise RuntimeError(
            f"[{layout.name}] {len(sizes)} files listed, "
            f"DESCRIBE DETAIL says {detail['numFiles']}"
        )
    layout.num_files = detail["numFiles"]
    layout.size_bytes = detail["sizeInBytes"]
    layout.file_min = min(sizes)
    layout.file_median = statistics.median(sizes)
    layout.file_max = max(sizes)

    ranges = file_station_ranges(spark, layout.path)
    log_files = ranges.count()
    if log_files != layout.num_files:
        raise RuntimeError(
            f"[{layout.name}] {log_files} files in the Delta log, "
            f"DESCRIBE DETAIL says {layout.num_files}"
        )
    layout.files_covering = files_covering(ranges, [STATION, STATION_MEDIAN])


# ---------- queries ----------


def run_query(spark: SparkSession, query: str, table: Path) -> None:
    sql = QUERIES[query].format(table=table, labels=LABELS, **PARAMS[query])
    df = spark.sql(sql)
    if query == "Q3":
        rows = df.collect()
        if not rows:
            raise RuntimeError("Q3 returned no rows")
    else:
        # Runs the whole plan (scan, filter, sort) without moving rows to the driver.
        df.write.format("noop").mode("overwrite").save()


def time_query(spark: SparkSession, layout: str, query: str, table: Path) -> float:
    sc = spark.sparkContext
    runs = []
    for i in range(WARMUP_RUNS + MEASURED_RUNS):
        warmup = i < WARMUP_RUNS
        label = "warm-up" if warmup else f"run {i - WARMUP_RUNS + 1}"
        sc.setJobDescription(f"{layout} {query} {label}")
        start = time.perf_counter()
        run_query(spark, query, table)
        seconds = time.perf_counter() - start
        if not warmup:
            runs.append(seconds)
    sc.setJobDescription(None)
    median = statistics.median(runs)
    print(
        f"[{layout}] {query}: median {median:.2f} s "
        f"(runs: {', '.join(f'{s:.2f}' for s in runs)})"
    )
    return median


# ---------- report ----------


def mib(n: float) -> str:
    return f"{n / 2**20:,.1f}"


def environment(spark: SparkSession) -> dict[str, str]:
    return {
        "Machine cores (os.cpu_count)": str(os.cpu_count()),
        "Spark master": spark.sparkContext.master,
        "Default parallelism": str(spark.sparkContext.defaultParallelism),
        "Driver memory": spark.conf.get("spark.driver.memory"),
        "Spark": spark.version,
        "Delta (delta-spark)": version("delta-spark"),
    }


def write_report(spark: SparkSession, layouts: list[LayoutResult]) -> None:
    lines = [
        "# Silver layout benchmark (W2S3)",
        "",
        (
            f"Generated by `jobs/benchmark_layouts.py` on {date.today().isoformat()}. "
            "Rerunning the job overwrites this file."
        ),
        "",
        "## Environment",
        "",
        "| | |",
        "|---|---|",
        *[f"| {k} | {v} |" for k, v in environment(spark).items()],
        "",
        "## Setup",
        "",
        "Table: silver `train_measurements` (train only).",
        "",
        *[f"- **{lay.name}**: {lay.description}" for lay in layouts],
        "",
        (
            f"- Q1: one station's measurements, `station = {STATION}` "
            "(L3 S30, the station with the most measurements: 30.6% of the rows; "
            "worst case for skipping)."
        ),
        (
            f"- Q1b: same query, `station = {STATION_MEDIAN}` "
            "(L0 S6, a median-sized station: 0.47% of the rows; the typical case)."
        ),
        (
            f"- Q2: one part's history, `part_id = {PART_ID}` "
            "(23 stations, the most any train part visits)."
        ),
        "- Q3: failure rate per station, no filter (control query).",
        "",
        (
            f"Each (layout, query) pair: {WARMUP_RUNS} warm-up run + {MEASURED_RUNS} measured "
            "runs, median reported. Q1, Q1b and Q2 run to completion with a `noop` write; "
            "Q3 is collected."
        ),
        "",
        (
            "> **Note:** all timings are warm-cache numbers. The warm-up run loads the files "
            "into the OS page cache and the Delta log into Spark's snapshot cache, so the "
            "measured runs show little or no cold disk I/O."
        ),
        "",
        "## Results",
        "",
        (
            "| Layout | numFiles | Size (MiB) | File size min / median / max (MiB) "
            "| Q1 (s) | Q1b (s) | Q2 (s) | Q3 (s) | Build (s) |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for lay in layouts:
        q = lay.query_s or {}
        build = "existing" if lay.build_s is None else f"{lay.build_s:.1f}"
        lines.append(
            f"| {lay.name} | {lay.num_files:,} | {mib(lay.size_bytes)} "
            f"| {mib(lay.file_min)} / {mib(lay.file_median)} / {mib(lay.file_max)} "
            f"| {q['Q1']:.2f} | {q['Q1b']:.2f} | {q['Q2']:.2f} | {q['Q3']:.2f} "
            f"| {build} |"
        )
    lines += [
        "",
        "## Clustering evidence: files whose station range covers the filter",
        "",
        (
            "Per-file `[min, max]` of `station` from the Delta log stats (the numbers "
            "data skipping uses; for B the partition value). A file whose range "
            "covers the station cannot be skipped. `clusteringColumns` only proves "
            "the metadata; this ratio shows whether the data was actually clustered."
        ),
        "",
        f"| Layout | station = {STATION} (Q1) | station = {STATION_MEDIAN} (Q1b) |",
        "|---|---:|---:|",
        *[
            f"| {lay.name} "
            f"| {cov[STATION]:,} / {lay.num_files:,} "
            f"| {cov[STATION_MEDIAN]:,} / {lay.num_files:,} |"
            for lay in layouts
            for cov in [lay.files_covering or {}]
        ],
        "",
        (
            "Files actually read per query (from the Spark UI): "
            f"[{UI_REPORT.name}]({UI_REPORT.name})."
        ),
        "",
    ]
    REPORT.write_text("\n".join(lines))
    print(f"\nReport written to {REPORT.relative_to(ROOT_DIR)}")
    write_ui_template(layouts)


def write_ui_template(layouts: list[LayoutResult]) -> None:
    """Create the hand-filled Spark UI table once; never overwrite it."""
    if UI_REPORT.exists():
        print(f"{UI_REPORT.relative_to(ROOT_DIR)} exists, left untouched")
        return
    lines = [
        "# Silver layout benchmark: files read (Spark UI)",
        "",
        (
            "Filled in by hand; `jobs/benchmark_layouts.py` creates this file only when "
            "it is missing and never overwrites it. Generated numbers: "
            "[benchmark.md](benchmark.md)."
        ),
        "",
        (
            '"number of files read" on the scan node, SQL tab, one measured run '
            '(job description e.g. "C Q1b run 1").'
        ),
        "",
        "| Layout | Q1 | Q1b | Q2 |",
        "|---|---:|---:|---:|",
        *[f"| {lay.name} | | | |" for lay in layouts],
        "",
    ]
    UI_REPORT.write_text("\n".join(lines))
    print(f"Template written to {UI_REPORT.relative_to(ROOT_DIR)}")


# ---------- main ----------


def main(hold_ui: bool) -> None:
    spark = get_spark("linewerk-benchmark-layouts")
    try:
        layouts = [
            LayoutResult("A", "existing table, no partitioning", SOURCE, None),
            LayoutResult(
                "B",
                '`partitionBy("station")`',
                BENCHMARK_DIR / "B",
                timed_build(spark, "B", build_partitioned, BENCHMARK_DIR / "B"),
            ),
            LayoutResult(
                "C",
                "liquid clustering `(station, part_id)` + `OPTIMIZE`",
                BENCHMARK_DIR / "C",
                timed_build(spark, "C", build_clustered, BENCHMARK_DIR / "C"),
            ),
            LayoutResult(
                "D",
                "liquid clustering `(station, part_id)` + `OPTIMIZE` with "
                f"`optimize.maxFileSize` = {D_MAX_FILE_SIZE // 2**20} MiB",
                BENCHMARK_DIR / "D",
                timed_build(
                    spark, "D", build_clustered_small_files, BENCHMARK_DIR / "D"
                ),
            ),
        ]

        for layout in layouts:
            collect_metrics(spark, layout)
            print(
                f"[{layout.name}] {layout.num_files:,} files, "
                f"{mib(layout.size_bytes)} MiB, files covering station "
                + ", ".join(
                    f"{s}: {n}/{layout.num_files}"
                    for s, n in (layout.files_covering or {}).items()
                )
            )
            layout.query_s = {
                q: time_query(spark, layout.name, q, layout.path) for q in QUERIES
            }

        write_report(spark, layouts)

        if hold_ui:
            input("\nSpark UI at http://localhost:4040 - press Enter to stop Spark ")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--hold-ui", action="store_true", help="keep the Spark UI open until Enter"
    )
    main(parser.parse_args().hold_ui)
