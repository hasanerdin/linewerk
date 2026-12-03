from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CORRUPT_RECORD_COLUMN = "_corrupt_record"
SOURCE_FILE_COLUMN = "_source_file"
INGESTED_AT_COLUMN = "_ingested_at"

# Columns that bronze adds to the source columns.
BRONZE_METADATA_COLUMNS = {
    CORRUPT_RECORD_COLUMN,
    SOURCE_FILE_COLUMN,
    INGESTED_AT_COLUMN,
}


def bronze_schema(base: StructType) -> StructType:
    """Return a copy of base with a trailing corrupt-record column."""
    # StructType.add() would mutate base, so build a new one.
    return StructType(
        [*base.fields, StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
    )


def read_raw_csv(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    """Read a raw CSV; malformed rows are kept, with the raw line in _corrupt_record."""
    return spark.read.csv(
        str(path),
        header=True,
        schema=schema,
        mode="PERMISSIVE",
        columnNameOfCorruptRecord=CORRUPT_RECORD_COLUMN,
    )


def add_lineage(df: DataFrame) -> DataFrame:
    """Append _source_file and _ingested_at. df must be read directly from files."""
    # _metadata is a hidden column: "*" does not include it, so select it by name.
    return df.select(
        "*",
        F.col("_metadata.file_name").alias(SOURCE_FILE_COLUMN),
        F.current_timestamp().alias(INGESTED_AT_COLUMN),
    )


def write_bronze(df: DataFrame, path: Path) -> None:
    """Replace the Delta table at path, so a rerun gives the same table."""
    df.write.format("delta").mode("overwrite").save(str(path))
