import pytest
from delta.tables import DeltaTable

from linewerk.ingest.bronze import (
    add_lineage,
    bronze_schema,
    read_raw_csv,
    write_bronze,
)
from linewerk.ingest.schema import build_schema, schema_for_file

HEADER = "Id,L0_S0_F0,L0_S0_F1,Response"


@pytest.fixture
def read_fixture(spark, tmp_path):
    """Write rows to a small CSV and read it the way the job does."""

    def _read(*rows: str):
        path = tmp_path / "fixture.csv"
        path.write_text("\n".join([HEADER, *rows]) + "\n")
        return read_raw_csv(spark, path, bronze_schema(schema_for_file(path)))

    return _read


def test_bronze_schema_appends_column_without_mutating_base():
    base = build_schema(HEADER.split(","))

    result = bronze_schema(base)

    assert result.fieldNames() == [*HEADER.split(","), "_corrupt_record"]
    assert base.fieldNames() == HEADER.split(",")


def test_bad_double_is_kept_as_corrupt_record(read_fixture):
    df = read_fixture("1,0.1,0.2,0", "2,abc,0.4,1", "3,,0.6,0")

    rows = {r["Id"]: r for r in df.collect()}

    assert len(rows) == 3
    assert rows[2]["_corrupt_record"] == "2,abc,0.4,1"
    assert rows[2]["L0_S0_F0"] is None
    assert rows[2]["L0_S0_F1"] == 0.4  # the other fields survive
    assert rows[1]["_corrupt_record"] is None
    assert rows[3]["_corrupt_record"] is None  # an empty field is not corrupt


def test_row_with_missing_token_is_corrupt(read_fixture, tmp_path, spark):
    df = read_fixture("1,0.1,0.2,0", "2,0.3,0.4")

    # Count after the Delta round trip, as the job does.
    target = tmp_path / "bronze"
    write_bronze(add_lineage(df), target)
    table = spark.read.format("delta").load(str(target))

    corrupt = table.where("_corrupt_record IS NOT NULL").collect()
    assert table.count() == 2
    assert [r["_corrupt_record"] for r in corrupt] == ["2,0.3,0.4"]


def test_add_lineage_appends_two_columns(read_fixture):
    df = read_fixture("1,0.1,0.2,0")

    result = add_lineage(df)

    assert result.columns == [*df.columns, "_source_file", "_ingested_at"]
    row = result.first()
    assert row["_source_file"] == "fixture.csv"
    assert row["_ingested_at"] is not None


def test_write_bronze_is_idempotent(read_fixture, tmp_path, spark):
    df = add_lineage(read_fixture("1,0.1,0.2,0", "2,0.3,0.4,1"))
    target = tmp_path / "bronze"

    write_bronze(df, target)
    write_bronze(df, target)

    # The row count proves idempotency: an append would give 4 rows.
    assert spark.read.format("delta").load(str(target)).count() == 2
    # Two versions, both overwrites: the second run replaced the data, not skipped it.
    history = DeltaTable.forPath(spark, str(target)).history().collect()
    assert [h["operationParameters"]["mode"] for h in history] == ["Overwrite"] * 2
