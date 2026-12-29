"""End-to-end test with real Iceberg tables, stored in a temporary folder."""

import shutil
from pathlib import Path

import pytest

from build_lakehouse import maintain, run
from generate_data import generate
from run_local import ingest_folder

pytestmark = pytest.mark.iceberg
REPORTS = ("order_lines", "supplier_scorecard", "category_spend")


def rows(spark, database, table):
    return sorted(map(str, spark.table(f"{database}.{table}").collect()))


def test_incremental_runs_match_one_full_run(spark, tmp_path):
    data = tmp_path / "data"
    generate(data, orders_per_week=4)
    shutil.copytree(Path("reference"), data / "reference")

    ingest_folder(data, through="2026-03-29")
    run(spark, str(data), "lake.steps")
    halfway = spark.table("lake.steps.order_lines").count()

    ingest_folder(data)
    run(spark, str(data), "lake.steps", since="2026-04-05")
    run(spark, str(data), "lake.full")
    assert spark.table("lake.steps.order_lines").count() > halfway
    for table in REPORTS:
        assert rows(spark, "lake.steps", table) == rows(spark, "lake.full", table)

    # Loading old files again, and compacting, must not change anything.
    before = rows(spark, "lake.steps", "order_lines")
    run(spark, str(data), "lake.steps")
    maintain(spark, "lake", "steps.order_lines")
    assert rows(spark, "lake.steps", "order_lines") == before


def test_older_file_does_not_overwrite_newer_data(spark, tmp_path):
    data = tmp_path / "data"
    generate(data, orders_per_week=4)
    shutil.copytree(Path("reference"), data / "reference")
    ingest_folder(data)
    run(spark, str(data), "lake.late")
    shipped = spark.table("lake.late.order_lines").where("shipped_date is not null").count()

    for folder in ("validated", "audit"):
        for path in (data / folder).glob("file_date=*"):
            if path.name > "file_date=2026-02-01":
                shutil.rmtree(path)
    run(spark, str(data), "lake.late")
    after = spark.table("lake.late.order_lines").where("shipped_date is not null").count()
    assert after == shipped
