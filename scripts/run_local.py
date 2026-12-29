"""Run the whole pipeline on a laptop, with folders in place of S3 and Glue."""

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "jobs"), str(ROOT / "scripts")]

from pyspark.sql import SparkSession  # noqa: E402

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1"


def local_spark(warehouse: Path) -> SparkSession:
    """Start Spark with an Iceberg catalog named `lake` that is stored in a folder."""
    return (
        SparkSession.builder.master("local[2]")
        .appName("supplier-lakehouse")
        .config("spark.jars.packages", ICEBERG)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(warehouse))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def ingest_folder(data: Path, through: str = "9999-12-31") -> dict[str, int]:
    """Do locally what the Lambda function does for each file in S3."""
    from ingest.handler import output_files

    totals = {"rows_read": 0, "rows_accepted": 0, "rows_rejected": 0}
    for path in sorted(data.glob("incoming/supplier=*/*")):
        if path.stem > through:
            continue
        files, audit = output_files(path.relative_to(data).as_posix(), path.read_text("utf-8"))
        for name, body in files.items():
            (data / name).parent.mkdir(parents=True, exist_ok=True)
            (data / name).write_bytes(body)
        for field in totals:
            totals[field] += audit[field]
    return totals


def main() -> None:
    from build_lakehouse import maintain, run
    from generate_data import generate

    data = ROOT / "data"
    shutil.rmtree(data, ignore_errors=True)
    generate(data)
    shutil.copytree(ROOT / "reference", data / "reference")
    print(ingest_folder(data))

    spark = local_spark(data / "warehouse")
    run(spark, str(data), "lake.supply")
    maintain(spark, "lake", "supply.order_lines")
    spark.table("lake.supply.supplier_scorecard").orderBy("order_month", "on_time_rank").show(30)
    spark.table("lake.supply.category_spend").groupBy("category").sum("shipped_value").show()
    print("order lines:", spark.table("lake.supply.order_lines").count())


if __name__ == "__main__":
    main()
