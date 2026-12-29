"""Glue job: merge validated order lines into Iceberg tables and rebuild the reports.

Runs on AWS Glue and on a laptop. Only the catalog settings and paths differ.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

ORDER_LINES = """
    order_line_id string, supplier_id string, po_number string, line_number int, sku string,
    quantity_ordered int, quantity_shipped int, unit_price decimal(12,2), order_date date,
    promised_date date, shipped_date date, file_date date, source_file string
"""
AUDIT = "source_file string, file_date date, rows_accepted long"


def read_since(spark: SparkSession, path: str, schema: str, since: str | None) -> DataFrame:
    """Read JSON folders partitioned by file_date. The filter skips folders before `since`."""
    frame = spark.read.schema(schema).json(path)
    return frame.where(F.col("file_date") >= F.lit(since).cast("date")) if since else frame


def check_nothing_lost(lines: DataFrame, audit: DataFrame) -> None:
    """Stop if any file holds a different number of rows than the ingestion step wrote."""
    counts = lines.groupBy("source_file").agg(F.count("*").alias("rows_found"))
    problems = (
        audit.join(counts, "source_file", "full")
        .where(
            F.coalesce("rows_accepted", F.lit(-1))
            != F.coalesce("rows_found", F.when(F.col("rows_accepted") >= 0, 0).otherwise(-2))
        )
        .select("source_file", "rows_accepted", "rows_found")
        .take(5)
    )
    if problems:
        raise ValueError(f"Row counts do not match the audit files: {problems}")


def latest_version(lines: DataFrame) -> DataFrame:
    """Keep the newest row for each order line."""
    newest = Window.partitionBy("order_line_id").orderBy(F.desc("file_date"))
    return lines.withColumn("_rank", F.row_number().over(newest)).where("_rank = 1").drop("_rank")


def supplier_scorecard(lines: DataFrame) -> DataFrame:
    """Monthly delivery performance for each supplier, compared with the month before."""
    shipped = F.col("shipped_date").isNotNull()
    on_time = F.col("shipped_date") <= F.col("promised_date")
    monthly = (
        lines.withColumn("order_month", F.trunc("order_date", "month"))
        .groupBy("supplier_id", "order_month")
        .agg(
            F.count("*").alias("order_lines"),
            F.count(F.when(~shipped, 1)).alias("open_lines"),
            F.round(F.avg(F.when(shipped, on_time.cast("int"))) * 100, 1).alias("on_time_pct"),
            F.round(
                F.sum(F.when(shipped, F.col("quantity_shipped")))
                / F.sum(F.when(shipped, F.col("quantity_ordered")))
                * 100,
                1,
            ).alias("fill_rate_pct"),
            F.sum(F.col("quantity_shipped") * F.col("unit_price"))
            .cast("decimal(18,2)")
            .alias("shipped_value"),
        )
    )
    by_supplier = Window.partitionBy("supplier_id").orderBy("order_month")
    by_month = Window.partitionBy("order_month").orderBy(F.desc_nulls_last("on_time_pct"))
    return monthly.withColumn(
        "on_time_change", F.round(F.col("on_time_pct") - F.lag("on_time_pct").over(by_supplier), 1)
    ).withColumn("on_time_rank", F.rank().over(by_month))


def category_spend(lines: DataFrame, products: DataFrame) -> DataFrame:
    """Shipped value by product category. The small product table is broadcast."""
    return (
        lines.join(F.broadcast(products.select("sku", "category")), "sku", "left")
        .withColumn("category", F.coalesce("category", F.lit("Unknown")))
        .groupBy("category", F.trunc("order_date", "month").alias("order_month"))
        .agg(
            F.sum(F.col("quantity_shipped") * F.col("unit_price"))
            .cast("decimal(18,2)")
            .alias("shipped_value")
        )
    )


def merge_order_lines(spark: SparkSession, lines: DataFrame, table: str) -> None:
    """Insert new order lines and update known ones, ignoring anything older."""
    spark.sql(
        f"create table if not exists {table} ({ORDER_LINES}) "
        "using iceberg partitioned by (month(order_date)) "
        "tblproperties ('format-version' = '2')"
    )
    lines.createOrReplaceTempView("incoming_lines")
    spark.sql(
        f"""
        merge into {table} as target
        using incoming_lines as source
        on target.order_line_id = source.order_line_id
        when matched and source.file_date >= target.file_date then update set *
        when not matched then insert *
        """
    )


def run(spark: SparkSession, root: str, database: str, since: str | None = None) -> None:
    lines = read_since(spark, f"{root}/validated", ORDER_LINES, since).cache()
    audit = read_since(spark, f"{root}/audit", AUDIT, since)
    check_nothing_lost(lines, audit)

    order_lines = f"{database}.order_lines"
    spark.sql(f"create namespace if not exists {database}")
    merge_order_lines(spark, latest_version(lines), order_lines)

    current = spark.table(order_lines)
    products = spark.read.option("header", True).csv(f"{root}/reference/products.csv")
    reports = {
        "supplier_scorecard": supplier_scorecard(current),
        "category_spend": category_spend(current, products),
    }
    for name, report in reports.items():
        report.writeTo(f"{database}.{name}").using("iceberg").createOrReplace()

    # Spark reuses cached data by path, so a later run would miss new files without this.
    lines.unpersist()


def maintain(spark: SparkSession, catalog: str, table: str) -> None:
    """Combine small files, which merges create over time."""
    spark.sql(f"call {catalog}.system.rewrite_data_files(table => '{table}')")


def main() -> None:
    # Glue adds arguments of its own, so unknown ones are ignored.
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--data_root", required=True)
    parser.add_argument("--catalog", default="glue_catalog")
    parser.add_argument("--database", required=True)
    parser.add_argument("--since", help="only read files dated on or after YYYY-MM-DD")
    args, _ = parser.parse_known_args()

    spark = SparkSession.builder.getOrCreate()
    run(spark, args.data_root, f"{args.catalog}.{args.database}", args.since)
    maintain(spark, args.catalog, f"{args.database}.order_lines")


if __name__ == "__main__":
    main()
