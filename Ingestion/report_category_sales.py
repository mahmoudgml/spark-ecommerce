import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    count,
    lit,
    sum as spark_sum,
    to_timestamp,
)
from pyspark.sql.types import DecimalType


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Read-only report of top product categories by item-price total "
            "(before freight) for delivered orders in a half-open [start, end) range."
        )
    )
    parser.add_argument(
        "--start",
        required=True,
        help="Inclusive start date/timestamp (e.g. 2018-01-01 or '2018-01-01 00:00:00').",
    )
    parser.add_argument(
        "--end",
        required=True,
        help="Exclusive end date/timestamp (e.g. 2018-02-01 or '2018-02-01 00:00:00').",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=5,
        help="Number of top categories to display (default: 5).",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    if args.top < 1:
        print("FAIL: --top must be >= 1")
        sys.exit(1)

    spark = (
        SparkSession.builder
        .appName("report-category-sales")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    order_items = spark.read.parquet("Ingestion/silver/order_items")
    orders = spark.read.parquet("Ingestion/silver/orders")
    products = spark.read.parquet("Ingestion/bronze/products").select(
        "product_id", "product_category_name"
    )

    delivered_orders = orders.filter(
        (col("order_purchase_timestamp") >= to_timestamp(lit(args.start)))
        & (col("order_purchase_timestamp") < to_timestamp(lit(args.end)))
        & (col("order_status") == "delivered")
    ).select("order_id", "order_purchase_timestamp", "order_status")

    items_filtered = (
        order_items
        .join(delivered_orders, "order_id", how="inner")
        .withColumn("price_dec", col("price").cast(DecimalType(18, 2)))
    )

    # Check 1: order join must not duplicate (order_id, order_item_id) keys
    stats_before = items_filtered.agg(
        count("*").alias("row_count"),
        spark_sum("price_dec").alias("price_sum"),
    ).first()
    rows_before = stats_before["row_count"]
    sum_before = stats_before["price_sum"]
    distinct_keys_before = items_filtered.select("order_id", "order_item_id").distinct().count()

    print(f"date_range=[{args.start}, {args.end})")
    print(f"delivered_orders={delivered_orders.count()}")
    print(f"check1_rows_before_product_join={rows_before}")
    print(f"check1_distinct_order_id_order_item_id={distinct_keys_before}")
    print(f"check1_price_sum_before_product_join={sum_before}")

    if rows_before != distinct_keys_before:
        print("FAIL: order join duplicated (order_id, order_item_id) keys!")
        spark.stop()
        sys.exit(1)
    print("PASS: Check 1 - order join did not duplicate (order_id, order_item_id) keys")

    # Left join to Bronze products (temporary product dimension)
    items_with_cat = items_filtered.join(products, "product_id", how="left").withColumn(
        "category",
        coalesce(col("product_category_name"), lit("Unknown")),
    )

    # Check 2: product join must preserve item row count and exact decimal item-price sum
    stats_after = items_with_cat.agg(
        count("*").alias("row_count"),
        spark_sum("price_dec").alias("price_sum"),
    ).first()
    rows_after = stats_after["row_count"]
    sum_after = stats_after["price_sum"]

    print(f"check2_rows_after_product_join={rows_after}")
    print(f"check2_price_sum_after_product_join={sum_after}")

    if rows_after != rows_before:
        print(f"FAIL: product join changed row count ({rows_before} -> {rows_after})!")
        spark.stop()
        sys.exit(1)
    if sum_after != sum_before:
        print(f"FAIL: product join changed decimal price sum ({sum_before} -> {sum_after})!")
        spark.stop()
        sys.exit(1)
    print("PASS: Check 2 - product join preserved item row count and exact decimal item-price sum")

    unknown_stats = (
        items_with_cat.filter(col("category") == "Unknown")
        .agg(
            count("*").alias("unknown_items"),
            spark_sum("price_dec").alias("unknown_price_sum"),
        )
        .first()
    )
    print(
        f"unknown_bucket_items={unknown_stats['unknown_items']}, "
        f"unknown_bucket_price_sum={unknown_stats['unknown_price_sum']}"
    )

    print(f"\n=== TOP {args.top} CATEGORIES (DELIVERED, BEFORE FREIGHT) ===")
    (
        items_with_cat
        .groupBy("category")
        .agg(
            spark_sum("price_dec").alias("item_price_total"),
            count("*").alias("item_count"),
        )
        .orderBy(col("item_price_total").desc(), col("item_count").desc(), col("category").asc())
        .show(args.top, truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
