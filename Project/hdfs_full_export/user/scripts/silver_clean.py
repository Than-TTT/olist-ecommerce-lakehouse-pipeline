from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lower, trim, to_date, year, month, when, coalesce, expr
)

spark = SparkSession.builder \
    .appName("Silver Clean Only") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Tạo database silver 
spark.sql("""
CREATE DATABASE IF NOT EXISTS silver
LOCATION 'hdfs://23133074-master:9000/user/hive/external/silver.db'
""")

BASE_BRONZE = "hdfs:///user/hive/external/bronze.db"
BASE_SILVER = "hdfs:///user/hive/external/silver.db"


# =========================
# HÀM PARSE
# =========================
def parse_multi_timestamp(column_name: str):
    return coalesce(
        expr(f"try_to_timestamp({column_name}, 'yyyy-MM-dd HH:mm:ss')"),
        expr(f"try_to_timestamp({column_name}, 'M/d/yyyy H:mm')"),
        expr(f"try_to_timestamp({column_name}, 'M/d/yyyy H:mm:ss')"),
        expr(f"try_to_timestamp({column_name}, 'yyyy-MM-dd')")
    )

def safe_int(column_name: str):
    return expr(f"try_cast({column_name} as int)")

def safe_double(column_name: str):
    return expr(f"try_cast({column_name} as double)")


# =========================
# ĐỌC BRONZE
# =========================
customers = spark.read.format("delta").load(f"{BASE_BRONZE}/customers")
orders = spark.read.format("delta").load(f"{BASE_BRONZE}/orders")
order_items = spark.read.format("delta").load(f"{BASE_BRONZE}/order_items")
payments = spark.read.format("delta").load(f"{BASE_BRONZE}/payments")
reviews = spark.read.format("delta").load(f"{BASE_BRONZE}/reviews")
products = spark.read.format("delta").load(f"{BASE_BRONZE}/products")
sellers = spark.read.format("delta").load(f"{BASE_BRONZE}/sellers")


# =========================
# CLEAN TỪNG BẢNG
# =========================
customers_clean = customers.dropDuplicates(["customer_id"]) \
    .filter(col("customer_id").isNotNull()) \
    .withColumn("customer_city", lower(trim(col("customer_city")))) \
    .withColumn("customer_state", lower(trim(col("customer_state"))))

orders_clean = orders.dropDuplicates(["order_id"]) \
    .filter(col("order_id").isNotNull()) \
    .filter(col("customer_id").isNotNull()) \
    .withColumn("order_purchase_timestamp", parse_multi_timestamp("order_purchase_timestamp")) \
    .withColumn("order_approved_at", parse_multi_timestamp("order_approved_at")) \
    .withColumn("order_delivered_carrier_date", parse_multi_timestamp("order_delivered_carrier_date")) \
    .withColumn("order_delivered_customer_date", parse_multi_timestamp("order_delivered_customer_date")) \
    .withColumn("order_estimated_delivery_date", parse_multi_timestamp("order_estimated_delivery_date")) \
    .withColumn("purchase_date", to_date("order_purchase_timestamp")) \
    .withColumn("purchase_year", year("order_purchase_timestamp")) \
    .withColumn("purchase_month", month("order_purchase_timestamp")) \
    .withColumn(
        "delivery_delay_flag",
        when(
            col("order_delivered_customer_date").isNotNull() &
            col("order_estimated_delivery_date").isNotNull() &
            (col("order_delivered_customer_date") > col("order_estimated_delivery_date")),
            1
        ).otherwise(0)
    )

order_items_clean = order_items.dropDuplicates(["order_id", "order_item_id"]) \
    .filter(col("order_id").isNotNull()) \
    .filter(col("product_id").isNotNull()) \
    .filter(col("seller_id").isNotNull()) \
    .withColumn("order_item_id", safe_int("order_item_id")) \
    .withColumn("shipping_limit_date", parse_multi_timestamp("shipping_limit_date")) \
    .withColumn("price", safe_double("price")) \
    .withColumn("freight_value", safe_double("freight_value"))

payments_clean = payments.dropDuplicates() \
    .filter(col("order_id").isNotNull()) \
    .withColumn("payment_sequential", safe_int("payment_sequential")) \
    .withColumn("payment_installments", safe_int("payment_installments")) \
    .withColumn("payment_value", safe_double("payment_value")) \
    .withColumn("payment_type", lower(trim(col("payment_type"))))

reviews_clean = reviews.dropDuplicates(["review_id"]) \
    .filter(col("review_id").isNotNull()) \
    .filter(col("order_id").isNotNull()) \
    .withColumn("review_score", safe_int("review_score")) \
    .withColumn("review_creation_date", parse_multi_timestamp("review_creation_date")) \
    .withColumn("review_answer_timestamp", parse_multi_timestamp("review_answer_timestamp"))

products_clean = products.dropDuplicates(["product_id"]) \
    .filter(col("product_id").isNotNull()) \
    .withColumn(
        "product_category_name",
        when(col("product_category_name").isNull(), "unknown")
        .otherwise(lower(trim(col("product_category_name"))))
    ) \
    .withColumn("product_name_lenght", safe_int("product_name_lenght")) \
    .withColumn("product_description_lenght", safe_int("product_description_lenght")) \
    .withColumn("product_photos_qty", safe_int("product_photos_qty")) \
    .withColumn("product_weight_g", safe_double("product_weight_g")) \
    .withColumn("product_length_cm", safe_double("product_length_cm")) \
    .withColumn("product_height_cm", safe_double("product_height_cm")) \
    .withColumn("product_width_cm", safe_double("product_width_cm"))

sellers_clean = sellers.dropDuplicates(["seller_id"]) \
    .filter(col("seller_id").isNotNull()) \
    .withColumn("seller_city", lower(trim(col("seller_city")))) \
    .withColumn("seller_state", lower(trim(col("seller_state"))))

# =========================
# GHI 7 BẢNG CLEAN VÀO silver.db
# =========================
def save_silver_table(df, table_name):
    spark.sql(f"DROP TABLE IF EXISTS silver.{table_name}")
    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("path", f"{BASE_SILVER}/{table_name}") \
        .saveAsTable(f"silver.{table_name}")

save_silver_table(customers_clean, "customers_clean")
save_silver_table(orders_clean, "orders_clean")
save_silver_table(order_items_clean, "order_items_clean")
save_silver_table(payments_clean, "payments_clean")
save_silver_table(reviews_clean, "reviews_clean")
save_silver_table(products_clean, "products_clean")
save_silver_table(sellers_clean, "sellers_clean")

print("=== SILVER CLEAN DONE ===")
spark.stop()