from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from delta.tables import DeltaTable


# INIT
def init_spark():
    return SparkSession.builder \
        .appName("Gold_SCD2") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .enableHiveSupport() \
        .getOrCreate()


def create_gold_db(spark):
    spark.sql("""
        CREATE DATABASE IF NOT EXISTS gold
        LOCATION 'hdfs://23133074-master:9000/user/hive/external/gold.db'
    """)


# LOAD CLEAN
def load_clean_tables(spark):
    return {
        "customers": spark.table("silver.customers_clean"),
        "orders": spark.table("silver.orders_clean"),
        "order_items": spark.table("silver.order_items_clean"),
        "payments": spark.table("silver.payments_clean"),
        "reviews": spark.table("silver.reviews_clean"),
        "products": spark.table("silver.products_clean"),
        "sellers": spark.table("silver.sellers_clean")
    }


# SCD TYPE 2 GENERIC
def scd2_upsert(spark, df, table_name, business_key, compare_cols):

    df = df.dropDuplicates([business_key])

    # nếu bảng chưa tồn tại → tạo mới
    if not spark.catalog.tableExists(f"gold.{table_name}"):
        df_init = df \
            .withColumn("start_date", current_date()) \
            .withColumn("end_date", lit(None).cast("date")) \
            .withColumn("is_current", lit(1))

        df_init.write.format("delta").saveAsTable(f"gold.{table_name}")
        return

    dim = DeltaTable.forName(spark, f"gold.{table_name}")

    # condition detect change
    change_condition = " OR ".join([
        f"target.{c} <> source.{c}" for c in compare_cols
    ])

    # SOURCE FOR MERGE (duplicate rows to handle insert + update)
    source_df = df.alias("source")

    dim.alias("target").merge(
        source_df,
        f"target.{business_key} = source.{business_key} AND target.is_current = 1"
    ) \
    .whenMatchedUpdate(
        condition=change_condition,
        set={
            "end_date": "current_date()",
            "is_current": "0"
        }
    ) \
    .whenNotMatchedInsert(
        values={
            **{col: f"source.{col}" for col in df.columns},
            "start_date": "current_date()",
            "end_date": "NULL",
            "is_current": "1"
        }
    ) \
    .execute()

# DIM BUILD (SOURCE)
def build_dim_customer(df):
    return df.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state"
    ).dropDuplicates(["customer_id"])


def build_dim_product(df):
    return df.select(
        "product_id",
        "product_category_name",
        "product_weight_g"
    ).dropDuplicates(["product_id"])


def build_dim_seller(df):
    return df.select(
        "seller_id",
        "seller_city",
        "seller_state"
    ).dropDuplicates(["seller_id"])


def build_dim_date(df):
    return df.select(
        to_date("order_purchase_timestamp").alias("date")
    ).dropDuplicates() \
    .withColumn("date_id", date_format("date", "yyyyMMdd").cast("int")) \
    .withColumn("year", year("date")) \
    .withColumn("month", month("date")) \
    .withColumn("day", dayofmonth("date")) \
    .withColumn("day_of_week", dayofweek("date")) \
    .withColumn("is_weekend",
        when(dayofweek("date").isin(1,7),1).otherwise(0)
    )


# FACT (SCD AWARE)
def build_fact_sales(spark, tables):

    orders = tables["orders"]
    items = tables["order_items"]
    payments = tables["payments"]
    reviews = tables["reviews"]

    # FIX FAN-OUT
    pay_agg = payments.groupBy("order_id") \
        .agg(sum("payment_value").alias("payment_value"))

    review_agg = reviews.select("order_id", "review_score")

    fact = items.alias("oi") \
        .join(orders.alias("o"), col("oi.order_id") == col("o.order_id")) \
        .join(pay_agg.alias("p"), col("oi.order_id") == col("p.order_id"), "left") \
        .join(review_agg.alias("r"), col("oi.order_id") == col("r.order_id"), "left")

    fact = fact.withColumn(
        "order_date",
        to_date(col("o.order_purchase_timestamp"))
    )

    # LOAD DIM SCD
    dim_customer = spark.table("gold.dim_customer")
    dim_product = spark.table("gold.dim_product")
    dim_seller = spark.table("gold.dim_seller")

    # JOIN SCD (TIME-BASED)
    fact = fact \
        .join(dim_customer.alias("dc"),
            (col("o.customer_id") == col("dc.customer_id")) &
            (col("order_date") >= col("dc.start_date")) &
            (
                (col("order_date") < col("dc.end_date")) |
                col("dc.end_date").isNull()
            ),
            "left"
        ) \
        .join(dim_product.alias("dp"),
            (col("oi.product_id") == col("dp.product_id")) &
            (col("order_date") >= col("dp.start_date")) &
            (
                (col("order_date") < col("dp.end_date")) |
                col("dp.end_date").isNull()
            ),
            "left"
        ) \
        .join(dim_seller.alias("ds"),
            (col("oi.seller_id") == col("ds.seller_id")) &
            (col("order_date") >= col("ds.start_date")) &
            (
                (col("order_date") < col("ds.end_date")) |
                col("ds.end_date").isNull()
            ),
            "left"
        )

    # DATE KEY
    fact = fact.withColumn(
        "date_id",
        date_format(col("o.order_purchase_timestamp"), "yyyyMMdd").cast("int")
    )

    # KPI
    fact = fact.withColumn(
        "delivery_days",
        datediff(
            col("o.order_delivered_customer_date"),
            col("o.order_purchase_timestamp")
        )
    )

    return fact.select(
        col("oi.order_id").alias("order_id"),
        col("oi.order_item_id").alias("order_item_id"),

        # dùng business key + SCD tracking
        col("o.customer_id").alias("customer_id"),
        col("oi.product_id").alias("product_id"),
        col("oi.seller_id").alias("seller_id"),
        col("date_id"),

        col("o.order_status"),
        col("o.order_purchase_timestamp"),
        col("o.order_approved_at"),
        col("o.order_delivered_carrier_date"),
        col("o.order_delivered_customer_date"),
        col("o.order_estimated_delivery_date"),
        col("o.delivery_delay_flag"),

        col("oi.price").alias("sales_amount"),
        col("oi.freight_value"),
        col("p.payment_value").alias("payment_value"),
        col("r.review_score").alias("review_score"),
        col("delivery_days")
    )


# SAVE
def save_table(df, table_name, mode="overwrite"):
    full_table_name = table_name if "." in table_name else f"gold.{table_name}"
    df.write.format("delta") \
        .mode(mode) \
        .saveAsTable(full_table_name)


# MAIN
def main():
    spark = init_spark()
    create_gold_db(spark)

    tables = load_clean_tables(spark)

    # BUILD DIM SOURCE
    dim_customer_src = build_dim_customer(tables["customers"])
    dim_product_src = build_dim_product(tables["products"])
    dim_seller_src = build_dim_seller(tables["sellers"])

    # APPLY SCD2
    scd2_upsert(spark, dim_customer_src, "dim_customer",
            "customer_id", ["customer_city", "customer_state"])

    scd2_upsert(spark, dim_product_src, "dim_product",
            "product_id", ["product_category_name", "product_weight_g"])

    scd2_upsert(spark, dim_seller_src, "dim_seller",
            "seller_id", ["seller_city", "seller_state"])
    # DIM DATE (overwrite OK)
    dim_date = build_dim_date(tables["orders"])
    save_table(dim_date, "gold.dim_date")

    # FACT
    fact_sales = build_fact_sales(spark, tables)
    save_table(fact_sales, "gold.fact_sales")

    print("=== GOLD SCD2 DONE ===")
    spark.stop()


if __name__ == "__main__":
    main()