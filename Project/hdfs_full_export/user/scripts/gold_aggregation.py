from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.functions import count_distinct  # FIX


# INIT
def init_spark():
    return SparkSession.builder \
        .appName("Gold_to_Mart") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .enableHiveSupport() \
        .getOrCreate()


# LOAD GOLD TABLES
def load_gold_tables(spark):
    return {
        "fact": spark.table("gold.fact_sales"),
        "dim_product": spark.table("gold.dim_product"),
        "dim_customer": spark.table("gold.dim_customer"),
        "dim_date": spark.table("gold.dim_date")
    }


# SAVE FUNCTION (chuẩn hoá lại)
def save_table(df, name):
    df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"gold.{name}")


# =========================
# PAGE 1 - SALES OVERVIEW
# =========================

def build_kpi_sales(fact):
    return fact.agg(
        sum("sales_amount").alias("gmv"),
        count_distinct("order_id").alias("total_orders")
    ).withColumn(
        "aov",
        col("gmv") / col("total_orders")
    )


def build_kpi_customer(fact, dim_customer):

    # Join để lấy customer_unique_id
    df = fact.join(
        dim_customer.select("customer_id", "customer_unique_id"),
        "customer_id",
        "left"
    )

    # Tính số đơn theo customer thực
    customer_orders = df.groupBy("customer_unique_id") \
        .agg(count_distinct("order_id").alias("num_orders"))

    # Phân loại
    return customer_orders.agg(
        sum(when(col("num_orders") == 1, 1).otherwise(0)).alias("new_customers"),
        sum(when(col("num_orders") > 1, 1).otherwise(0)).alias("returning_customers")
    )


def build_sales_trend(fact, dim_date):
    return fact.join(dim_date, "date_id") \
        .groupBy("year", "month") \
        .agg(
            sum("sales_amount").alias("revenue"),
            count_distinct("order_id").alias("orders")
        ) \
        .orderBy("year", "month")


def build_top_category(fact, dim_product):
    return fact.join(dim_product, "product_id") \
        .groupBy("product_category_name") \
        .agg(
            sum("sales_amount").alias("revenue")
        ) \
        .orderBy(desc("revenue")) \
        .limit(5)


# =========================
# PAGE 2 - OPERATIONS
# =========================

def build_logistics_kpi(fact):
    return fact.agg(
        avg("delivery_days").alias("avg_delivery_days"),
        avg(
            when(col("delivery_delay_flag") == 1, 1).otherwise(0)
        ).alias("late_delivery_rate"),
        avg("freight_value").alias("avg_shipping_cost")
    )


def build_review_distribution(fact):
    return fact.groupBy("review_score") \
        .agg(count("*").alias("num_reviews")) \
        .orderBy("review_score")


def build_delay_vs_review(fact):
    return fact.withColumn(
        "delay_group",
        when(col("delivery_days") <= 3, "fast")
        .when(col("delivery_days") <= 7, "medium")
        .otherwise("slow")
    ).groupBy("delay_group", "review_score") \
     .agg(count("*").alias("num_orders"))


def build_shipping_analysis(fact, dim_product):
    return fact.join(dim_product, "product_id") \
        .groupBy("product_id", "product_category_name") \
        .agg(
            avg("sales_amount").alias("avg_price"),
            avg("freight_value").alias("avg_shipping")
        )


def compute_correlation(fact):
    corr = fact.select("delivery_days", "review_score") \
        .stat.corr("delivery_days", "review_score")

    print("=== Correlation (Delivery vs Review):", corr)


# =========================
# MAIN
# =========================

def main():
    spark = init_spark()

    tables = load_gold_tables(spark)
    fact = tables["fact"]
    dim_product = tables["dim_product"]
    dim_date = tables["dim_date"]
    dim_customer = tables["dim_customer"]

    # ===== PAGE 1 =====
    kpi_sales = build_kpi_sales(fact)
    kpi_customer = build_kpi_customer(fact, dim_customer)
    sales_trend = build_sales_trend(fact, dim_date)
    top_category = build_top_category(fact, dim_product)

    # ===== PAGE 2 =====
    logistics_kpi = build_logistics_kpi(fact)
    review_dist = build_review_distribution(fact)
    delay_review = build_delay_vs_review(fact)
    shipping_analysis = build_shipping_analysis(fact, dim_product)

    compute_correlation(fact)

    # SAVE MART TABLES
    save_table(kpi_sales, "mart_kpi_sales")
    save_table(kpi_customer, "mart_kpi_customer")
    save_table(sales_trend, "mart_sales_trend")
    save_table(top_category, "mart_top_category")

    save_table(logistics_kpi, "mart_logistics_kpi")
    save_table(review_dist, "mart_review_dist")
    save_table(delay_review, "mart_delay_review")
    save_table(shipping_analysis, "mart_shipping_analysis")

    print("=== GOLD → MART DONE ===")

    spark.stop()


if __name__ == "__main__":
    main()