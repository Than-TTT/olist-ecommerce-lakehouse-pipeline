from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

# lấy danh sách file từ HDFS
def get_all_files(spark, folder_path):
    hadoop_fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    )
    path = spark._jvm.org.apache.hadoop.fs.Path(folder_path)

    files = []
    for file_status in hadoop_fs.listStatus(path):
        if file_status.isFile():
            files.append(file_status.getPath().toString())

    return files


# lấy file đã xử lý
def get_processed_files(spark, table_name):
    if spark.catalog.tableExists("bronze.processed_files"):
        df = spark.table("bronze.processed_files") \
                  .filter(f"table_name = '{table_name}'")
        return [row.file_name for row in df.collect()]
    return []


# MAIN INGEST FUNCTION 
def ingest_table(spark, folder_path, table_name, key_cols):

    print(f"\n Ingesting {table_name} from {folder_path}...")

    # Lấy danh sách file
    all_files = get_all_files(spark, folder_path)
    processed_files = get_processed_files(spark, table_name)

    # Lọc file mới
    new_files = [f for f in all_files if f not in processed_files]

    if not new_files:
        print("No new files to process")
        return

    print(f"New files: {new_files}")

    # Đọc chỉ file mới
    df = spark.read.option("header", True).csv(new_files)

    # xóa duplicate trong batch
    df = df.dropDuplicates(key_cols)

    # Thêm metadata
    df = df.withColumn("ingest_time", current_timestamp()) \
           .withColumn("source_file", input_file_name())

    # Anti-join với dữ liệu cũ
    # if spark.catalog.tableExists(f"bronze.{table_name}"):
    #     existing_df = spark.table(f"bronze.{table_name}") \
    #                        .select(*key_cols) \
    #                        .dropDuplicates()

        # df = df.join(existing_df, on=key_cols, how="left_anti")

    # Ghi dữ liệu
    df.write.format("delta") \
        .mode("append") \
        .saveAsTable(f"bronze.{table_name}")

    # Lưu file đã xử lý
    file_df = spark.createDataFrame(
        [(f, table_name) for f in new_files],
        ["file_name", "table_name"]
    ).withColumn("processed_time", current_timestamp())

    file_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("bronze.processed_files")

    print(f"=== DONE {table_name} ===")


# MAIN
def main():
    spark = SparkSession.builder \
        .appName("Bronze_Ingestion_FileTracking") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .enableHiveSupport() \
        .getOrCreate()

    # Tạo database
    spark.sql("""
        CREATE DATABASE IF NOT EXISTS bronze
        LOCATION 'hdfs://23133074-master:9000/user/hive/external/bronze.db'
        """)

    # Tạo bảng processed_files nếu chưa có
    if not spark.catalog.tableExists("bronze.processed_files"):
        print("Creating processed_files table...")

        empty_df = spark.createDataFrame([], "file_name STRING, table_name STRING, processed_time TIMESTAMP")

        empty_df.write.format("delta") \
            .mode("overwrite") \
            .saveAsTable("bronze.processed_files")
    # INGEST
    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/orders/",
        "orders",
        ["order_id"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/order_items/",
        "order_items",
        ["order_id", "product_id"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/payments/",
        "payments",
        ["order_id", "payment_sequential"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/reviews/",
        "reviews",
        ["review_id"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/customers/",
        "customers",
        ["customer_id"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/products/",
        "products",
        ["product_id"]
    )

    ingest_table(
        spark,
        "hdfs://23133074-master:9000/user/data/sellers/",
        "sellers",
        ["seller_id"]
    )

    spark.stop()


if __name__ == "__main__":
    main()