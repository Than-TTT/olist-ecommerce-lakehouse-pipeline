from pyspark.sql import SparkSession

def upload_to_hdfs(spark, local_path, hdfs_path):
    hadoop_fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    )

    Path = spark._jvm.org.apache.hadoop.fs.Path

    src = Path(local_path)
    dst = Path(hdfs_path)

    # copy file local → HDFS
    hadoop_fs.copyFromLocalFile(False, True, src, dst)

    print(f"Uploaded: {local_path} → {hdfs_path}")


def main():
    spark = SparkSession.builder \
        .appName("Upload_CSV_To_HDFS") \
        .getOrCreate()

    base_hdfs = "hdfs://23133074-master:9000/user/data"

    files = {
        "customers": "/home/nhom14/data/customers_2017_04_20_0947.csv",
        "order_items": "/home/nhom14/data/order_items_2017_04_20_0947.csv",
        "orders": "/home/nhom14/data/orders_2017_04_20_0947.csv",
        "payments": "/home/nhom14/data/payments_2017_04_20_0947.csv",
        "products": "/home/nhom14/data/products_2017_04_20_0947.csv",
        "reviews": "/home/nhom14/data/reviews_2017_04_20_0947.csv",
        "sellers": "/home/nhom14/data/sellers_2017_04_20_0947.csv"
    }

    for folder, local_file in files.items():
        hdfs_dest = f"{base_hdfs}/{folder}/"
        upload_to_hdfs(spark, local_file, hdfs_dest)

    spark.stop()


if __name__ == "__main__":
    main()