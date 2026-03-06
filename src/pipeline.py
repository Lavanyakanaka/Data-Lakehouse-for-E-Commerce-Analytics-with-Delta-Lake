import os
import shutil
from datetime import datetime

import boto3
from botocore.exceptions import ClientError
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date, to_timestamp
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


BUCKET_NAME = "data"
RAW_PREFIX = "raw"
WAREHOUSE_PREFIX = "s3a://data/warehouse"
CHECKPOINT_PREFIX = "s3a://data/checkpoints"
LOCAL_DATA_DIR = "/opt/app/data"
STREAM_INPUT_DIR = "/tmp/stream_sales_input"


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def get_s3_client():
    endpoint = env("MINIO_ENDPOINT", "http://minio:9000")
    access_key = env("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = env("MINIO_SECRET_KEY", "minioadmin")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )


def create_bucket_if_missing(s3_client, bucket_name: str):
    buckets = [b["Name"] for b in s3_client.list_buckets().get("Buckets", [])]
    if bucket_name not in buckets:
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"Created MinIO bucket: {bucket_name}")
    else:
        print(f"MinIO bucket already exists: {bucket_name}")


def upload_seed_files(s3_client):
    files = ["products.csv", "customers.csv", "updates.csv", "sales.csv"]
    for file_name in files:
        local_path = os.path.join(LOCAL_DATA_DIR, file_name)
        key = f"{RAW_PREFIX}/{file_name}"
        s3_client.upload_file(local_path, BUCKET_NAME, key)
        print(f"Uploaded {local_path} to s3://{BUCKET_NAME}/{key}")


def build_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("delta-lakehouse-ecommerce")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    endpoint = env("MINIO_ENDPOINT", "http://minio:9000")
    access_key = env("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = env("MINIO_SECRET_KEY", "minioadmin")

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.endpoint", endpoint)
    hadoop_conf.set("fs.s3a.access.key", access_key)
    hadoop_conf.set("fs.s3a.secret.key", secret_key)
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

    return spark


def ingest_products(spark: SparkSession):
    products_schema = StructType(
        [
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("stock_quantity", IntegerType(), False),
        ]
    )

    products_raw_path = f"s3a://{BUCKET_NAME}/{RAW_PREFIX}/products.csv"
    products_table_path = f"{WAREHOUSE_PREFIX}/products"

    products_df = (
        spark.read.format("csv")
        .option("header", True)
        .schema(products_schema)
        .load(products_raw_path)
    )

    (
        products_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("category")
        .save(products_table_path)
    )

    try:
        spark.sql(
            f"ALTER TABLE delta.`{products_table_path}` "
            "ADD CONSTRAINT price_positive CHECK (price > 0)"
        )
    except Exception as exc:
        print(f"Constraint may already exist, continuing: {exc}")

    products_count = spark.read.format("delta").load(products_table_path).count()
    print(f"Products ingested count: {products_count}")

    partition_detail = spark.sql(f"DESCRIBE DETAIL delta.`{products_table_path}`")
    partition_detail.select("partitionColumns").show(truncate=False)

    try:
        spark.sql(
            f"INSERT INTO delta.`{products_table_path}` "
            "VALUES (999999, 'invalid-product', 'Invalid', -10.0, 1)"
        )
        print("Unexpected: constraint test insert succeeded.")
    except Exception as exc:
        print(f"Expected constraint violation captured successfully: {exc}")


def ingest_and_merge_customers(spark: SparkSession):
    customers_schema = StructType(
        [
            StructField("customer_id", IntegerType(), False),
            StructField("first_name", StringType(), False),
            StructField("last_name", StringType(), False),
            StructField("email", StringType(), False),
            StructField("last_updated_date", DateType(), False),
        ]
    )

    updates_schema = StructType(
        [
            StructField("customer_id", IntegerType(), False),
            StructField("first_name", StringType(), False),
            StructField("last_name", StringType(), False),
            StructField("email", StringType(), False),
            StructField("last_updated_date", DateType(), False),
        ]
    )

    customers_raw_path = f"s3a://{BUCKET_NAME}/{RAW_PREFIX}/customers.csv"
    updates_raw_path = f"s3a://{BUCKET_NAME}/{RAW_PREFIX}/updates.csv"
    customers_table_path = f"{WAREHOUSE_PREFIX}/customers"

    customers_df = (
        spark.read.format("csv")
        .option("header", True)
        .schema(customers_schema)
        .load(customers_raw_path)
    )

    customers_df.write.format("delta").mode("overwrite").save(customers_table_path)

    version_before_merge = (
        spark.sql(f"DESCRIBE HISTORY delta.`{customers_table_path}`")
        .selectExpr("max(version) as max_version")
        .collect()[0]["max_version"]
    )
    print(f"Customers version before merge: {version_before_merge}")

    updates_df = (
        spark.read.format("csv")
        .option("header", True)
        .schema(updates_schema)
        .load(updates_raw_path)
    )

    target = DeltaTable.forPath(spark, customers_table_path)

    (
        target.alias("target")
        .merge(updates_df.alias("updates"), "target.customer_id = updates.customer_id")
        .whenMatchedUpdate(
            set={
                "email": "updates.email",
                "last_updated_date": "updates.last_updated_date",
                "first_name": "updates.first_name",
                "last_name": "updates.last_name",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Post-merge check for updated customer_id=5")
    spark.read.format("delta").load(customers_table_path).where(col("customer_id") == 5).show(
        truncate=False
    )

    print("Post-merge check for new customer_id=1001")
    spark.read.format("delta").load(customers_table_path).where(col("customer_id") == 1001).show(
        truncate=False
    )

    latest_email = (
        spark.sql(
            f"SELECT email FROM delta.`{customers_table_path}` WHERE customer_id = 5"
        )
        .collect()[0]["email"]
    )
    historical_email = (
        spark.sql(
            f"SELECT email FROM delta.`{customers_table_path}` VERSION AS OF {version_before_merge} "
            "WHERE customer_id = 5"
        )
        .collect()[0]["email"]
    )

    print(f"Latest email for customer 5: {latest_email}")
    print(f"Time travel email for customer 5 (version {version_before_merge}): {historical_email}")


def optimize_and_vacuum(spark: SparkSession):
    products_table_path = f"{WAREHOUSE_PREFIX}/products"
    customers_table_path = f"{WAREHOUSE_PREFIX}/customers"

    spark.sql(f"OPTIMIZE delta.`{products_table_path}` ZORDER BY (product_id)")
    print("OPTIMIZE ZORDER completed for products table.")

    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{customers_table_path}` RETAIN 0 HOURS")
    print("VACUUM RETAIN 0 HOURS completed for customers table.")


def ingest_sales_stream(spark: SparkSession):
    sales_schema = StructType(
        [
            StructField("sale_id", IntegerType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("product_id", IntegerType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("sale_timestamp", StringType(), False),
            StructField("total_amount", DoubleType(), False),
        ]
    )

    sales_table_path = f"{WAREHOUSE_PREFIX}/sales"
    sales_checkpoint_path = f"{CHECKPOINT_PREFIX}/sales"

    if os.path.exists(STREAM_INPUT_DIR):
        shutil.rmtree(STREAM_INPUT_DIR)
    os.makedirs(STREAM_INPUT_DIR, exist_ok=True)

    shutil.copy(
        os.path.join(LOCAL_DATA_DIR, "sales.csv"),
        os.path.join(STREAM_INPUT_DIR, "sales.csv"),
    )

    sales_stream_df = (
        spark.readStream.format("csv")
        .option("header", True)
        .schema(sales_schema)
        .load(STREAM_INPUT_DIR)
    )

    sales_stream_df = sales_stream_df.withColumn(
        "sale_timestamp", to_timestamp(col("sale_timestamp"), "yyyy-MM-dd HH:mm:ss")
    )

    query = (
        sales_stream_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", sales_checkpoint_path)
        .trigger(availableNow=True)
        .start(sales_table_path)
    )

    query.awaitTermination()
    print("Streaming ingestion completed for sales table.")

    sales_count = spark.read.format("delta").load(sales_table_path).count()
    print(f"Sales ingested count: {sales_count}")


def main():
    started = datetime.utcnow().isoformat()
    print(f"Pipeline start (UTC): {started}")

    s3_client = get_s3_client()
    create_bucket_if_missing(s3_client, BUCKET_NAME)
    upload_seed_files(s3_client)

    spark = build_spark_session()

    try:
        ingest_products(spark)
        ingest_and_merge_customers(spark)
        optimize_and_vacuum(spark)
        ingest_sales_stream(spark)
    finally:
        spark.stop()

    ended = datetime.utcnow().isoformat()
    print(f"Pipeline end (UTC): {ended}")


if __name__ == "__main__":
    main()
