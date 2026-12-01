"""Session Spark commune aux jobs batch (Delta + MinIO)."""
import os

from pyspark.sql import SparkSession

LAKE = os.getenv("LAKE_URI", "s3a://lakehouse")
SILVER = f"{LAKE}/silver/transactions"
GOLD_PROFILES = f"{LAKE}/gold/customer_profiles"
GOLD_DAILY = f"{LAKE}/gold/fraud_daily"
GOLD_MERCHANT = f"{LAKE}/gold/fraud_by_merchant_category"
GOLD_COUNTRY = f"{LAKE}/gold/fraud_by_country"
GOLD_FEATURES = f"{LAKE}/gold/ml_features"


def get_spark(app: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
