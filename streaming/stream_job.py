"""Job Spark Structured Streaming : Kafka -> Bronze -> (regles + ML) -> Silver + alerts.

Une seule lecture Kafka, tout dans foreachBatch :
  1. Bronze  : messages bruts en Delta (ecriture idempotente via txnAppId/txnVersion)
  2. DLQ     : messages invalides -> topic `transactions.dlq`
  3. Silver  : transactions nettoyees + features + scores (MERGE sur transaction_id)
  4. alerts  : transactions suspectes -> topic `alerts` ; tous les scores -> topic `scores`

Les regles de velocite / geolocalisation utilisent l'historique Silver des 10 dernieres
minutes, donc elles restent correctes d'un micro-batch a l'autre.
Garantie : at-least-once vers Kafka (les consommateurs dedoublonnent par transaction_id),
effectively-once vers Silver (MERGE).
"""
import os
import sys
import time

sys.path.insert(0, "/app")  # pour `import common` (monte via docker-compose)

from delta.tables import DeltaTable
from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common.feature_spec import ALERT_THRESHOLD, FEATURE_COLUMNS
from common.spark_features import BASE_COLS, add_features, add_rules

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
LAKE = os.getenv("LAKE_URI", "s3a://lakehouse")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
MODEL_URI = os.getenv("MODEL_URI", "")
BRONZE = f"{LAKE}/bronze/transactions"
SILVER = f"{LAKE}/silver/transactions"
PROFILES = f"{LAKE}/gold/customer_profiles"
CHECKPOINT = f"{LAKE}/_checkpoints/stream_main"
HISTORY_MIN = 10

TX_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("country", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("channel", StringType()),
    StructField("event_time", StringType()),
    StructField("is_fraud", IntegerType()),
    StructField("fraud_type", StringType()),
])

M_PROCESSED = Counter("fraud_tx_processed_total", "Transactions traitees")
M_ALERTS = Counter("fraud_alerts_total", "Alertes emises")
M_DLQ = Counter("fraud_dlq_total", "Messages envoyes en DLQ")
M_LATENCY = Gauge("fraud_e2e_latency_seconds", "Latence moyenne event_time -> fin de traitement")
M_BATCH_SEC = Gauge("fraud_batch_duration_seconds", "Duree du dernier micro-batch")
M_RATE = Gauge("fraud_batch_throughput_eps", "Evenements/s du dernier micro-batch")


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("fraud-streaming")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def load_history(spark: SparkSession, upto) -> DataFrame:
    empty = spark.createDataFrame([], schema=_base_schema())
    if not DeltaTable.isDeltaTable(spark, SILVER):
        return empty
    return (
        spark.read.format("delta").load(SILVER)
        .filter(F.col("event_time") >= F.lit(upto) - F.expr(f"INTERVAL {HISTORY_MIN} MINUTES"))
        .select(*BASE_COLS)
    )


def load_profiles(spark: SparkSession):
    if not DeltaTable.isDeltaTable(spark, PROFILES):
        return None
    return spark.read.format("delta").load(PROFILES)


def _base_schema():
    from pyspark.sql.types import TimestampType
    return StructType([
        StructField("transaction_id", StringType()), StructField("customer_id", StringType()),
        StructField("merchant_id", StringType()), StructField("merchant_category", StringType()),
        StructField("amount", DoubleType()), StructField("currency", StringType()),
        StructField("country", StringType()), StructField("lat", DoubleType()),
        StructField("lon", DoubleType()), StructField("channel", StringType()),
        StructField("event_time", TimestampType()),
    ])


def score_ml(df: DataFrame) -> DataFrame:
    """Ajoute ml_score (NULL si aucun modele configure)."""
    if not MODEL_URI:
        return df.withColumn("ml_score", F.lit(None).cast("double"))

    out_schema = df.schema.add("ml_score", DoubleType())
    uri = MODEL_URI

    def predict(batches):
        import mlflow.sklearn  # charge une fois par partition
        model = mlflow.sklearn.load_model(uri)
        for pdf in batches:
            if len(pdf):
                pdf["ml_score"] = model.predict_proba(pdf[FEATURE_COLUMNS])[:, 1].astype(float)
            else:
                pdf["ml_score"] = []
            yield pdf

    return df.mapInPandas(predict, out_schema)


def to_kafka(df: DataFrame, topic: str, key_col: str = "transaction_id"):
    (
        df.select(F.col(key_col).cast("string").alias("key"), F.to_json(F.struct("*")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", topic)
        .save()
    )


def process_batch(raw: DataFrame, batch_id: int):
    t_start = time.time()
    spark = raw.sparkSession
    raw = raw.persist()
    n_raw = raw.count()
    if n_raw == 0:
        raw.unpersist()
        return

    # 1) Bronze : brut, idempotent
    (
        raw.select(
            F.col("value").cast("string").alias("value"),
            F.col("key").cast("string").alias("key"),
            "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
        )
        .write.format("delta").mode("append")
        .option("txnAppId", "bronze_writer").option("txnVersion", batch_id)
        .save(BRONZE)
    )

    # 2) parsing + DLQ
    parsed = raw.withColumn("tx", F.from_json(F.col("value").cast("string"), TX_SCHEMA))
    valid_cond = (
        F.col("tx.transaction_id").isNotNull() & F.col("tx.customer_id").isNotNull()
        & F.col("tx.amount").isNotNull() & (F.col("tx.amount") > 0)
        & F.col("tx.event_time").isNotNull()
    )
    bad = parsed.filter(~valid_cond).select(
        F.col("key"), F.col("value").cast("string").alias("value"))
    n_bad = bad.count()
    if n_bad:
        (bad.write.format("kafka").option("kafka.bootstrap.servers", KAFKA)
         .option("topic", "transactions.dlq").save())
        M_DLQ.inc(n_bad)

    good = (
        parsed.filter(valid_cond).select("tx.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .dropDuplicates(["transaction_id"])
    )
    good = good.persist()
    if good.rdd.isEmpty():
        good.unpersist(); raw.unpersist()
        return

    # 3) features + regles + ML (historique Silver pour les regles temporelles)
    max_t = good.agg(F.max("event_time")).first()[0]
    history = load_history(spark, max_t)
    profiles = load_profiles(spark)
    new = good.join(history.select("transaction_id"), "transaction_id", "left_anti")
    labels = new.select("transaction_id", "is_fraud", "fraud_type")
    combined = new.select(*BASE_COLS).unionByName(history)
    feats = add_rules(add_features(combined, profiles))
    scored = feats.join(labels, "transaction_id", "inner")
    scored = score_ml(scored)
    scored = (
        scored.withColumn(
            "risk_score",
            F.when(F.col("ml_score").isNotNull(), F.greatest(F.col("rule_score"), F.col("ml_score")))
            .otherwise(F.col("rule_score")),
        )
        .withColumn("is_alert", F.col("risk_score") >= ALERT_THRESHOLD)
        .withColumn("processed_at", F.current_timestamp())
        .select(
            *dict.fromkeys([*BASE_COLS, *FEATURE_COLUMNS]), "distance_km", "rule_score", "reasons",
            "ml_score", "risk_score", "is_alert", "is_fraud", "fraud_type", "processed_at",
        )
    ).persist()

    # 4) Silver (MERGE = dedoublonnage persistant) + Kafka
    if DeltaTable.isDeltaTable(spark, SILVER):
        (DeltaTable.forPath(spark, SILVER).alias("t")
         .merge(scored.alias("s"), "t.transaction_id = s.transaction_id")
         .whenNotMatchedInsertAll().execute())
    else:
        scored.write.format("delta").mode("append").save(SILVER)

    alerts = scored.filter("is_alert")
    n_alerts = alerts.count()
    if n_alerts:
        to_kafka(alerts, "alerts")
    to_kafka(
        scored.select("transaction_id", "customer_id", "amount", "country", "event_time",
                      "risk_score", "rule_score", "ml_score", "reasons", "is_alert"),
        "scores",
    )

    # metriques
    n_new = scored.count()
    lat = scored.agg(F.avg(F.unix_timestamp("processed_at") - F.unix_timestamp("event_time"))).first()[0]
    dur = time.time() - t_start
    M_PROCESSED.inc(n_new); M_ALERTS.inc(n_alerts)
    M_BATCH_SEC.set(dur); M_RATE.set(n_new / dur if dur else 0)
    if lat is not None:
        M_LATENCY.set(float(lat))
    print(f"[batch {batch_id}] raw={n_raw} bad={n_bad} new={n_new} alerts={n_alerts} "
          f"lat={lat}s dur={dur:.1f}s", flush=True)

    scored.unpersist(); good.unpersist(); raw.unpersist()


def main():
    start_http_server(8000)  # metriques Prometheus
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")))
        .option("failOnDataLoss", "false")
        .load()
    )
    q = (
        stream.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .start()
    )
    q.awaitTermination()


if __name__ == "__main__":
    main()
