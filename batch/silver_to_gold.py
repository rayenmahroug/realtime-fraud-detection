"""Silver -> Gold : profils clients, agregats metier, table de features ML.

Lance par Airflow (DAG quotidien). Idempotent : les tables Gold sont recalculees
en overwrite a partir de Silver (source de verite).
"""
import sys

sys.path.insert(0, "/app")

from pyspark.sql import functions as F

from batch.common_spark import GOLD_COUNTRY, GOLD_DAILY, GOLD_FEATURES, GOLD_MERCHANT, GOLD_PROFILES, SILVER, get_spark
from common.feature_spec import FEATURE_COLUMNS


def main():
    spark = get_spark("silver_to_gold")
    silver = spark.read.format("delta").load(SILVER)
    n = silver.count()
    print(f"[gold] {n} lignes Silver")

    # Profils clients : moyenne / ecart-type des montants (utilises par le streaming)
    profiles = silver.groupBy("customer_id").agg(
        F.avg("amount").alias("avg_amount_30d"),
        F.stddev("amount").alias("std_amount_30d"),
        F.count("*").alias("n_tx"),
        F.max("event_time").alias("last_tx_time"),
    )
    profiles.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD_PROFILES)

    # Taux de fraude par jour / categorie / pays (labels de simulation = verite terrain)
    def kpi(by):
        return silver.groupBy(*by).agg(
            F.count("*").alias("n_tx"),
            F.sum("amount").alias("total_amount"),
            F.sum(F.col("is_alert").cast("int")).alias("n_alerts"),
            F.sum("is_fraud").alias("n_fraud_true"),
        ).withColumn("alert_rate", F.col("n_alerts") / F.col("n_tx"))

    kpi([F.to_date("event_time").alias("day")]).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(GOLD_DAILY)
    kpi(["merchant_category"]).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(GOLD_MERCHANT)
    kpi(["country"]).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(GOLD_COUNTRY)

    # Table d'entrainement : features + label (is_fraud n'est PAS une feature)
    (silver.select("transaction_id", "customer_id", "event_time", *FEATURE_COLUMNS, "is_fraud")
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD_FEATURES))

    spark.stop()


if __name__ == "__main__":
    main()
