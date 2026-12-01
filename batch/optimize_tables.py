"""Maintenance Delta : compaction (OPTIMIZE) et nettoyage (VACUUM)."""
import sys

sys.path.insert(0, "/app")

from delta.tables import DeltaTable

from batch.common_spark import LAKE, get_spark

TABLES = ["bronze/transactions", "silver/transactions", "gold/customer_profiles"]


def main():
    spark = get_spark("optimize_tables")
    for t in TABLES:
        path = f"{LAKE}/{t}"
        if not DeltaTable.isDeltaTable(spark, path):
            print(f"[optimize] {t} absente, ignoree")
            continue
        dt = DeltaTable.forPath(spark, path)
        dt.optimize().executeCompaction()
        dt.vacuum(168)  # 7 jours de time travel conserves
        print(f"[optimize] {t} OK")
    spark.stop()


if __name__ == "__main__":
    main()
