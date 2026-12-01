"""Controles qualite (Great Expectations 1.x) sur la couche Silver.

Echoue (exit code 1) si une attente critique n'est pas respectee -> la tache Airflow
passe en rouge et la couche Gold n'est pas recalculee sur des donnees corrompues.
"""
import os
import sys

import pandas as pd

import great_expectations as gx

SILVER_URI = os.getenv("SILVER_URI", "s3://lakehouse/silver/transactions")


def expectations():
    E = gx.expectations
    return [
        E.ExpectColumnValuesToNotBeNull(column="transaction_id"),
        E.ExpectColumnValuesToBeUnique(column="transaction_id"),
        E.ExpectColumnValuesToNotBeNull(column="customer_id"),
        E.ExpectColumnValuesToBeBetween(column="amount", min_value=0, strict_min=True),
        E.ExpectColumnValuesToBeBetween(column="risk_score", min_value=0, max_value=1),
        E.ExpectColumnValuesToBeInSet(column="channel", value_set=["pos", "online", "atm", "mobile"]),
        E.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90),
        E.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180),
    ]


def validate(df: pd.DataFrame) -> list[tuple[str, bool]]:
    ctx = gx.get_context(mode="ephemeral")
    asset = ctx.data_sources.add_pandas("silver").add_dataframe_asset("transactions")
    batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(
        batch_parameters={"dataframe": df}
    )
    out = []
    for exp in expectations():
        res = batch.validate(exp)
        out.append((f"{exp.__class__.__name__}({getattr(exp, 'column', '')})", bool(res.success)))
    return out


def load_silver() -> pd.DataFrame:
    from deltalake import DeltaTable

    opts = {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
    }
    return DeltaTable(SILVER_URI, storage_options=opts).to_pandas()


def main():
    df = load_silver()
    print(f"[quality] {len(df)} lignes validees")
    results = validate(df)
    failed = [n for n, ok in results if not ok]
    for n, ok in results:
        print(f"  {'OK  ' if ok else 'FAIL'} {n}")
    if failed:
        print(f"[quality] ECHEC : {failed}")
        sys.exit(1)
    print("[quality] toutes les attentes sont respectees")


if __name__ == "__main__":
    main()
