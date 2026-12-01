"""Pousse les profils clients Gold (Delta) vers Redis pour le serving de l'API."""
import os

import redis
from deltalake import DeltaTable

URI = os.getenv("PROFILES_URI", "s3://lakehouse/gold/customer_profiles")


def main():
    opts = {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
    }
    df = DeltaTable(URI, storage_options=opts).to_pandas(columns=["customer_id", "avg_amount_30d", "n_tx"])
    r = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"))
    pipe = r.pipeline()
    for row in df.itertuples(index=False):
        pipe.hset(f"profile:{row.customer_id}", mapping={"avg_amount": float(row.avg_amount_30d), "n_tx": int(row.n_tx)})
    pipe.execute()
    print(f"[profiles] {len(df)} profils charges dans Redis")


if __name__ == "__main__":
    main()
