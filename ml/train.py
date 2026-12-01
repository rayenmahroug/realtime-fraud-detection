"""Entrainement du modele de fraude (XGBoost) + suivi MLflow + promotion du champion.

Points d'attention (voir README) :
  - split CHRONOLOGIQUE (pas aleatoire) pour eviter la fuite temporelle
  - desequilibre gere par scale_pos_weight ; metrique principale = AUC-PR
  - `is_fraud` n'est jamais une feature
  - le champion n'est remplace que si l'AUC-PR du candidat est meilleure
"""
from __future__ import annotations

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import pandas as pd
from sklearn.metrics import average_precision_score, precision_score, recall_score, roc_auc_score
from xgboost import XGBClassifier

from common.feature_spec import FEATURE_COLUMNS

MODEL_NAME = "fraud-model"
CHAMPION_ALIAS = "champion"
LAKE_FEATURES = os.getenv("GOLD_FEATURES_URI", "s3://lakehouse/gold/ml_features")


def chronological_split(df: pd.DataFrame, test_frac: float = 0.2):
    """Les `test_frac` transactions les plus recentes servent de test."""
    df = df.sort_values("event_time").reset_index(drop=True)
    cut = int(len(df) * (1 - test_frac))
    return df.iloc[:cut], df.iloc[cut:]


def fit_and_evaluate(df: pd.DataFrame, params: dict | None = None):
    """Entraine et evalue. Retourne (modele, metriques, importance_dict)."""
    train, test = chronological_split(df)
    if train["is_fraud"].sum() == 0 or test["is_fraud"].sum() == 0:
        raise ValueError("Pas de fraudes dans train ou test : generez plus de donnees.")

    pos = float(train["is_fraud"].sum())
    neg = float(len(train) - pos)
    p = {
        "n_estimators": 300, "max_depth": 5, "learning_rate": 0.08,
        "subsample": 0.8, "colsample_bytree": 0.8,
        "scale_pos_weight": neg / pos, "eval_metric": "aucpr",
        "tree_method": "hist", "n_jobs": 2, "random_state": 42,
    }
    if params:
        p.update(params)
    model = XGBClassifier(**p)
    model.fit(train[FEATURE_COLUMNS], train["is_fraud"])

    proba = model.predict_proba(test[FEATURE_COLUMNS])[:, 1]
    pred = (proba >= 0.5).astype(int)
    y = test["is_fraud"].to_numpy()
    metrics = {
        "auc_pr": float(average_precision_score(y, proba)),
        "roc_auc": float(roc_auc_score(y, proba)),
        "precision": float(precision_score(y, pred, zero_division=0)),
        "recall": float(recall_score(y, pred, zero_division=0)),
        "fraud_rate_test": float(y.mean()),
        "n_train": int(len(train)),
        "n_test": int(len(test)),
    }
    importance = dict(zip(FEATURE_COLUMNS, map(float, model.feature_importances_)))
    return model, metrics, importance


def load_gold_features() -> pd.DataFrame:
    from deltalake import DeltaTable

    opts = {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }
    return DeltaTable(LAKE_FEATURES, storage_options=opts).to_pandas()


def promote_if_better(client, version, auc_pr: float) -> bool:
    """Donne l'alias `champion` a `version` si elle bat le champion actuel."""
    try:
        current = client.get_model_version_by_alias(MODEL_NAME, CHAMPION_ALIAS)
        cur_auc = float(client.get_run(current.run_id).data.metrics.get("auc_pr", -1))
    except Exception:
        cur_auc = -1.0  # pas encore de champion
    if auc_pr > cur_auc:
        client.set_registered_model_alias(MODEL_NAME, CHAMPION_ALIAS, version.version)
        return True
    return False


def main():
    import mlflow
    import mlflow.sklearn
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment("fraud-detection")

    df = load_gold_features()
    print(f"[train] {len(df)} lignes, taux de fraude={df['is_fraud'].mean():.4f}")
    model, metrics, importance = fit_and_evaluate(df)

    with mlflow.start_run():
        mlflow.log_params({k: v for k, v in model.get_params().items()
                           if k in ("n_estimators", "max_depth", "learning_rate", "scale_pos_weight")})
        mlflow.log_metrics(metrics)
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "feature_importance.json")
            json.dump(importance, open(path, "w"), indent=2)
            mlflow.log_artifact(path)
        mlflow.sklearn.log_model(model, "model", registered_model_name=MODEL_NAME)

    client = MlflowClient()
    versions = client.search_model_versions(f"name='{MODEL_NAME}'")
    latest = max(versions, key=lambda v: int(v.version))
    promoted = promote_if_better(client, latest, metrics["auc_pr"])
    print(f"[train] metriques={metrics}")
    print(f"[train] version {latest.version} {'PROMUE champion' if promoted else 'non promue'} "
          f"-> MODEL_URI=models:/{MODEL_NAME}@{CHAMPION_ALIAS}")


if __name__ == "__main__":
    main()
