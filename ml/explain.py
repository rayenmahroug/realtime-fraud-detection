"""Explicabilite locale d'un score XGBoost (contributions de type SHAP, sans dependance shap)."""
from __future__ import annotations

import pandas as pd
import xgboost as xgb

from common.feature_spec import FEATURE_COLUMNS


def explain(model, features: dict, top_k: int = 4) -> list[dict]:
    """Retourne les `top_k` features qui poussent le plus le score (en log-odds).

    Utilise booster.predict(pred_contribs=True) : valeurs SHAP exactes pour les arbres.
    """
    X = pd.DataFrame([{c: features[c] for c in FEATURE_COLUMNS}])
    contribs = model.get_booster().predict(xgb.DMatrix(X), pred_contribs=True)[0]
    # derniere colonne = biais du modele
    pairs = list(zip(FEATURE_COLUMNS, contribs[:-1]))
    pairs.sort(key=lambda p: abs(p[1]), reverse=True)
    return [
        {"feature": f, "value": float(features[f]), "contribution": round(float(c), 4),
         "direction": "augmente le risque" if c > 0 else "reduit le risque"}
        for f, c in pairs[:top_k]
    ]
