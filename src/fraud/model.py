"""Entrenamiento y carga del modelo de scoring de fraude.

El dataset de entrenamiento se construye reproduciendo el flujo REAL del
detector: las transacciones simuladas pasan por el mismo feature store online,
de modo que las features de entrenamiento y de inferencia son identicas
(evita el clasico training/serving skew).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split

from fraud import __version__
from fraud.features import FEATURE_NAMES, InMemoryFeatureStore, build_vector
from fraud.simulator import generate_labeled_stream

logger = logging.getLogger(__name__)


def build_training_matrix(
    n_customers: int = 200, n_events: int = 8000, fraud_ratio: float = 0.05, seed: int = 42
) -> tuple[np.ndarray, np.ndarray]:
    store = InMemoryFeatureStore()
    xs: list[list[float]] = []
    ys: list[int] = []
    for tx, label in generate_labeled_stream(n_customers, n_events, fraud_ratio, seed):
        online = store.update_and_get(tx)
        xs.append(build_vector(tx, online))
        ys.append(label)
    return np.array(xs), np.array(ys)


def train(model_dir: str, n_events: int = 8000, seed: int = 42) -> dict:
    x, y = build_training_matrix(n_events=n_events, seed=seed)
    # Particion temporal (el flujo viene ordenado en el tiempo): con una particion
    # aleatoria, transacciones de un mismo episodio de fraude y de la misma tarjeta
    # (cuyas features dependen de las anteriores) caian a ambos lados y las metricas
    # evaluaban un pasado ya visto en vez del futuro que puntuara el detector.
    x_train, x_test, y_train, y_test = train_test_split(x, y, test_size=0.25, shuffle=False)
    model = HistGradientBoostingClassifier(max_depth=6, max_iter=200, random_state=seed)
    model.fit(x_train, y_train)

    proba = model.predict_proba(x_test)[:, 1]
    metadata = {
        "model_version": datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S"),
        "code_version": __version__,
        "feature_names": FEATURE_NAMES,
        "metrics": {
            "roc_auc": round(float(roc_auc_score(y_test, proba)), 4),
            "average_precision": round(float(average_precision_score(y_test, proba)), 4),
            "fraud_rate": round(float(y.mean()), 4),
            "n_samples": int(len(y)),
            "split": "temporal",
        },
    }
    path = Path(model_dir)
    path.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, path / "model.joblib")
    (path / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    logger.info("Modelo de fraude entrenado: %s", metadata["metrics"])
    return metadata


def load(model_dir: str):
    path = Path(model_dir)
    model = joblib.load(path / "model.joblib")
    metadata = json.loads((path / "metadata.json").read_text(encoding="utf-8"))
    return model, metadata


def ensure_model(model_dir: str) -> dict:
    """Carga el modelo o lo entrena si no existe (arranque autosuficiente)."""
    if (Path(model_dir) / "model.joblib").exists():
        _, metadata = load(model_dir)
        return metadata
    return train(model_dir)


if __name__ == "__main__":
    from fraud.config import get_settings
    from fraud.logging_conf import configure_logging

    configure_logging()
    meta = train(get_settings().model_dir)
    print(f"Modelo entrenado. AUC={meta['metrics']['roc_auc']}")
