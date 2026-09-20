import numpy as np

from fraud.model import build_training_matrix, ensure_model, load


def test_matriz_entrenamiento_consistente():
    x, y = build_training_matrix(n_customers=50, n_events=1500, seed=11)
    assert x.shape[0] == len(y) >= 1500
    assert x.shape[1] == 8
    assert set(np.unique(y)) <= {0, 1}


def test_modelo_supera_auc_minimo(model_dir):
    _, metadata = load(model_dir)
    assert metadata["metrics"]["roc_auc"] > 0.90
    assert metadata["metrics"]["average_precision"] > 0.5


def test_ensure_model_no_reentrena_si_existe(model_dir):
    meta1 = ensure_model(model_dir)
    meta2 = ensure_model(model_dir)
    assert meta1["model_version"] == meta2["model_version"]
