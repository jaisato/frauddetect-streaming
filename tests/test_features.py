from fraud.domain import Transaction
from fraud.features import (
    FEATURE_NAMES,
    InMemoryFeatureStore,
    build_vector,
    reasons,
)


def _tx(card="c1", amount=20.0, ts=1_760_000_000.0, country="ES", cat="supermercado"):
    return Transaction(
        tx_id=f"tx-{ts}", card_id=card, amount=amount, country=country,
        merchant_category=cat, timestamp=ts,
    )


def test_primera_transaccion_de_una_tarjeta():
    store = InMemoryFeatureStore()
    online = store.update_and_get(_tx())
    assert online.n_tx_1h == 0
    assert online.seconds_since_last == 86_400.0
    assert online.is_foreign is False  # su primer pais define el habitual


def test_ventana_de_una_hora():
    store = InMemoryFeatureStore()
    base = 1_760_000_000.0
    store.update_and_get(_tx(ts=base))
    store.update_and_get(_tx(ts=base + 600))
    online = store.update_and_get(_tx(ts=base + 1200))
    assert online.n_tx_1h == 2
    # una transaccion fuera de ventana deja de contar
    online = store.update_and_get(_tx(ts=base + 4000))
    assert online.n_tx_1h == 2  # las de base+600 y base+1200 siguen dentro


def test_pais_extranjero_detectado():
    store = InMemoryFeatureStore()
    base = 1_760_000_000.0
    store.update_and_get(_tx(ts=base, country="ES"))
    online = store.update_and_get(_tx(ts=base + 60, country="NG"))
    assert online.is_foreign is True


def test_vector_canonico():
    store = InMemoryFeatureStore()
    online = store.update_and_get(_tx())
    vector = build_vector(_tx(), online)
    assert len(vector) == len(FEATURE_NAMES)
    assert all(isinstance(v, float) for v in vector)


def test_reasons_explican_anomalias():
    store = InMemoryFeatureStore()
    base = 1_760_000_000.0
    for i in range(6):
        store.update_and_get(_tx(ts=base + i * 10, amount=15.0))
    tx = _tx(ts=base + 70, amount=900.0, country="NG", cat="cripto")
    online = store.update_and_get(tx)
    why = " ".join(reasons(tx, online))
    assert "importe_anomalo" in why
    assert "rafaga_transacciones" in why
    assert "pais_inusual" in why
    assert "comercio_alto_riesgo" in why


def test_transaccion_reentregada_no_altera_el_estado():
    # Kafka entrega al menos una vez: la copia no cuenta como rafaga ni como historial
    store = InMemoryFeatureStore()
    base = 1_760_000_000.0
    store.update_and_get(_tx(ts=base))
    primera = store.update_and_get(_tx(ts=base + 600, amount=90.0))
    copia = store.update_and_get(_tx(ts=base + 600, amount=90.0))
    assert copia == primera
    siguiente = store.update_and_get(_tx(ts=base + 1200))
    assert siguiente.n_tx_1h == 2
    assert siguiente.avg_amount_hist == 55.0


def test_estado_redis_anterior_sin_seen_se_carga():
    import json

    from fraud.features import _CardState

    raw = json.dumps(
        {"recent": [[1.0, 10.0]], "hist_count": 1, "hist_sum": 10.0, "home_country": "ES"}
    )
    state = _CardState.from_json(raw)
    assert state.seen == {}
    restored = _CardState.from_json(state.to_json())
    assert restored.recent == [(1.0, 10.0)]
