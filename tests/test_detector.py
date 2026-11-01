import random
import uuid

from fraud.simulator import BASE_TS, CustomerProfile, _fraud_episode, _normal_tx


def _payload(tx, label=0):
    data = tx.model_dump()
    data["_label"] = label
    return data


def test_trafico_normal_pocas_alertas(detector):
    det, _ = detector
    rng = random.Random(1)
    profile = CustomerProfile(card_id="card-normal", avg_amount=30.0)
    alerts = 0
    ts = BASE_TS
    for _ in range(60):
        ts += rng.uniform(1800, 7200)  # compras espaciadas
        outcome = det.process(_payload(_normal_tx(profile, ts, rng)))
        alerts += int(outcome.is_alert)
    assert alerts <= 6  # < 10% de falsos positivos en comportamiento normal


def test_episodio_de_fraude_dispara_alerta(detector):
    det, bus = detector
    rng = random.Random(2)
    profile = CustomerProfile(card_id="card-victima", avg_amount=25.0)
    # historial normal previo
    ts = BASE_TS
    for _ in range(10):
        ts += rng.uniform(3600, 10800)
        det.process(_payload(_normal_tx(profile, ts, rng)))
    # episodio fraudulento
    episode = _fraud_episode(profile, ts + 3600, rng)
    outcomes = [det.process(_payload(tx, 1)) for tx in episode]
    assert any(o.is_alert for o in outcomes), "el episodio debe generar al menos una alerta"
    alerted = [o for o in outcomes if o.is_alert]
    assert all(o.score >= det.settings.alert_threshold for o in alerted)
    assert bus.pending(det.settings.alerts_topic) == len(alerted)


def test_alerta_persistida_con_razones(detector):
    det, _ = detector
    rng = random.Random(3)
    profile = CustomerProfile(card_id="card-persist", avg_amount=20.0)
    ts = BASE_TS
    for _ in range(8):
        ts += 7200
        det.process(_payload(_normal_tx(profile, ts, rng)))
    for tx in _fraud_episode(profile, ts + 3600, rng):
        det.process(_payload(tx, 1))

    from fraud.db import Alert

    with det.session_factory() as session:
        alerts = session.query(Alert).filter_by(card_id="card-persist").all()
    assert alerts, "debe haber alertas persistidas"
    assert alerts[0].score >= det.settings.alert_threshold
    assert isinstance(alerts[0].reasons, list)


def test_alerta_idempotente_por_tx(detector):
    det, _ = detector
    from fraud.db import Alert
    from fraud.domain import Transaction

    tx = Transaction(
        tx_id=str(uuid.uuid4()), card_id="card-dup", amount=999.0, country="NG",
        merchant_category="cripto", timestamp=BASE_TS + 3600,
    )
    det.process(_payload(tx))
    det.process(_payload(tx))  # mismo tx_id dos veces
    with det.session_factory() as session:
        count = session.query(Alert).filter_by(tx_id=tx.tx_id).count()
    assert count <= 1


def test_transaccion_repetida_no_republica_la_alerta(detector):
    det, bus = detector
    from fraud.domain import Transaction

    det.settings.alert_threshold = 0.0  # toda transaccion es alerta
    tx = Transaction(
        tx_id=str(uuid.uuid4()), card_id="card-redelivery", amount=999.0, country="NG",
        merchant_category="cripto", timestamp=BASE_TS + 3600,
    )
    primera = det.process(_payload(tx))
    segunda = det.process(_payload(tx))  # reentrega de Kafka

    assert primera.is_alert and segunda.is_alert
    assert bus.pending(det.settings.alerts_topic) == 1


def test_mensaje_con_campos_extra_no_rompe(detector):
    det, _ = detector
    payload = {
        "tx_id": str(uuid.uuid4()), "card_id": "card-x", "amount": 10.0,
        "country": "ES", "merchant_category": "supermercado",
        "timestamp": BASE_TS, "_label": 0,
    }
    outcome = det.process(payload)
    assert 0.0 <= outcome.score <= 1.0


def test_alerta_duplicada_concurrente_no_rompe(detector):
    """Si otro proceso inserta el mismo tx_id tras la comprobacion, no debe fallar."""
    det, _ = detector
    from fraud.db import Alert
    from fraud.domain import Transaction

    tx = Transaction(
        tx_id=str(uuid.uuid4()), card_id="card-race", amount=999.0, country="NG",
        merchant_category="cripto", timestamp=BASE_TS + 3600,
    )
    with det.session_factory() as session:
        session.add(Alert(card_id=tx.card_id, tx_id=tx.tx_id, amount=tx.amount,
                          country=tx.country, merchant_category=tx.merchant_category,
                          score=0.99, reasons=[]))
        session.commit()

    original = det.session_factory

    class _SinComprobacion:
        """Simula la carrera: la consulta previa no ve la fila ya insertada."""

        def __call__(self):
            session = original()
            session.query = lambda *a, **k: type(
                "Q", (), {"filter_by": lambda self, **kw: self, "first": lambda self: None}
            )()
            return session

    det.session_factory = _SinComprobacion()
    assert det._persist_alert(tx, 0.95, ["x"]) is False
    det.session_factory = original
    with original() as session:
        assert session.query(Alert).filter_by(tx_id=tx.tx_id).count() == 1


def _tx_payload(tx_id="11111111-1111-1111-1111-111111111111"):
    return {"tx_id": tx_id, "card_id": "card-retry", "amount": 25.0, "country": "ES",
            "merchant_category": "supermercado", "timestamp": 1_760_000_000.0}


class _FlakyStore:
    """Feature store que falla `failures` veces (p. ej. Redis caido) y luego funciona."""

    def __init__(self, inner, failures):
        self.inner, self.failures, self.calls = inner, failures, 0

    def update_and_get(self, tx):
        self.calls += 1
        if self.calls <= self.failures:
            raise ConnectionError("redis caido")
        return self.inner.update_and_get(tx)


def test_fallo_transitorio_de_infraestructura_se_reintenta(detector):
    det, bus = detector
    det.feature_store = _FlakyStore(det.feature_store, failures=2)
    bus.publish(det.settings.transactions_topic, _tx_payload())
    sleeps = []
    det.run_forever(retry_delays=(1, 2, 4), sleep=sleeps.append)
    assert sleeps == [1, 2]
    assert det.feature_store.calls == 3


def test_fallo_persistente_se_relanza_sin_descartar_el_mensaje(detector):
    import pytest

    det, bus = detector
    det.feature_store = _FlakyStore(det.feature_store, failures=99)
    bus.publish(det.settings.transactions_topic, _tx_payload())
    bus.publish(det.settings.transactions_topic,
                _tx_payload("22222222-2222-2222-2222-222222222222"))
    sleeps = []
    with pytest.raises(ConnectionError):
        det.run_forever(retry_delays=(1, 2), sleep=sleeps.append)
    assert sleeps == [1, 2]
    # El detector se detiene en el mensaje que falla: el siguiente no se consume.
    assert bus.pending(det.settings.transactions_topic) == 1


def test_mensaje_invalido_se_descarta_sin_volcar_sus_datos(detector, caplog):
    det, bus = detector
    bad = _tx_payload() | {"card_id": "TARJETA-SECRETA", "amount": -5}
    bus.publish(det.settings.transactions_topic, bad)
    bus.publish(det.settings.transactions_topic, ["no", "es", "un", "objeto"])
    bus.publish(det.settings.transactions_topic,
                _tx_payload("33333333-3333-3333-3333-333333333333"))
    sleeps = []
    with caplog.at_level("WARNING"):
        det.run_forever(sleep=sleeps.append)
    assert sleeps == []
    assert bus.pending(det.settings.transactions_topic) == 0
    assert "TARJETA-SECRETA" not in caplog.text
    assert "amount:greater_than" in caplog.text


def test_el_tx_id_sin_validar_se_registra_acotado_y_sin_saltos_de_linea(detector, caplog):
    det, bus = detector
    # 36 caracteres como mucho y con %r: ni entradas de log fabricadas ni un tx_id
    # de kilobytes (el mensaje aun no ha pasado por Transaction).
    bus.publish(det.settings.transactions_topic, _tx_payload("ab\ncd" + "x" * 60))
    with caplog.at_level("WARNING"):
        det.run_forever(sleep=lambda s: None)
    assert bus.pending(det.settings.transactions_topic) == 0
    assert "ab\ncd" not in caplog.text
    assert "'ab\\ncd" + "x" * 31 + "'" in caplog.text
