from fraud.simulator import generate_labeled_stream


def test_stream_reproducible():
    a = [(tx.tx_id, label) for tx, label in generate_labeled_stream(50, 300, seed=1)]
    b = [(tx.tx_id, label) for tx, label in generate_labeled_stream(50, 300, seed=1)]
    assert [x[1] for x in a] == [x[1] for x in b]
    assert len(a) >= 300


def test_proporcion_de_fraude_razonable():
    labels = [label for _, label in generate_labeled_stream(100, 3000, fraud_ratio=0.05, seed=3)]
    rate = sum(labels) / len(labels)
    assert 0.02 < rate < 0.35  # los episodios generan varias tx fraudulentas


def test_timestamps_no_decrecientes_en_flujo_normal():
    stream = list(generate_labeled_stream(30, 200, fraud_ratio=0.0, seed=5))
    ts = [tx.timestamp for tx, _ in stream]
    assert all(t2 >= t1 for t1, t2 in zip(ts, ts[1:], strict=False))


def test_transacciones_validas():
    for tx, _ in generate_labeled_stream(20, 100, seed=7):
        assert tx.amount > 0
        assert len(tx.country) == 2
        assert tx.merchant_category


def test_el_simulador_publica_cada_transaccion_con_su_card_id_como_clave(monkeypatch):
    """Con varias particiones, la clave lleva todas las de una tarjeta a la misma."""
    import pytest

    from fraud import simulator
    from fraud.config import Settings

    publicadas = []

    class _Fin(Exception):
        pass

    class _Bus:
        def publish(self, topic, message, *, key=None):
            publicadas.append((topic, message, key))
            if len(publicadas) == 20:
                raise _Fin

    monkeypatch.setattr("fraud.bus.build_bus", lambda settings, **kwargs: _Bus())
    monkeypatch.setattr("fraud.config.get_settings", lambda: Settings(bus_backend="kafka"))
    monkeypatch.setattr("fraud.logging_conf.configure_logging", lambda level: None)
    monkeypatch.setattr(simulator.time, "sleep", lambda segundos: None)
    with pytest.raises(_Fin):
        simulator.run_producer()
    assert len(publicadas) == 20
    for topic, message, key in publicadas:
        assert topic == "transactions"
        assert key == message["card_id"]
        assert "_label" in message
