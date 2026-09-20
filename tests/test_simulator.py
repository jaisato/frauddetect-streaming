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
