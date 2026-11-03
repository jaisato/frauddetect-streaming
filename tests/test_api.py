from fraud.simulator import BASE_TS

NORMAL_TX = {
    "tx_id": "11111111-1111-1111-1111-111111111111",
    "card_id": "card-api-1",
    "amount": 25.0,
    "country": "ES",
    "merchant_category": "supermercado",
    "timestamp": BASE_TS + 12 * 3600,
}

FRAUD_TX = {
    "tx_id": "22222222-2222-2222-2222-222222222222",
    "card_id": "card-api-1",
    "amount": 1500.0,
    "country": "NG",
    "merchant_category": "cripto",
    "timestamp": BASE_TS + 3 * 3600,
}


def test_health_y_model_info(client):
    assert client.get("/health").status_code == 200
    info = client.get("/model/info").json()
    assert info["metrics"]["roc_auc"] > 0.9
    assert len(info["feature_names"]) == 8


def test_score_normal_vs_fraude(client):
    normal = client.post("/score", json=NORMAL_TX).json()
    fraud = client.post("/score", json=FRAUD_TX).json()
    assert 0 <= normal["score"] <= 1
    assert fraud["score"] > normal["score"]
    assert fraud["is_alert"] is True
    assert fraud["reasons"]


def test_alertas_persistidas_y_consultables(client):
    client.post("/score", json=FRAUD_TX)
    resp = client.get("/alerts")
    assert resp.status_code == 200
    alerts = resp.json()["alerts"]
    assert any(a["tx_id"] == FRAUD_TX["tx_id"] for a in alerts)

    alert = alerts[0]
    detail = client.get(f"/alerts/{alert['id']}").json()
    assert detail["card_id"] == alert["card_id"]


def test_score_persiste_la_alerta_sin_fila_en_el_outbox(client):
    """POST /score no publica en fraud-alerts: su alerta no pasa por el outbox."""
    from sqlalchemy import func, select

    from fraud.db import Alert, AlertOutbox

    assert client.post("/score", json=FRAUD_TX).json()["is_alert"] is True
    with client.app.state.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Alert)) == 1
        assert session.scalar(select(func.count()).select_from(AlertOutbox)) == 0


def test_filtros_de_alertas(client):
    client.post("/score", json=FRAUD_TX)
    resp = client.get("/alerts", params={"card_id": "card-api-1", "min_score": 0.8})
    assert all(a["score"] >= 0.8 for a in resp.json()["alerts"])
    resp = client.get("/alerts", params={"card_id": "no-existe"})
    assert resp.json()["alerts"] == []


def test_alerta_inexistente_404(client):
    assert client.get("/alerts/00000000-0000-0000-0000-000000000000").status_code == 404


def test_stats(client):
    client.post("/score", json=FRAUD_TX)
    stats = client.get("/stats").json()
    assert stats["total_alerts"] >= 1
    assert stats["top_cards"]


def test_validacion_de_transaccion(client):
    invalida = dict(NORMAL_TX, amount=-5)
    assert client.post("/score", json=invalida).status_code == 422


def test_sqlite_crea_el_directorio_de_la_base_de_datos(tmp_path):
    from fraud.db import build_session_factory

    db_path = tmp_path / "no" / "existe" / "fraud.db"
    with build_session_factory(f"sqlite:///{db_path}")() as session:
        assert session.bind is not None
    assert db_path.exists()


def test_score_rechaza_campos_fuera_de_limites(client):
    import pytest

    casos = [
        dict(NORMAL_TX, card_id="c" * 41),
        dict(NORMAL_TX, tx_id="t" * 37),
        dict(NORMAL_TX, merchant_category="m" * 41),
        dict(NORMAL_TX, amount="Infinity"),
        dict(NORMAL_TX, timestamp="NaN"),
    ]
    for caso in casos:
        resp = client.post("/score", json=caso)
        if resp.status_code != 422:
            pytest.fail(f"{caso} -> {resp.status_code}")


def test_sqlite_en_memoria_se_comparte_entre_hilos():
    """Los endpoints sync corren en el threadpool: deben ver las tablas creadas."""
    from concurrent.futures import ThreadPoolExecutor

    from sqlalchemy import inspect

    from fraud.db import build_session_factory

    factory = build_session_factory("sqlite:///:memory:")

    def tablas():
        with factory() as session:
            return inspect(session.connection()).get_table_names()

    with ThreadPoolExecutor(max_workers=1) as pool:
        assert pool.submit(tablas).result() == tablas() != []


def test_score_rechaza_card_id_desbordado(client):
    """El ancho de `card_id` replica la columna: 40 caracteres, no 10 KB."""
    resp = client.post(
        "/score",
        json={
            "tx_id": "t-1",
            "card_id": "c" * 5000,
            "amount": 10.0,
            "country": "ES",
            "merchant_category": "moda",
            "timestamp": 1_700_000_000.0,
        },
    )
    assert resp.status_code == 422


def test_score_rechaza_importe_infinito(client):
    """JSON no tiene literal de infinito, pero 1e400 se descodifica como inf."""
    # Se envia el cuerpo en crudo: `1e400` es JSON valido como texto, y es
    # json.loads quien lo convierte en inf. El propio cliente de pruebas se
    # niega a serializar float("inf"), asi que no serviria pasarlo por `json=`.
    body = (
        '{"tx_id": "t-2", "card_id": "c-1", "amount": 1e400, "country": "ES", '
        '"merchant_category": "moda", "timestamp": 1700000000.0}'
    )
    resp = client.post("/score", content=body, headers={"Content-Type": "application/json"})
    assert resp.status_code == 422


def _client_con(model_dir, tmp_path, **overrides):
    from fastapi.testclient import TestClient

    from fraud.api.main import create_app
    from fraud.config import Settings

    settings = Settings(
        model_dir=model_dir,
        database_url=f"sqlite:///{tmp_path}/fraud_auth.db",
        bus_backend="memory",
        feature_store_backend="memory",
        **overrides,
    )
    return TestClient(create_app(settings))


def test_api_key_obligatoria_si_esta_configurada(model_dir, tmp_path):
    with _client_con(model_dir, tmp_path, environment="test", api_key="s3creta") as c:
        assert c.get("/health").status_code == 200
        for path in ("/alerts", "/stats", "/model/info"):
            assert c.get(path).status_code == 401
            assert c.get(path, headers={"X-API-Key": "otra"}).status_code == 401
            assert c.get(path, headers={"X-API-Key": "s3creta"}).status_code == 200
        assert c.post("/score", json=NORMAL_TX).status_code == 401
        ok = c.post("/score", json=NORMAL_TX, headers={"X-API-Key": "s3creta"})
        assert ok.status_code == 200
        # Una clave no ASCII es un 401, no un error del servidor
        headers = {"X-API-Key": "contraseña".encode("latin-1")}
        assert c.get("/alerts", headers=headers).status_code == 401


def test_produccion_sin_api_key_no_expone_datos(model_dir, tmp_path):
    with _client_con(model_dir, tmp_path, environment="production") as c:
        assert c.get("/health").status_code == 200
        assert c.get("/alerts").status_code == 503
        assert c.post("/score", json=NORMAL_TX).status_code == 503
