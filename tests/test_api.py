import pytest
from sqlalchemy import func, select

from fraud.bus import InMemoryBus
from fraud.config import Settings
from fraud.db import Alert, AlertOutbox, build_session_factory
from fraud.detector import FraudDetector
from fraud.features import InMemoryFeatureStore
from fraud.model import load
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


class _BusQueNoSeUsa:
    """Sustituye al bus en memoria del detector de la API: nada debe publicar en el."""

    def publish(self, *args, **kwargs):
        raise AssertionError("POST /score no debe publicar")

    publish_and_wait = publish


def test_score_encola_la_alerta_en_el_outbox_sin_publicarla_ni_tocar_kafka(
    model_dir, tmp_path, monkeypatch
):
    from fastapi.testclient import TestClient

    from fraud.api.main import create_app

    def sin_kafka(*args, **kwargs):
        raise AssertionError("la API no debe conectar con Kafka")

    confluent_kafka = pytest.importorskip("confluent_kafka")
    for clase in ("Producer", "Consumer"):
        monkeypatch.setattr(confluent_kafka, clase, sin_kafka)
    monkeypatch.setattr("fraud.bus.KafkaBus.__init__", sin_kafka)
    # Como en los compose, donde el resto del sistema usa Kafka.
    settings = Settings(environment="test", model_dir=model_dir, bus_backend="kafka",
                        database_url=f"sqlite:///{tmp_path}/fraud_api.db",
                        feature_store_backend="memory")
    with TestClient(create_app(settings)) as c:
        scorer = c.app.state.scorer
        assert scorer.outbox is None  # sin relay
        scorer.bus = _BusQueNoSeUsa()
        assert c.post("/score", json=FRAUD_TX).json()["is_alert"] is True
        with c.app.state.session_factory() as session:
            alerta = session.scalars(select(Alert)).one()
            fila = session.scalars(select(AlertOutbox)).one()
    # La fila se escribio con la alerta y espera al relay del detector.
    assert fila.tx_id == alerta.tx_id and fila.payload["alert_id"] == alerta.id
    assert fila.message_key == alerta.card_id
    assert fila.published_at is None and fila.attempts == 0


def test_score_sin_publicar_alertas_no_escribe_fila_en_el_outbox(model_dir, tmp_path):
    with _client_con(model_dir, tmp_path, environment="test",
                     score_api_publica_alertas=False) as c:
        assert c.post("/score", json=FRAUD_TX).json()["is_alert"] is True
        with c.app.state.session_factory() as session:
            assert session.scalar(select(func.count()).select_from(Alert)) == 1
            assert session.scalar(select(func.count()).select_from(AlertOutbox)) == 0


def test_la_alerta_de_score_la_publica_un_detector_y_no_se_duplica_si_llega_por_kafka(
    client, model_dir
):
    assert client.post("/score", json=FRAUD_TX).json()["is_alert"] is True
    settings = client.app.state.settings.model_copy(update={"alert_threshold": 0.0})
    model, _ = load(model_dir)
    bus = InMemoryBus()
    detector = FraudDetector(model=model, feature_store=InMemoryFeatureStore(), bus=bus,
                             session_factory=build_session_factory(settings.database_url),
                             settings=settings)
    detector.run_forever()  # sin mensajes: solo el barrido del arranque
    assert [m["tx_id"] for m in bus.consume(settings.alerts_topic)] == [FRAUD_TX["tx_id"]]

    # La misma transaccion llega despues por Kafka: ni otra alerta ni otra fila ni otro
    # mensaje en fraud-alerts.
    bus.publish(settings.transactions_topic, FRAUD_TX)
    detector.run_forever()
    assert bus.pending(settings.transactions_topic) == bus.pending(settings.alerts_topic) == 0
    with client.app.state.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(Alert)) == 1
        (fila,) = session.scalars(select(AlertOutbox)).all()
    assert fila.published_at is not None and fila.attempts == 1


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


def test_api_key_con_caracteres_no_ascii_autentica(model_dir, tmp_path):
    """La clave correcta daba 401: Starlette decodifica la cabecera como latin-1 y se
    comparaba el mojibake recodificado en UTF-8 con la clave en UTF-8."""
    clave = "clave-ñ-2026"
    with _client_con(model_dir, tmp_path, environment="test", api_key=clave) as c:
        # curl, httpx y los navegadores la envian en UTF-8
        assert c.get("/stats", headers={"X-API-Key": clave.encode("utf-8")}).status_code == 200
        # y algun cliente en latin-1
        assert c.get("/stats", headers={"X-API-Key": clave.encode("latin-1")}).status_code == 200
        assert c.get("/stats", headers={"X-API-Key": "clave-n-2026"}).status_code == 401
        assert c.get("/stats", headers={"X-API-Key": "clave-ñ-2027".encode()}).status_code == 401


def test_produccion_sin_api_key_no_expone_datos(model_dir, tmp_path):
    with _client_con(model_dir, tmp_path, environment="production") as c:
        assert c.get("/health").status_code == 200
        assert c.get("/alerts").status_code == 503
        assert c.post("/score", json=NORMAL_TX).status_code == 503
