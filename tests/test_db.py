"""Esquema de la BD al arrancar, sin migraciones, sobre tablas de una version anterior.

Las pruebas de PostgreSQL necesitan FRAUD_TEST_POSTGRES_URL (fixture `postgres_url`,
en conftest.py): sin ella se saltan.
"""

import threading
import time

import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy import exc as sa_exc

from fraud.bus import InMemoryBus
from fraud.config import Settings
from fraud.db import LONGITUD_CARD_ID, AlertOutbox, build_session_factory, utcnow
from fraud.detector import FraudDetector
from fraud.features import InMemoryFeatureStore
from fraud.model import load
from fraud.outbox import event_id_de_alerta
from fraud.simulator import BASE_TS

# alert_outbox tal como la creaba create_all cuando la clave era el tx_id (PR #11).
_COLUMNAS_DE_ANTES = """
    event_id VARCHAR(36) NOT NULL, tx_id VARCHAR(36) NOT NULL,
    topic VARCHAR(249) NOT NULL, message_key VARCHAR(36) NOT NULL, payload JSON NOT NULL,
    created_at {ts} NOT NULL, attempts INTEGER NOT NULL, last_attempt_at {ts},
    last_error VARCHAR(500), published_at {ts},
    PRIMARY KEY (id), UNIQUE (event_id), UNIQUE (tx_id)"""
OUTBOX_CON_CLAVE_TX_ID = {
    "postgresql": [
        "CREATE TABLE alert_outbox (id BIGSERIAL NOT NULL,"
        + _COLUMNAS_DE_ANTES.format(ts="TIMESTAMP WITH TIME ZONE") + ")",
        "CREATE INDEX ix_alert_outbox_pendientes ON alert_outbox (id) WHERE published_at IS NULL",
    ],
    "sqlite": [
        "CREATE TABLE alert_outbox (id INTEGER NOT NULL," + _COLUMNAS_DE_ANTES.format(ts="DATETIME")
        + ")",
        "CREATE INDEX ix_alert_outbox_pendientes ON alert_outbox (id) WHERE published_at IS NULL",
    ],
}

TX_DE_ANTES = "00000000-0000-0000-0000-00000000a001"


def _fila(tx_id, clave):
    return {
        "event_id": event_id_de_alerta(tx_id), "tx_id": tx_id, "topic": "fraud-alerts",
        "message_key": clave, "payload": {"tx_id": tx_id}, "created_at": utcnow(), "attempts": 0,
    }


def _crear_tabla_de_antes(url):
    """La tabla de la version anterior, con una fila pendiente escrita con clave tx_id."""
    engine = create_engine(url)
    with engine.begin() as conn:
        for sentencia in OUTBOX_CON_CLAVE_TX_ID[engine.dialect.name]:
            conn.execute(text(sentencia))
        conn.execute(AlertOutbox.__table__.insert().values(_fila(TX_DE_ANTES, TX_DE_ANTES)))
    return engine


def _longitud_de_la_clave(engine):
    (columna,) = [c for c in inspect(engine).get_columns("alert_outbox")
                  if c["name"] == "message_key"]
    return columna["type"].length


def _claves(factory):
    with factory() as session:
        return session.scalars(select(AlertOutbox.message_key).order_by(AlertOutbox.id)).all()


def test_sqlite_arranca_sobre_la_tabla_de_antes_y_conserva_sus_filas(tmp_path):
    # SQLite no aplica la longitud de VARCHAR: no hay nada que ampliar.
    url = f"sqlite:///{tmp_path}/antes.db"
    _crear_tabla_de_antes(url).dispose()
    factory = build_session_factory(url)
    with factory() as session:
        session.add(AlertOutbox(**_fila("tx-nueva", "c" * LONGITUD_CARD_ID)))
        session.commit()
    assert _claves(factory) == [TX_DE_ANTES, "c" * LONGITUD_CARD_ID]


def test_postgresql_amplia_la_clave_de_la_tabla_de_antes_una_sola_vez(postgres_url, caplog):
    antes = _crear_tabla_de_antes(postgres_url)
    # Sin ampliar, PostgreSQL rechaza la clave de un card_id de 40 caracteres.
    with pytest.raises(sa_exc.DataError), antes.begin() as conn:
        conn.execute(AlertOutbox.__table__.insert().values(_fila("tx-x", "c" * LONGITUD_CARD_ID)))

    with caplog.at_level("INFO", logger="fraud.db"):
        factory = build_session_factory(postgres_url)
    assert "message_key ampliada de VARCHAR(36) a VARCHAR(40)" in caplog.text
    assert _longitud_de_la_clave(antes) == LONGITUD_CARD_ID
    with factory() as session:
        session.add(AlertOutbox(**_fila("tx-nueva", "c" * LONGITUD_CARD_ID)))
        session.commit()
    # La fila pendiente de antes sigue igual, con su clave tx_id.
    assert _claves(factory) == [TX_DE_ANTES, "c" * LONGITUD_CARD_ID]

    # Idempotente: el siguiente arranque ve la columna ya ancha y no toca nada.
    caplog.clear()
    with caplog.at_level("INFO", logger="fraud.db"):
        build_session_factory(postgres_url).kw["bind"].dispose()
    assert "ampliada" not in caplog.text
    factory.kw["bind"].dispose()
    antes.dispose()


def test_postgresql_una_tabla_nueva_nace_con_la_clave_ancha(postgres_url, caplog):
    with caplog.at_level("INFO", logger="fraud.db"):
        factory = build_session_factory(postgres_url)
    assert "ampliada" not in caplog.text
    assert _longitud_de_la_clave(factory.kw["bind"]) == LONGITUD_CARD_ID
    factory.kw["bind"].dispose()


@pytest.fixture()
def bloqueos_breves(monkeypatch):
    """Esperas de bloqueo de 200 ms y pausas de 50 ms entre intentos, para ir rapido."""
    monkeypatch.setattr("fraud.db.ESPERA_DE_BLOQUEO", "200ms")
    monkeypatch.setattr("fraud.db.PAUSA_ENTRE_INTENTOS_SEGUNDOS", (0.05, 0.05))
    return monkeypatch


class _Retencion:
    """Otra transaccion que retiene alert_outbox (un INSERT en curso) hasta soltarla.

    `soltar_en` la suelta desde otro hilo pasados esos segundos; si para entonces el
    arranque sigue esperando, es que no respeto su lock_timeout.
    """

    def __init__(self, engine, soltar_en):
        self.conn = engine.connect()
        self.conn.execute(text("LOCK TABLE alert_outbox IN ROW EXCLUSIVE MODE"))
        self.temporizador = threading.Timer(soltar_en, self.soltar)
        self.temporizador.start()
        self._cerrojo = threading.Lock()

    def soltar(self):
        with self._cerrojo:
            if not self.conn.closed:
                self.conn.rollback()
                self.conn.close()


def test_postgresql_si_la_tabla_sigue_retenida_el_arranque_falla_sin_colgarse(
    postgres_url, bloqueos_breves, caplog
):
    """Cada intento espera el bloqueo 200 ms; agotados los intentos, el arranque falla."""
    bloqueos_breves.setattr("fraud.db.INTENTOS_DE_BLOQUEO", 3)
    antes = _crear_tabla_de_antes(postgres_url)
    retencion = _Retencion(antes, soltar_en=10)
    inicio = time.monotonic()
    try:
        with caplog.at_level("WARNING", logger="fraud.db"), pytest.raises(
            sa_exc.OperationalError, match="lock timeout"
        ):
            build_session_factory(postgres_url)
        assert time.monotonic() - inicio < 5  # 3 intentos de 200 ms, no los 10 s
    finally:
        retencion.temporizador.cancel()
        retencion.soltar()
    assert "intento 1 de 3" in caplog.text and "intento 2 de 3" in caplog.text
    factory = build_session_factory(postgres_url)  # Compose lo reintenta y ahora puede
    assert _longitud_de_la_clave(antes) == LONGITUD_CARD_ID
    factory.kw["bind"].dispose()
    antes.dispose()


def test_postgresql_si_la_tabla_se_libera_entre_intentos_el_arranque_sigue(
    postgres_url, bloqueos_breves, caplog
):
    antes = _crear_tabla_de_antes(postgres_url)
    retencion = _Retencion(antes, soltar_en=0.5)
    try:
        with caplog.at_level("WARNING", logger="fraud.db"):
            factory = build_session_factory(postgres_url)
    finally:
        retencion.temporizador.cancel()
        retencion.soltar()
    assert "intento 1 de 10" in caplog.text
    assert _longitud_de_la_clave(antes) == LONGITUD_CARD_ID
    factory.kw["bind"].dispose()
    antes.dispose()


def test_postgresql_una_alerta_de_un_card_id_de_40_caracteres_se_guarda_y_se_publica(
    postgres_url, model_dir
):
    _crear_tabla_de_antes(postgres_url).dispose()
    settings = Settings(environment="test", model_dir=model_dir, database_url=postgres_url,
                        alert_threshold=0.0)
    model, _ = load(model_dir)
    bus = InMemoryBus()
    det = FraudDetector(model=model, feature_store=InMemoryFeatureStore(), bus=bus,
                        session_factory=build_session_factory(postgres_url), settings=settings)
    card_id = "c" * LONGITUD_CARD_ID
    det.process({"tx_id": "00000000-0000-0000-0000-00000000a002", "card_id": card_id,
                 "amount": 999.0, "country": "NG", "merchant_category": "cripto",
                 "timestamp": BASE_TS})
    # La fila de antes sale primero (orden de creacion), con su clave; despues la nueva.
    assert [m["tx_id"] for m in bus.consume("fraud-alerts")] == [
        TX_DE_ANTES, "00000000-0000-0000-0000-00000000a002"]
    assert _claves(det.session_factory) == [TX_DE_ANTES, card_id]
    det.session_factory.kw["bind"].dispose()
