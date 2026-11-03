"""Esquema de la BD al arrancar, sin migraciones, sobre tablas de una version anterior.

Las pruebas de PostgreSQL necesitan FRAUD_TEST_POSTGRES_URL (fixture `postgres_url`,
en conftest.py): sin ella se saltan.
"""

import threading
import time
from datetime import timedelta

import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine import make_url

from fraud.bus import InMemoryBus
from fraud.config import Settings
from fraud.db import (
    INDICE_DE_PURGA,
    LONGITUD_CARD_ID,
    Alert,
    AlertOutbox,
    build_session_factory,
    utcnow,
)
from fraud.detector import FraudDetector
from fraud.features import InMemoryFeatureStore
from fraud.model import load
from fraud.outbox import (
    event_id_de_alerta,
    publicadas_antes_de,
    purgar_publicadas,
    siguiente_pendiente,
)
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


class _InspectorQueLlegaTarde:
    """has_index responde que falta las `n` primeras veces, como a una replica que miro
    el catalogo justo antes de que otra creara el indice."""

    def __init__(self, n):
        self.respuestas = [False] * n

    def __call__(self, bind):
        real = inspect(bind)
        respuestas = self.respuestas

        class _Inspector:
            def has_index(self, tabla, nombre):
                return respuestas.pop(0) if respuestas else real.has_index(tabla, nombre)

        return _Inspector()


def test_si_otra_replica_crea_el_indice_a_la_vez_el_arranque_sigue(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path}/carrera.db"
    build_session_factory(url)  # la otra replica: tabla e indice ya creados
    # Esta miro antes y lo intenta crear tambien: el CREATE choca con el que ya existe.
    monkeypatch.setattr("fraud.db.inspect", _InspectorQueLlegaTarde(2))
    monkeypatch.setattr("fraud.db.CreateIndex", lambda indice, if_not_exists: text(
        f"CREATE INDEX {INDICE_DE_PURGA} ON alert_outbox (published_at)"))
    build_session_factory(url)  # al ver que ya existe, sigue


def test_si_no_se_puede_crear_el_indice_el_arranque_falla(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path}/sin_indice.db"
    _crear_tabla_de_antes(url).dispose()
    monkeypatch.setattr("fraud.db.CreateIndex", lambda indice, if_not_exists: text(
        "CREATE INDEX ix_imposible ON tabla_que_no_existe (x)"))
    with pytest.raises(sa_exc.OperationalError, match="tabla_que_no_existe"):
        build_session_factory(url)


def test_sqlite_arranca_sobre_la_tabla_de_antes_y_conserva_sus_filas(tmp_path, caplog):
    # SQLite no aplica la longitud de VARCHAR: no hay nada que ampliar.
    url = f"sqlite:///{tmp_path}/antes.db"
    antes = _crear_tabla_de_antes(url)
    assert not inspect(antes).has_index("alert_outbox", INDICE_DE_PURGA)
    with caplog.at_level("INFO", logger="fraud.db"):
        factory = build_session_factory(url)
    assert f"creado el indice {INDICE_DE_PURGA}" in caplog.text
    assert inspect(antes).has_index("alert_outbox", INDICE_DE_PURGA)
    with factory() as session:
        session.add(AlertOutbox(**_fila("tx-nueva", "c" * LONGITUD_CARD_ID)))
        session.commit()
    assert _claves(factory) == [TX_DE_ANTES, "c" * LONGITUD_CARD_ID]
    caplog.clear()
    with caplog.at_level("INFO", logger="fraud.db"):
        build_session_factory(url)  # idempotente
    assert "creado" not in caplog.text
    antes.dispose()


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


def _indice_de_purga(engine):
    with engine.connect() as conn:
        return conn.scalar(text("SELECT indexdef FROM pg_indexes WHERE schemaname = "
                                "current_schema() AND indexname = :n"), {"n": INDICE_DE_PURGA})


def test_postgresql_crea_el_indice_de_purga_en_la_tabla_de_antes_y_la_purga_lo_usa(
    postgres_url, caplog
):
    antes = _crear_tabla_de_antes(postgres_url)
    assert _indice_de_purga(antes) is None
    with caplog.at_level("INFO", logger="fraud.db"):
        factory = build_session_factory(postgres_url)
    assert f"creado el indice {INDICE_DE_PURGA}" in caplog.text
    assert _indice_de_purga(antes).endswith("(published_at) WHERE (published_at IS NOT NULL)")
    caplog.clear()
    with caplog.at_level("INFO", logger="fraud.db"):
        build_session_factory(postgres_url).kw["bind"].dispose()
    assert "creado" not in caplog.text  # idempotente

    # La consulta de la purga puede ir por el indice (con pocas filas el planificador
    # prefiere recorrer la tabla: se le quita esa opcion para comprobarlo).
    consulta = publicadas_antes_de(utcnow(), 1000).compile(
        dialect=antes.dialect, compile_kwargs={"render_postcompile": True})
    with antes.connect() as conn:
        conn.execute(text("SET enable_seqscan = off"))
        plan = "\n".join(conn.exec_driver_sql(f"EXPLAIN {consulta}", consulta.params).scalars())
    assert INDICE_DE_PURGA in plan
    factory.kw["bind"].dispose()
    antes.dispose()


def _con_lock_timeout(postgres_url, milisegundos):
    """Fabrica de sesiones que falla si espera un bloqueo mas de `milisegundos`."""
    url = make_url(postgres_url)
    opciones = f"{url.query['options']} -clock_timeout={milisegundos}"
    return build_session_factory(
        url.update_query_dict({"options": opciones}).render_as_string(hide_password=False))


def test_postgresql_purgas_y_barridos_de_varias_replicas_no_se_esperan(postgres_url):
    factory = build_session_factory(postgres_url)
    hace_200_h = utcnow() - timedelta(hours=200)
    with factory() as session:
        for n in range(1, 7):  # 1-4 publicadas hace 200 h; 5 y 6 pendientes (la 5, antigua)
            fila = AlertOutbox(**_fila(f"tx-{n}", f"card-{n}"))
            if n <= 5:
                fila.created_at = hace_200_h
            if n <= 4:
                fila.attempts, fila.published_at = 1, hace_200_h
            session.add(fila)
        session.commit()
    antes_de = utcnow() - timedelta(hours=168)

    # Otra replica, a mitad de su purga, tiene bloqueadas las dos publicadas mas antiguas,
    # y un barrido tiene bloqueada la pendiente mas antigua mientras espera a Kafka.
    otra_purga, barrido = factory(), factory()
    assert len(otra_purga.scalars(publicadas_antes_de(antes_de, 2)).all()) == 2
    assert barrido.scalars(siguiente_pendiente()).first().tx_id == "tx-5"

    # Con lock_timeout de 300 ms, esperar cualquiera de esos bloqueos haria fallar.
    rapida = _con_lock_timeout(postgres_url, 300)
    assert purgar_publicadas(rapida, antes_de=antes_de, lote=10, lotes=3) == 2
    with rapida() as session:
        # Un barrido de otra replica no espera a ninguno: se salta la pendiente que
        # tiene el barrido en curso y toma la siguiente.
        assert session.scalars(siguiente_pendiente()).first().tx_id == "tx-6"
        session.rollback()
    otra_purga.rollback()
    barrido.rollback()
    otra_purga.close()
    barrido.close()

    # Liberadas, se purgan las otras dos publicadas; las pendientes nunca.
    assert purgar_publicadas(rapida, antes_de=antes_de, lote=10, lotes=3) == 2
    with factory() as session:
        assert session.scalars(select(AlertOutbox.tx_id).order_by(AlertOutbox.id)).all() == [
            "tx-5", "tx-6"]
    for fabrica in (factory, rapida):
        fabrica.kw["bind"].dispose()


def test_postgresql_el_indice_tambien_espera_el_bloqueo_poco(postgres_url, bloqueos_breves):
    bloqueos_breves.setattr("fraud.db.INTENTOS_DE_BLOQUEO", 2)
    antes = _crear_tabla_de_antes(postgres_url)
    with antes.begin() as conn:  # la clave ya ancha: solo falta el indice
        conn.execute(text("ALTER TABLE alert_outbox ALTER COLUMN message_key TYPE VARCHAR(40)"))
    retencion = _Retencion(antes, soltar_en=10)
    inicio = time.monotonic()
    try:
        with pytest.raises(sa_exc.OperationalError, match="lock timeout"):
            build_session_factory(postgres_url)
        assert time.monotonic() - inicio < 5
    finally:
        retencion.temporizador.cancel()
        retencion.soltar()
    assert _indice_de_purga(antes) is None
    build_session_factory(postgres_url).kw["bind"].dispose()
    assert _indice_de_purga(antes) is not None
    antes.dispose()


def test_postgresql_varias_replicas_que_arrancan_a_la_vez_sobre_la_tabla_de_antes(
    postgres_url,
):
    """La API y el detector (o varias replicas) ajustan el esquema a la vez sin fallar."""
    antes = _crear_tabla_de_antes(postgres_url)
    Alert.__table__.create(antes)  # en produccion ya existe: create_all no la crea
    with antes.begin() as conn:  # filas, para que construir el indice lleve un rato
        conn.execute(text(
            "INSERT INTO alert_outbox (event_id, tx_id, topic, message_key, payload,"
            " created_at, attempts, published_at)"
            " SELECT md5(g::text)::uuid::text, 'tx-' || g, 'fraud-alerts', 'card-' || g,"
            " '{}'::json, now(), 1, now() FROM generate_series(1, 50000) g"))
    replicas = 4
    barrera = threading.Barrier(replicas)
    fabricas, errores = [], []

    def arrancar():
        barrera.wait()
        try:
            fabricas.append(build_session_factory(postgres_url))
        except Exception as exc:  # noqa: BLE001 - se comprueba abajo
            errores.append(exc)

    hilos = [threading.Thread(target=arrancar) for _ in range(replicas)]
    for hilo in hilos:
        hilo.start()
    for hilo in hilos:
        hilo.join(60)
    assert errores == [] and len(fabricas) == replicas
    assert _longitud_de_la_clave(antes) == LONGITUD_CARD_ID
    assert _indice_de_purga(antes) is not None
    for fabrica in fabricas:
        fabrica.kw["bind"].dispose()
    antes.dispose()
