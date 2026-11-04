"""Esquema de la BD al arrancar, sin migraciones, sobre tablas de una version anterior.

Las pruebas de PostgreSQL necesitan FRAUD_TEST_POSTGRES_URL (fixture `postgres_url`,
en conftest.py): sin ella se saltan.
"""

import threading
import time
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine import Engine, make_url

from fraud.bus import InMemoryBus
from fraud.config import Settings
from fraud.db import (
    CLAVE_DEL_TURNO_PARA_EL_ESQUEMA,
    ESPERA_A_OTRO_ARRANQUE_SEGUNDOS,
    INDICE_DE_PURGA,
    LONGITUD_CARD_ID,
    Alert,
    AlertOutbox,
    Base,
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

    SENTENCIA = "LOCK TABLE alert_outbox IN ROW EXCLUSIVE MODE"

    def __init__(self, engine, soltar_en):
        self.conn = engine.connect()
        self.conn.execute(text(self.SENTENCIA))
        self.temporizador = threading.Timer(soltar_en, self.soltar)
        self.temporizador.start()
        self._cerrojo = threading.Lock()

    def soltar(self):
        with self._cerrojo:
            if not self.conn.closed:
                self.conn.rollback()
                self.conn.close()


class _OtroArranque(_Retencion):
    """Otro proceso que tiene el turno del esquema (su bloqueo consultivo) hasta soltarlo."""

    SENTENCIA = f"SELECT pg_advisory_xact_lock({CLAVE_DEL_TURNO_PARA_EL_ESQUEMA})"

    def esperar_a_que_esperen(self, arranques, plazo=15):
        """Vuelve cuando `arranques` sesiones estan esperando el turno (sin dormir a ciegas)."""
        fin = time.monotonic() + plazo
        while True:
            with self.conn.engine.connect() as conn:
                esperando = conn.scalar(text(
                    "SELECT count(*) FROM pg_stat_activity"
                    " WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'"))
            if esperando >= arranques:
                return
            assert time.monotonic() < fin, f"esperan el turno {esperando} de {arranques}"
            time.sleep(0.02)


class _ArranquesALaVez:
    """`replicas` arranques a la vez, cada uno en un hilo con su motor (como procesos aparte).

    `opciones`: las de build_session_factory (schema_turn_timeout_seconds).
    """

    def __init__(self, url, replicas, **opciones):
        self.fabricas, self.errores = [], []
        barrera = threading.Barrier(replicas)

        def arrancar():
            barrera.wait()
            try:
                self.fabricas.append(build_session_factory(url, **opciones))
            except Exception as exc:  # noqa: BLE001 - lo comprueba la prueba
                self.errores.append(exc)

        self.hilos = [threading.Thread(target=arrancar) for _ in range(replicas)]
        for hilo in self.hilos:
            hilo.start()

    def esperar(self, plazo=60):
        for hilo in self.hilos:
            hilo.join(plazo)
        assert not any(hilo.is_alive() for hilo in self.hilos), "algun arranque sigue colgado"
        return self.fabricas, self.errores

    def cerrar(self):
        for fabrica in self.fabricas:
            fabrica.kw["bind"].dispose()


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


def _url_con_lock_timeout(postgres_url, milisegundos):
    """La URL con lock_timeout en la conexion: lo que espere un bloqueo mas de eso falla."""
    url = make_url(postgres_url)
    opciones = f"{url.query['options']} -clock_timeout={milisegundos}"
    return url.update_query_dict({"options": opciones}).render_as_string(hide_password=False)


def _con_lock_timeout(postgres_url, milisegundos):
    """Fabrica de sesiones que falla si espera un bloqueo mas de `milisegundos`."""
    return build_session_factory(_url_con_lock_timeout(postgres_url, milisegundos))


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
    arranques = _ArranquesALaVez(postgres_url, 4)
    fabricas, errores = arranques.esperar()
    assert errores == [] and len(fabricas) == 4
    assert _longitud_de_la_clave(antes) == LONGITUD_CARD_ID
    assert _indice_de_purga(antes) is not None
    arranques.cerrar()
    antes.dispose()


@pytest.fixture()
def esquemas_vacios_que_vio_create_all(monkeypatch):
    """Por cada create_all, si encontro el esquema vacio (lo mira ya dentro del turno)."""
    vacios = []
    original = Base.metadata.create_all

    def create_all(bind, **kwargs):
        vacios.append(not inspect(bind).get_table_names())
        return original(bind, **kwargs)

    monkeypatch.setattr(Base.metadata, "create_all", create_all)
    return vacios


def _tablas_e_indices(engine):
    inspector = inspect(engine)
    tablas = set(inspector.get_table_names())
    indices = {i["name"] for t in tablas for i in inspector.get_indexes(t)}
    return tablas, indices


def test_postgresql_varios_arranques_a_la_vez_sobre_una_bd_vacia_crean_el_esquema_una_vez(
    postgres_url, esquemas_vacios_que_vio_create_all, caplog
):
    """La API y el detector en el primer `docker compose up`: ninguno falla.

    Otro proceso tiene el turno cuando llegan los cuatro, para que los cuatro tengan
    que esperarlo y despues pasen uno a uno; sin el turno, los que no llegan primero
    fallan al registrar en el catalogo las tablas que crea el primero.
    """
    admin = create_engine(postgres_url)
    otro = _OtroArranque(admin, soltar_en=15)
    try:
        with caplog.at_level("INFO", logger="fraud.db"):
            arranques = _ArranquesALaVez(postgres_url, 4)
            otro.esperar_a_que_esperen(4)
            otro.soltar()
            fabricas, errores = arranques.esperar()
    finally:
        otro.temporizador.cancel()
        otro.soltar()
    assert errores == [] and len(fabricas) == 4
    assert caplog.text.count("otro proceso lo esta creando o ajustando") == 4
    # Solo el primero encontro el esquema vacio y lo creo; los demas ya lo vieron hecho.
    assert esquemas_vacios_que_vio_create_all == [True, False, False, False]
    tablas, indices = _tablas_e_indices(admin)
    assert tablas == {"alerts", "alert_outbox"}
    assert {"ix_alerts_card_id", "ix_alerts_score", "ix_alert_outbox_pendientes",
            INDICE_DE_PURGA} <= indices
    with fabricas[-1]() as session:  # y se puede escribir con cualquiera de ellos
        session.add(AlertOutbox(**_fila("tx-nueva", "c" * LONGITUD_CARD_ID)))
        session.commit()
    assert _claves(fabricas[0]) == ["c" * LONGITUD_CARD_ID]
    arranques.cerrar()
    admin.dispose()


def test_postgresql_varios_arranques_a_la_vez_sobre_el_esquema_ya_creado(
    postgres_url, esquemas_vacios_que_vio_create_all, caplog
):
    with caplog.at_level("INFO", logger="fraud.db"):
        build_session_factory(postgres_url).kw["bind"].dispose()
    assert "se espera" not in caplog.text  # con el turno libre no se espera a nadie
    admin = create_engine(postgres_url)
    otro = _OtroArranque(admin, soltar_en=15)
    try:
        with caplog.at_level("INFO", logger="fraud.db"):
            arranques = _ArranquesALaVez(postgres_url, 4)
            otro.esperar_a_que_esperen(4)
            otro.soltar()
            fabricas, errores = arranques.esperar()
    finally:
        otro.temporizador.cancel()
        otro.soltar()
    assert errores == [] and len(fabricas) == 4
    assert esquemas_vacios_que_vio_create_all == [True, False, False, False, False]
    assert "creado" not in caplog.text and "ampliada" not in caplog.text
    assert _tablas_e_indices(admin)[0] == {"alerts", "alert_outbox"}
    arranques.cerrar()
    admin.dispose()


def test_postgresql_si_otro_arranque_no_suelta_el_turno_este_falla_sin_colgarse(
    postgres_url, caplog
):
    """Pasada la espera configurada, el arranque falla (y Compose lo reintenta) en vez de
    colgarse."""
    admin = create_engine(postgres_url)
    otro = _OtroArranque(admin, soltar_en=10)
    inicio = time.monotonic()
    try:
        with caplog.at_level("INFO", logger="fraud.db"), pytest.raises(
            sa_exc.OperationalError, match="lock timeout"
        ):
            build_session_factory(postgres_url, schema_turn_timeout_seconds=0.2)
        assert time.monotonic() - inicio < 5
        assert "se espera a que termine (como mucho 0.2 s)" in caplog.text
        assert inspect(admin).get_table_names() == []  # sin turno no toco el esquema
    finally:
        otro.temporizador.cancel()
        otro.soltar()
    factory = build_session_factory(postgres_url)  # Compose lo reintenta y ahora puede
    assert _tablas_e_indices(admin)[0] == {"alerts", "alert_outbox"}
    factory.kw["bind"].dispose()
    admin.dispose()


class _SentenciasDeLosArranques:
    """Las sentencias SQL que ejecutan los arranques: las de cualquier motor menos `admin`."""

    def __init__(self, admin):
        self.admin, self.sentencias = admin, []
        event.listen(Engine, "before_cursor_execute", self._anotar)

    def _anotar(self, conn, cursor, statement, parameters, context, executemany):
        if conn.engine is not self.admin:
            self.sentencias.append(statement)

    def cerrar(self):
        event.remove(Engine, "before_cursor_execute", self._anotar)

    def antes_de_esperar_el_turno(self):
        """Las anteriores a ponerse a esperar el turno (SELECT pg_advisory_xact_lock)."""
        espera = next(i for i, s in enumerate(self.sentencias)
                      if s.startswith("SELECT pg_advisory_xact_lock"))
        return self.sentencias[:espera]


@pytest.mark.parametrize(
    ("opciones", "tope", "lock_timeout"),
    [({}, "como mucho 120 s", ["SET LOCAL lock_timeout = '120000ms'"]),
     ({"schema_turn_timeout_seconds": 0}, "sin limite", ["SET LOCAL lock_timeout = '0ms'"])],
    ids=["120 s por defecto", "0: sin limite"],
)
def test_postgresql_la_espera_del_turno_es_de_120_s_salvo_que_se_configure_otra(
    postgres_url, caplog, opciones, tope, lock_timeout
):
    """La espera es el lock_timeout de la transaccion del turno; con 0 se quita (0 = sin
    limite) y el arranque entra cuando el otro suelta el turno, tarde lo que tarde."""
    admin = create_engine(postgres_url)
    sentencias = _SentenciasDeLosArranques(admin)
    otro = _OtroArranque(admin, soltar_en=15)
    try:
        with caplog.at_level("INFO", logger="fraud.db"):
            arranque = _ArranquesALaVez(postgres_url, 1, **opciones)
            otro.esperar_a_que_esperen(1)
            otro.soltar()
            fabricas, errores = arranque.esperar()
    finally:
        otro.temporizador.cancel()
        otro.soltar()
        sentencias.cerrar()
    assert errores == [] and len(fabricas) == 1
    assert f"se espera a que termine ({tope})" in caplog.text
    antes = sentencias.antes_de_esperar_el_turno()
    assert [s for s in antes if "lock_timeout" in s] == lock_timeout
    assert _tablas_e_indices(admin)[0] == {"alerts", "alert_outbox"}
    arranque.cerrar()
    admin.dispose()


def test_postgresql_sin_limite_se_espera_aunque_la_conexion_traiga_un_lock_timeout(
    postgres_url,
):
    """Con 0, el turno quita el lock_timeout que traiga la conexion (o el rol, o la base de
    datos): si otro tiene el turno mas tiempo que ese, el arranque sigue esperando."""
    admin = create_engine(postgres_url)
    otro = _OtroArranque(admin, soltar_en=15)
    try:
        arranque = _ArranquesALaVez(_url_con_lock_timeout(postgres_url, 300), 1,
                                    schema_turn_timeout_seconds=0)
        otro.esperar_a_que_esperen(1)
        time.sleep(1)  # mas que los 300 ms de la conexion: sigue esperando
        otro.soltar()
        fabricas, errores = arranque.esperar()
    finally:
        otro.temporizador.cancel()
        otro.soltar()
    assert errores == [] and len(fabricas) == 1
    with fabricas[0].kw["bind"].connect() as conn:  # fuera del turno, el de la conexion
        assert conn.scalar(text("SHOW lock_timeout")) == "300ms"
    assert _tablas_e_indices(admin)[0] == {"alerts", "alert_outbox"}
    arranque.cerrar()
    admin.dispose()


def test_sqlite_arranca_sin_pedir_turno(tmp_path):
    """En SQLite (un solo proceso) el arranque crea el esquema sin bloqueo consultivo, se
    configure como se configure la espera del turno."""
    sentencias = []

    def anotar(conn, cursor, statement, parameters, context, executemany):
        sentencias.append(statement)

    event.listen(Engine, "before_cursor_execute", anotar)
    try:
        fichero = f"sqlite:///{tmp_path}/arranque.db"
        # En memoria, en fichero y otra vez; con la espera por defecto, sin limite y breve.
        for url, opciones in (("sqlite://", {}), (fichero, {"schema_turn_timeout_seconds": 0}),
                              (fichero, {"schema_turn_timeout_seconds": 0.2})):
            factory = build_session_factory(url, **opciones)
            assert _tablas_e_indices(factory.kw["bind"])[0] == {"alerts", "alert_outbox"}
            factory.kw["bind"].dispose()
    finally:
        event.remove(Engine, "before_cursor_execute", anotar)
    assert sentencias and not [s for s in sentencias if "advisory" in s or "lock_timeout" in s]


def test_la_espera_del_turno_se_configura_por_entorno_y_rechaza_lo_que_no_tiene_sentido(
    monkeypatch,
):
    assert Settings().schema_turn_timeout_seconds == ESPERA_A_OTRO_ARRANQUE_SEGUNDOS == 120
    monkeypatch.setenv("FRAUD_SCHEMA_TURN_TIMEOUT_SECONDS", "0")
    assert Settings().schema_turn_timeout_seconds == 0
    # Negativa, infinita, NaN o mas que el maximo de lock_timeout de PostgreSQL (2^31-1 ms).
    for valor in (-1, float("inf"), float("nan"), 2**31 / 1000):
        with pytest.raises(ValidationError):
            Settings(schema_turn_timeout_seconds=valor)
    with pytest.raises(ValueError, match="negativo"):
        build_session_factory("sqlite://", schema_turn_timeout_seconds=-1)


def test_la_api_y_el_detector_arrancan_con_la_espera_del_turno_configurada(
    model_dir, tmp_path, monkeypatch
):
    """Las dos entradas pasan schema_turn_timeout_seconds a build_session_factory."""
    from fraud import detector
    from fraud.api.main import create_app

    settings = Settings(environment="test", model_dir=model_dir, schema_turn_timeout_seconds=0,
                        database_url=f"sqlite:///{tmp_path}/entradas.db")
    esperas = []

    def build_session_factory_espia(url, **opciones):
        esperas.append(opciones)
        return build_session_factory(url, **opciones)

    monkeypatch.setattr("fraud.api.main.build_session_factory", build_session_factory_espia)
    with TestClient(create_app(settings)):
        pass
    # El detector lo importa de fraud.db al arrancar (dentro de main).
    monkeypatch.setattr("fraud.db.build_session_factory", build_session_factory_espia)
    monkeypatch.setattr("fraud.config.get_settings", lambda: settings)
    monkeypatch.setattr("fraud.logging_conf.configure_logging", lambda level: None)
    monkeypatch.setattr(detector.FraudDetector, "run_forever", lambda self: None)
    detector.main()
    assert esperas == [{"schema_turn_timeout_seconds": 0}] * 2
