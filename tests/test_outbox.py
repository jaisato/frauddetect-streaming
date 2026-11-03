"""Outbox transaccional de alertas: escritura atomica, relay, caidas, reentregas y orden."""

import uuid
from datetime import datetime, timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy import event, func, select
from sqlalchemy import exc as sa_exc

from fraud.bus import DeliveryError, InMemoryBus
from fraud.config import Settings
from fraud.db import LONGITUD_CARD_ID, Alert, AlertOutbox, utcnow
from fraud.detector import FraudDetector
from fraud.domain import Transaction
from fraud.outbox import (
    PURGA_CADA_SEGUNDOS,
    RelayOutbox,
    espera_tras_fallos,
    event_id_de_alerta,
    fila_de_outbox,
    publicadas_antes_de,
    purgar_publicadas,
    siguiente_pendiente,
)
from fraud.simulator import BASE_TS

ALERTAS = "fraud-alerts"


def _tx(n):
    return {"tx_id": f"00000000-0000-0000-0000-{n:012d}", "card_id": f"card-outbox-{n}",
            "amount": 999.0, "country": "NG", "merchant_category": "cripto",
            "timestamp": BASE_TS + 3600 + n}


def _tx_ids(*ns):
    return [_tx(n)["tx_id"] for n in ns]


class _Reloj:
    """Reloj monotono que solo avanza a mano."""

    def __init__(self):
        self.ahora = 1000.0

    def __call__(self):
        return self.ahora

    def avanzar(self, segundos):
        self.ahora += segundos


class _Kafka(InMemoryBus):
    """Bus en memoria que, mientras esta `caido` (o para los tx_id de `fallar_en`), no
    confirma la entrega en fraud-alerts. Anota cada intento: (tx_id, clave)."""

    def __init__(self):
        super().__init__()
        self.caido = False
        self.fallar_en = set()
        self.intentos = []

    def publish_and_wait(self, topic, message, timeout=10.0, *, key=None):
        if topic == ALERTAS:
            self.intentos.append((message["tx_id"], key))
            if self.caido or message["tx_id"] in self.fallar_en:
                raise DeliveryError(f"Kafka no confirmo la entrega en {topic} en {timeout:g} s")
        super().publish_and_wait(topic, message, timeout, key=key)

    def publicadas(self):
        """tx_id de las alertas que llegaron al topico, en orden (las consume)."""
        return [m["tx_id"] for m in self.consume(ALERTAS)]


class _ProcesoMuerto(BaseException):
    """El proceso muere (SIGKILL, OOM...): ningun `except Exception` lo intercepta."""


def _muere(*args, **kwargs):
    raise _ProcesoMuerto


@pytest.fixture()
def det(detector):
    det, _ = detector
    det.settings.alert_threshold = 0.0  # toda transaccion es alerta
    det.bus = _Kafka()
    det.outbox = RelayOutbox(reloj=_Reloj())
    return det


def _filas(det):
    with det.session_factory() as session:
        return session.scalars(select(AlertOutbox).order_by(AlertOutbox.id)).all()


def _n_alertas(det):
    with det.session_factory() as session:
        return session.scalar(select(func.count()).select_from(Alert))


def test_la_alerta_y_su_mensaje_se_guardan_juntos_y_se_publican_al_momento(det):
    det.process(_tx(1))

    with det.session_factory() as session:
        alerta = session.scalars(select(Alert)).one()
    (fila,) = _filas(det)
    assert (fila.tx_id, fila.topic, fila.message_key) == (alerta.tx_id, ALERTAS, alerta.card_id)
    assert fila.event_id == event_id_de_alerta(alerta.tx_id)
    assert fila.published_at is not None and fila.attempts == 1 and fila.last_error is None
    # Se publica el mensaje exacto de la fila, con clave card_id.
    assert det.bus.intentos == [(alerta.tx_id, alerta.card_id)]
    (mensaje,) = list(det.bus.consume(ALERTAS))
    assert mensaje == fila.payload
    # Compatible con los consumidores de antes: los mismos campos con los mismos valores.
    assert {k: mensaje[k] for k in ("tx_id", "card_id", "score", "reasons")} == {
        "tx_id": alerta.tx_id, "card_id": alerta.card_id, "score": alerta.score,
        "reasons": alerta.reasons,
    }
    assert mensaje["event_id"] == fila.event_id and mensaje["alert_id"] == alerta.id
    creada = datetime.fromisoformat(mensaje["created_at"])
    assert creada.replace(tzinfo=None) == alerta.created_at.replace(tzinfo=None)


def test_el_event_id_es_estable_por_tx_id():
    tx_id = _tx(1)["tx_id"]
    assert event_id_de_alerta(tx_id) == event_id_de_alerta(tx_id) != event_id_de_alerta("otro")
    assert uuid.UUID(event_id_de_alerta(tx_id)).version == 5
    # Fijado: si cambiara, los consumidores dejarian de deduplicar las republicaciones.
    assert event_id_de_alerta(tx_id) == "c9bee9c7-0b57-53f5-a136-9a1c7cdf0011"


def test_las_alertas_de_una_tarjeta_comparten_clave_y_cada_una_tiene_su_event_id(det):
    """Clave card_id: las alertas de una tarjeta van a la misma particion, en orden."""
    tarjetas = ["card-a", "card-a", "card-b"]
    for n, card_id in zip((1, 2, 3), tarjetas, strict=True):
        det.process(dict(_tx(n), card_id=card_id))
    assert det.bus.intentos == list(zip(_tx_ids(1, 2, 3), tarjetas, strict=True))
    # Para deduplicar nada cambia: el event_id sigue saliendo del tx_id.
    assert [(f.message_key, f.event_id) for f in _filas(det)] == [
        (card_id, event_id_de_alerta(tx_id))
        for card_id, tx_id in zip(tarjetas, _tx_ids(1, 2, 3), strict=True)
    ]


def _alerta_con_fila_de_antes(det, n):
    """Alerta con su fila pendiente tal como la escribia la version anterior: clave tx_id."""
    tx = Transaction(**_tx(n))
    with det.session_factory() as session:
        alerta = Alert(id=str(uuid.uuid4()), created_at=utcnow(), card_id=tx.card_id,
                       tx_id=tx.tx_id, amount=tx.amount, country=tx.country,
                       merchant_category=tx.merchant_category, score=0.99, reasons=[])
        session.add(alerta)
        session.add(fila_de_outbox(alerta, ALERTAS))
        session.flush()
        session.scalars(select(AlertOutbox)).one().message_key = tx.tx_id
        session.commit()


def test_una_fila_pendiente_de_antes_sale_con_la_clave_con_la_que_se_escribio(det):
    _alerta_con_fila_de_antes(det, 1)
    det.process(_tx(2))  # se publica al momento, empezando por la pendiente mas antigua
    assert det.bus.intentos == [(_tx(1)["tx_id"], _tx(1)["tx_id"]),
                                (_tx(2)["tx_id"], _tx(2)["card_id"])]
    assert det.bus.publicadas() == _tx_ids(1, 2)


def test_un_card_id_del_ancho_maximo_va_entero_en_la_clave(det):
    card_id = "c" * LONGITUD_CARD_ID
    det.process(dict(_tx(1), card_id=card_id))
    assert _filas(det)[0].message_key == card_id
    assert det.bus.intentos == [(_tx(1)["tx_id"], card_id)]


def test_la_clave_del_outbox_tiene_el_ancho_de_un_card_id():
    """El mismo en la transaccion, la alerta y la clave: ni se trunca ni se rechaza."""
    (ancho,) = [m.max_length for m in Transaction.model_fields["card_id"].metadata
                if hasattr(m, "max_length")]
    assert ancho == LONGITUD_CARD_ID
    assert Alert.__table__.c.card_id.type.length == LONGITUD_CARD_ID
    assert AlertOutbox.__table__.c.message_key.type.length == LONGITUD_CARD_ID


def test_si_falla_la_insercion_en_el_outbox_no_queda_la_alerta(det):
    # Esquema sin migrar: falta la tabla del outbox (en PostgreSQL, ProgrammingError).
    with det.session_factory() as session:
        AlertOutbox.__table__.drop(session.get_bind())
    det.bus.publish(det.settings.transactions_topic, _tx(1))
    det.bus.publish(det.settings.transactions_topic, _tx(2))
    sleeps = []
    with pytest.raises(sa_exc.OperationalError):
        det.run_forever(retry_delays=(1, 2), sleep=sleeps.append)
    # Se deshace la transaccion entera: ninguna alerta sin su mensaje. Y es un fallo
    # sistemico: se reintenta y para sin confirmar el mensaje.
    assert _n_alertas(det) == 0
    assert sleeps == [1, 2]
    assert det.bus.pending(det.settings.transactions_topic) == 1


def test_si_falla_la_insercion_de_la_alerta_no_queda_fila_en_el_outbox(det):
    """Otro proceso inserta la misma alerta entre la consulta y el commit."""
    tx = Transaction(**_tx(1))
    with det.session_factory() as session:
        session.add(Alert(card_id=tx.card_id, tx_id=tx.tx_id, amount=tx.amount,
                          country=tx.country, merchant_category=tx.merchant_category,
                          score=0.99, reasons=[]))
        session.commit()
    original = det.session_factory

    def sin_comprobacion():
        session = original()
        session.query = lambda *a, **k: type(
            "Q", (), {"filter_by": lambda self, **kw: self, "first": lambda self: None}
        )()
        return session

    det.session_factory = sin_comprobacion
    assert det._persist_alert(tx, 0.95, ["x"]) is False  # IntegrityError: rollback
    det.session_factory = original
    assert _n_alertas(det) == 1 and _filas(det) == []


def test_un_fallo_de_la_bd_al_barrer_no_relanza(det, caplog):
    with det.session_factory() as session:
        AlertOutbox.__table__.drop(session.get_bind())
    with caplog.at_level("ERROR"):
        assert det.outbox.barrer(det.session_factory, det.bus, det.settings) == 0
    assert not det.outbox.sano
    assert "OperationalError en " in caplog.text


def test_si_kafka_no_confirma_la_fila_sigue_pendiente_y_la_publica_un_barrido_posterior(det):
    det.bus.caido = True
    assert det.process(_tx(1)).is_alert  # no relanza: la alerta ya esta en el outbox
    (fila,) = _filas(det)
    assert fila.published_at is None and fila.attempts == 1
    assert fila.last_error.startswith("DeliveryError: Kafka no confirmo la entrega")
    assert not det.outbox.sano

    det.bus.caido = False
    det._barrer_outbox()  # aun no toca: espera el intervalo
    assert len(det.bus.intentos) == 1
    det.outbox.reloj.avanzar(det.settings.outbox_sweep_interval_seconds)
    det._barrer_outbox()
    (fila,) = _filas(det)
    assert fila.published_at is not None and fila.attempts == 2
    assert det.bus.publicadas() == _tx_ids(1)
    assert det.outbox.sano


def test_con_kafka_caido_se_sigue_consumiendo_y_al_volver_se_publica_todo_en_orden(det, caplog):
    det.bus.caido = True
    for n in (1, 2, 3):
        det.bus.publish(det.settings.transactions_topic, _tx(n))
    sleeps = []
    with caplog.at_level("ERROR"):
        det.run_forever(sleep=sleeps.append)  # ni reintenta los mensajes ni relanza
    assert sleeps == [] and not det.descartados
    assert det.bus.pending(det.settings.transactions_topic) == 0
    assert _n_alertas(det) == 3
    assert [f.published_at for f in _filas(det)] == [None, None, None]
    # Un solo intento: tras el fallo no se publica al momento (cada intento bloquea el
    # consumo hasta el timeout) ni se barre antes de tiempo.
    assert len(det.bus.intentos) == 1
    assert "sigue pendiente, reintento en 5 s" in caplog.text

    det.bus.caido = False
    det.outbox.reloj.avanzar(det.settings.outbox_sweep_interval_seconds)
    det._barrer_outbox()
    assert det.bus.publicadas() == _tx_ids(1, 2, 3)
    assert all(f.published_at is not None for f in _filas(det))


def test_los_barridos_fallidos_se_espacian_con_backoff_exponencial(det):
    det.bus.caido = True
    det.process(_tx(1))
    reloj = det.outbox.reloj
    esperas = [det.outbox.proximo_barrido - reloj()]
    for _ in range(6):
        reloj.ahora = det.outbox.proximo_barrido
        det._barrer_outbox()
        esperas.append(det.outbox.proximo_barrido - reloj())
    assert esperas == [5, 10, 20, 40, 60, 60, 60]
    assert len(det.bus.intentos) == 7  # uno por barrido
    assert _filas(det)[0].attempts == 7


def test_una_caida_de_horas_no_desborda_el_backoff(det):
    # Tras ~1025 fallos seguidos 5 * 2**(n-1) ya no cabe en un float (OverflowError).
    det.bus.caido = True
    det.process(_tx(1))
    det.outbox.fallos_seguidos = 5000
    det.outbox.reloj.ahora = det.outbox.proximo_barrido
    det._barrer_outbox()  # no relanza
    assert det.outbox.proximo_barrido - det.outbox.reloj() == 60
    assert det.outbox.fallos_seguidos == 5001


@pytest.mark.parametrize(
    ("intervalo", "esperas"),
    [(5.0, [5, 10, 20, 40, 60, 60]), (0.5, [0.5, 1, 2, 4, 8, 16]),
     (90.0, [90, 90, 90, 90, 90, 90])],
)
def test_espera_tras_fallos(intervalo, esperas):
    # Con un intervalo mayor que el tope, el tope es el propio intervalo.
    assert [espera_tras_fallos(intervalo, n) for n in range(1, 7)] == esperas
    assert espera_tras_fallos(intervalo, 10**6) == max(60.0, intervalo)


@pytest.mark.parametrize("momento", ["tras-el-commit", "esperando-la-confirmacion"])
def test_si_el_proceso_muere_antes_de_marcarla_la_publica_el_barrido_al_arrancar(det, momento):
    if momento == "tras-el-commit":
        det.outbox.tras_alerta = _muere
    else:
        det.bus.publish_and_wait = _muere
    with pytest.raises(_ProcesoMuerto):
        det.process(_tx(1))
    (fila,) = _filas(det)
    assert _n_alertas(det) == 1 and fila.published_at is None

    reiniciado = FraudDetector(model=det.model, feature_store=det.feature_store, bus=_Kafka(),
                               session_factory=det.session_factory, settings=det.settings)
    reiniciado.run_forever(sleep=lambda s: None)  # sin mensajes: el barrido del arranque
    assert reiniciado.bus.publicadas() == _tx_ids(1)
    assert _filas(reiniciado)[0].published_at is not None


def test_una_reentrega_no_duplica_nada_y_publica_la_fila_que_seguia_pendiente(det):
    det.outbox.tras_alerta = _muere  # el proceso muere justo tras el commit
    with pytest.raises(_ProcesoMuerto):
        det.process(_tx(1))
    # Reinicio: el offset no se guardo y Kafka reentrega la transaccion.
    det.outbox = RelayOutbox(reloj=_Reloj())
    det.process(_tx(1))
    assert _n_alertas(det) == 1 and len(_filas(det)) == 1
    assert det.bus.publicadas() == _tx_ids(1)
    # Otra entrega mas no la republica: consta como publicada.
    det.process(_tx(1))
    assert det.bus.pending(ALERTAS) == 0 and len(det.bus.intentos) == 1


def test_una_reentrega_con_kafka_caido_no_duplica_y_la_fila_sale_al_volver(det):
    det.bus.caido = True
    det.process(_tx(1))
    det.process(_tx(1))  # reentrega con Kafka aun caido: no bloquea con otro intento
    assert _n_alertas(det) == 1 and len(_filas(det)) == 1
    assert len(det.bus.intentos) == 1
    det.bus.caido = False
    det.outbox.reloj.avanzar(det.settings.outbox_sweep_interval_seconds)
    det._barrer_outbox()
    assert det.bus.publicadas() == _tx_ids(1)


def _api(det, **kwargs):
    """Como el detector embebido de POST /score: encola (por defecto), nunca publica."""
    return FraudDetector(model=det.model, feature_store=det.feature_store, bus=_Kafka(),
                         session_factory=det.session_factory, settings=det.settings,
                         publicar_alertas=False, **kwargs)


def test_una_alerta_de_post_score_queda_pendiente_y_la_publica_el_relay_del_detector(det):
    api = _api(det)
    api.process(_tx(1))
    # La fila se escribe con la alerta, pero la API ni la intenta publicar: no tiene relay.
    (fila,) = _filas(det)
    assert _n_alertas(det) == 1 and fila.published_at is None and fila.attempts == 0
    assert api.outbox is None and api.bus.intentos == []

    det._barrer_outbox()  # un barrido del detector: al arrancar, tras un mensaje u ocioso
    assert det.bus.publicadas() == _tx_ids(1)
    (fila,) = _filas(det)
    assert fila.published_at is not None and fila.message_key == _tx(1)["card_id"]
    with det.session_factory() as session:
        assert fila.payload["alert_id"] == session.scalars(select(Alert)).one().id


def test_si_la_transaccion_de_post_score_llega_despues_por_kafka_no_se_duplica(det):
    _api(det).process(_tx(1))
    det.process(_tx(1))  # la misma transaccion, ahora consumida de Kafka
    assert _n_alertas(det) == 1 and len(_filas(det)) == 1
    assert det.bus.publicadas() == _tx_ids(1)  # la fila de la API, una sola vez
    det.process(_tx(1))  # otra reentrega: ni otra fila ni otra publicacion
    assert len(_filas(det)) == 1 and len(det.bus.intentos) == 1


def test_con_post_score_sin_publicar_la_alerta_sale_si_su_transaccion_llega_por_kafka(det):
    """FRAUD_SCORE_API_PUBLICA_ALERTAS=false: sin fila; el stream no debe perderla."""
    _api(det, encolar_alertas=False).process(_tx(1))
    assert _n_alertas(det) == 1 and _filas(det) == []
    det._barrer_outbox()
    assert det.bus.publicadas() == []

    det.process(_tx(1))  # la misma transaccion, ahora consumida de Kafka
    (fila,) = _filas(det)
    assert _n_alertas(det) == 1 and fila.published_at is not None
    with det.session_factory() as session:
        alerta = session.scalars(select(Alert)).one()
    assert fila.payload["alert_id"] == alerta.id
    assert det.bus.publicadas() == _tx_ids(1)
    det.process(_tx(1))  # otra reentrega: ni otra fila ni otra publicacion
    assert len(_filas(det)) == 1 and len(det.bus.intentos) == 1


def test_una_alerta_sin_fila_guardada_entre_la_consulta_y_el_commit_recibe_la_suya(
    det, caplog
):
    """POST /score sin publicar guarda la alerta justo despues de que el detector mire."""
    api = _api(det, encolar_alertas=False)
    original = det.session_factory
    carrera = [True]

    def con_carrera():
        session = original()
        query = session.query

        def query_en_carrera(*entidades, **kwargs):
            if carrera[0] and entidades == (Alert,):
                carrera[0] = False
                api.process(_tx(1))
                return type("Q", (), {"filter_by": lambda self, **kw: self,
                                      "first": lambda self: None})()
            return query(*entidades, **kwargs)

        session.query = query_en_carrera
        return session

    det.session_factory = con_carrera
    with caplog.at_level("INFO", logger="fraud.detector"):
        det.process(_tx(1))  # su INSERT choca con el de la API (IntegrityError)
    det.session_factory = original
    assert not carrera[0] and "se encola para publicarla" in caplog.text
    assert _n_alertas(det) == 1 and len(_filas(det)) == 1
    assert det.bus.publicadas() == _tx_ids(1)


def test_un_detector_que_publica_tambien_encola():
    with pytest.raises(ValueError, match="requiere encolar_alertas"):
        FraudDetector(model=None, feature_store=None, bus=InMemoryBus(), session_factory=None,
                      settings=Settings(), encolar_alertas=False)


def test_la_fila_sigue_bloqueada_mientras_se_espera_la_confirmacion(det):
    """El commit (que suelta el FOR UPDATE) llega despues de la entrega, nunca antes."""
    eventos = []
    original = det.session_factory

    def con_commit_espia():
        session = original()
        commit = session.commit

        def commit_espia():
            eventos.append("commit")
            commit()

        session.commit = commit_espia
        return session

    class _KafkaEspia(_Kafka):
        def publish_and_wait(self, topic, message, timeout=10.0, *, key=None):
            eventos.append("publish")
            super().publish_and_wait(topic, message, timeout, key=key)

    det.settings = det.settings.model_copy(update={"outbox_retention_hours": 0})  # sin purga
    det.bus = _KafkaEspia()
    det.bus.caido = True
    det.process(_tx(1))
    det.process(_tx(2))
    det.bus.caido = False
    det.session_factory = con_commit_espia
    eventos.clear()
    det.outbox.reloj.avanzar(5)
    det._barrer_outbox()
    assert eventos == ["publish", "commit", "publish", "commit"]


def test_un_barrido_lento_no_retiene_el_consumo_mas_alla_de_su_plazo(det):
    det.bus.caido = True
    for n in range(1, 6):
        det.process(_tx(n))
    det.bus.caido = False
    reloj = det.outbox.reloj
    reloj.avanzar(5)

    class _KafkaLento(_Kafka):
        """Confirma, pero cada entrega tarda 4 s (por debajo del timeout de 10 s)."""

        def publish_and_wait(self, topic, message, timeout=10.0, *, key=None):
            reloj.avanzar(4)
            super().publish_and_wait(topic, message, timeout, key=key)

    det.bus = _KafkaLento()
    inicio = reloj()
    det._barrer_outbox()
    # Plazo de 10 s: empieza la primera (0 s), la segunda (4 s) y la tercera (8 s), que
    # acaba a los 12 s; ya no empieza la cuarta. Puede quedar cola: el siguiente no espera.
    assert reloj() - inicio == 12
    assert det.bus.publicadas() == _tx_ids(1, 2, 3)
    assert det.outbox.proximo_barrido == reloj()
    det._barrer_outbox()
    assert det.bus.publicadas() == _tx_ids(4, 5)


def test_las_pendientes_salen_en_orden_y_ninguna_adelanta_a_la_que_falla(det):
    det.bus.caido = True
    for n in range(1, 6):
        det.process(_tx(n))
    assert [f.tx_id for f in _filas(det)] == _tx_ids(1, 2, 3, 4, 5)

    # Kafka vuelve pero no confirma la tercera: salen la primera y la segunda y se para.
    det.bus.caido = False
    det.bus.fallar_en = {_tx(3)["tx_id"]}
    det.outbox.reloj.avanzar(5)
    det._barrer_outbox()
    assert [f.published_at is not None for f in _filas(det)] == [True, True, False, False, False]

    det.bus.fallar_en = set()
    det.outbox.reloj.avanzar(10)  # segundo fallo seguido: el doble
    det._barrer_outbox()
    assert det.bus.publicadas() == _tx_ids(1, 2, 3, 4, 5)
    assert [tx_id for tx_id, _ in det.bus.intentos] == _tx_ids(1, 1, 2, 3, 3, 4, 5)


def test_un_barrido_publica_como_mucho_un_lote_y_si_queda_cola_no_espera(det):
    det.settings = det.settings.model_copy(update={"outbox_batch_size": 2})
    det.bus.caido = True
    for n in range(1, 6):
        det.process(_tx(n))
    det.bus.caido = False
    det.outbox.reloj.avanzar(5)

    det._barrer_outbox()
    assert det.bus.pending(ALERTAS) == 2
    assert det.outbox.proximo_barrido == det.outbox.reloj()  # lote completo: sin espera
    det._barrer_outbox()
    det._barrer_outbox()
    assert det.bus.publicadas() == _tx_ids(1, 2, 3, 4, 5)
    # Sin cola, el siguiente vuelve al intervalo.
    assert det.outbox.proximo_barrido == det.outbox.reloj() + 5


def test_en_postgresql_el_barrido_bloquea_la_fila_y_otra_replica_se_la_salta():
    from sqlalchemy.dialects import postgresql, sqlite

    sql = str(siguiente_pendiente().compile(dialect=postgresql.dialect()))
    assert "WHERE alert_outbox.published_at IS NULL ORDER BY alert_outbox.id" in sql
    assert sql.rstrip().endswith("FOR UPDATE SKIP LOCKED")
    # SQLite no tiene FOR UPDATE: SQLAlchemy lo omite y la consulta funciona igual.
    assert "FOR UPDATE" not in str(siguiente_pendiente().compile(dialect=sqlite.dialect()))


# --- Purga de las filas publicadas -------------------------------------------------


def _alerta_y_fila(det, n, *, publicada_hace=None, creada_hace=None):
    """Alerta con su fila: publicada hace `publicada_hace` horas, o pendiente si es None."""
    tx = Transaction(**_tx(n))
    creada = utcnow() - timedelta(hours=creada_hace if creada_hace is not None
                                  else (publicada_hace or 0))
    with det.session_factory() as session:
        alerta = Alert(id=str(uuid.uuid4()), created_at=creada, card_id=tx.card_id,
                       tx_id=tx.tx_id, amount=tx.amount, country=tx.country,
                       merchant_category=tx.merchant_category, score=0.99, reasons=[])
        session.add(alerta)
        fila = fila_de_outbox(alerta, ALERTAS)
        fila.created_at = creada
        if publicada_hace is not None:
            fila.attempts = 1
            fila.published_at = utcnow() - timedelta(hours=publicada_hace)
        session.add(fila)
        session.commit()


def _deletes(det):
    """Cuenta los DELETE sobre alert_outbox que se ejecuten a partir de ahora."""
    sentencias = []

    def anotar(conn, cursor, sql, params, context, executemany):
        if sql.lstrip().upper().startswith("DELETE FROM ALERT_OUTBOX"):
            sentencias.append(sql)

    event.listen(det.session_factory.kw["bind"], "before_cursor_execute", anotar)
    return sentencias


def _tx_ids_en_outbox(det):
    return [f.tx_id for f in _filas(det)]


def test_la_purga_borra_solo_las_publicadas_antes_de_la_retencion(det, caplog):
    assert det.settings.outbox_retention_hours == 168  # una semana por defecto
    _alerta_y_fila(det, 1, publicada_hace=400)
    _alerta_y_fila(det, 2, creada_hace=300)  # pendiente de hace casi dos semanas
    _alerta_y_fila(det, 3, publicada_hace=169)
    _alerta_y_fila(det, 4, publicada_hace=167)
    _alerta_y_fila(det, 5)  # pendiente reciente
    with caplog.at_level("INFO", logger="fraud.outbox"):
        assert det.outbox.purgar(det.session_factory, det.settings) == 2
    assert "purgadas 2 alertas publicadas antes de" in caplog.text
    # Ni las pendientes (por antiguas que sean) ni las publicadas dentro de la
    # retencion; las alertas no se tocan.
    assert _tx_ids_en_outbox(det) == _tx_ids(2, 4, 5)
    assert _n_alertas(det) == 5


def test_purgar_publicadas_va_por_lotes_acotados(det):
    for n in range(1, 6):
        _alerta_y_fila(det, n, publicada_hace=200)
    deletes = _deletes(det)
    antes_de = utcnow() - timedelta(hours=168)
    assert purgar_publicadas(det.session_factory, antes_de=antes_de, lote=2, lotes=2) == 4
    assert len(deletes) == 2 and _tx_ids_en_outbox(det) == _tx_ids(5)  # las mas antiguas
    assert purgar_publicadas(det.session_factory, antes_de=antes_de, lote=2, lotes=2) == 1
    assert len(deletes) == 3 and _filas(det) == []  # un lote a medias: no hay mas


def test_si_la_purga_llena_sus_lotes_sigue_en_el_proximo_barrido(det, monkeypatch):
    monkeypatch.setattr("fraud.outbox.LOTE_DE_PURGA", 2)
    monkeypatch.setattr("fraud.outbox.LOTES_POR_PURGA", 2)
    for n in range(1, 6):
        _alerta_y_fila(det, n, publicada_hace=200)
    reloj = det.outbox.reloj
    det._barrer_outbox()  # la primera purga, al arrancar: 4 filas, puede quedar mas
    assert len(_filas(det)) == 1
    assert det.outbox.proxima_purga == reloj() + det.settings.outbox_sweep_interval_seconds
    reloj.avanzar(det.settings.outbox_sweep_interval_seconds)
    det._barrer_outbox()
    assert _filas(det) == []
    assert det.outbox.proxima_purga == reloj() + PURGA_CADA_SEGUNDOS


def test_la_purga_corre_al_arrancar_y_despues_como_mucho_cada_hora(det):
    _alerta_y_fila(det, 1, publicada_hace=200)
    reloj = det.outbox.reloj
    det._barrer_outbox()
    assert _filas(det) == []
    _alerta_y_fila(det, 2, publicada_hace=200)
    deletes = _deletes(det)
    for _ in range(3):  # barridos tras mensajes u ociosos: aun no toca purgar
        reloj.avanzar(det.settings.outbox_sweep_interval_seconds)
        det._barrer_outbox()
    assert deletes == [] and _tx_ids_en_outbox(det) == _tx_ids(2)
    reloj.ahora = det.outbox.proxima_purga
    det._barrer_outbox()
    assert len(deletes) == 1 and _filas(det) == []


def test_con_retencion_cero_no_se_purga_nunca(det):
    det.settings = det.settings.model_copy(update={"outbox_retention_hours": 0})
    _alerta_y_fila(det, 1, publicada_hace=10_000)
    deletes = _deletes(det)
    for _ in range(3):
        det._barrer_outbox()
        det.outbox.reloj.avanzar(PURGA_CADA_SEGUNDOS)
    assert deletes == [] and _tx_ids_en_outbox(det) == _tx_ids(1)


def test_un_fallo_de_la_purga_se_registra_y_no_para_el_detector(det, monkeypatch, caplog):
    def falla(*args, **kwargs):
        raise sa_exc.OperationalError("DELETE FROM alert_outbox ...", {},
                                      Exception("server closed the connection"))

    monkeypatch.setattr("fraud.outbox.purgar_publicadas", falla)
    for n in (1, 2):
        det.bus.publish(det.settings.transactions_topic, _tx(n))
    with caplog.at_level("ERROR"):
        det.run_forever(sleep=lambda s: None)  # no relanza: sigue consumiendo y publicando
    assert det.bus.publicadas() == _tx_ids(1, 2)
    assert det.bus.pending(det.settings.transactions_topic) == 0
    assert ("Outbox: no se pudieron purgar las alertas publicadas (OperationalError en "
            in caplog.text)
    assert "reintento en 3600 s" in caplog.text
    assert det.outbox.proxima_purga == det.outbox.reloj() + PURGA_CADA_SEGUNDOS


def test_una_alerta_anterior_a_la_retencion_sin_fila_no_se_vuelve_a_publicar(det, caplog):
    """Su fila pudo publicarse y purgarse: encolarla otra vez la duplicaria."""
    _alerta_y_fila(det, 1, publicada_hace=200)
    det.outbox.purgar(det.session_factory, det.settings)
    assert _filas(det) == [] and _n_alertas(det) == 1
    with caplog.at_level("INFO", logger="fraud.detector"):
        det.process(_tx(1))  # su transaccion vuelve a llegar (un reproceso del topico)
    assert _filas(det) == [] and det.bus.intentos == []
    assert "anterior a la retencion" in caplog.text
    # Sin retencion no se purga nada: una alerta antigua sin fila no tuvo nunca fila.
    det.settings = det.settings.model_copy(update={"outbox_retention_hours": 0})
    det.process(_tx(1))
    assert det.bus.publicadas() == _tx_ids(1)


def test_en_postgresql_la_purga_bloquea_sus_filas_y_otra_replica_se_las_salta():
    from sqlalchemy.dialects import postgresql, sqlite

    sql = str(publicadas_antes_de(utcnow(), 10).compile(dialect=postgresql.dialect()))
    assert ("WHERE alert_outbox.published_at IS NOT NULL AND alert_outbox.published_at < "
            in sql)
    assert "ORDER BY alert_outbox.published_at" in sql
    assert sql.rstrip().endswith("FOR UPDATE SKIP LOCKED")
    assert "FOR UPDATE" not in str(publicadas_antes_de(utcnow(), 10).compile(
        dialect=sqlite.dialect()))


@pytest.mark.parametrize(
    ("campo", "valor"),
    [("outbox_sweep_interval_seconds", 0), ("outbox_batch_size", 0),
     ("outbox_publish_timeout_seconds", -1), ("outbox_publish_timeout_seconds", 61),
     ("outbox_retention_hours", -1), ("outbox_retention_hours", float("inf")),
     ("outbox_retention_hours", 10**7)],
)
def test_la_configuracion_del_outbox_rechaza_valores_sin_sentido(campo, valor):
    with pytest.raises(ValidationError):
        Settings(**{campo: valor})


def test_la_configuracion_del_outbox_se_lee_del_entorno(monkeypatch):
    assert Settings().score_api_publica_alertas is True
    assert Settings().outbox_retention_hours == 168
    monkeypatch.setenv("FRAUD_OUTBOX_SWEEP_INTERVAL_SECONDS", "2.5")
    monkeypatch.setenv("FRAUD_OUTBOX_BATCH_SIZE", "7")
    monkeypatch.setenv("FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS", "3")
    monkeypatch.setenv("FRAUD_SCORE_API_PUBLICA_ALERTAS", "false")
    monkeypatch.setenv("FRAUD_OUTBOX_RETENTION_HOURS", "0")
    settings = Settings()
    assert (settings.outbox_sweep_interval_seconds, settings.outbox_batch_size,
            settings.outbox_publish_timeout_seconds) == (2.5, 7, 3.0)
    assert settings.score_api_publica_alertas is False
    assert settings.outbox_retention_hours == 0
