import errno
import random
import socket
import uuid

import pytest
from sqlalchemy import exc as sa_exc

from fraud.bus import InMemoryBus
from fraud.detector import es_fallo_transitorio_o_sistemico
from fraud.simulator import BASE_TS, CustomerProfile, _fraud_episode, _normal_tx
from tests import errores_redis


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
    """Feature store que falla `failures` veces (por defecto, Redis caido) y luego funciona."""

    def __init__(self, inner, failures, exc=None):
        self.inner, self.failures, self.calls = inner, failures, 0
        self.exc = exc

    def update_and_get(self, tx):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc or ConnectionError("redis caido")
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


class _StoreEnvenenado:
    """Feature store que falla siempre con `exc` para un tx_id: un fallo permanente."""

    def __init__(self, inner, tx_id, exc):
        self.inner, self.tx_id, self.exc, self.calls = inner, tx_id, exc, 0

    def update_and_get(self, tx):
        self.calls += 1
        if tx.tx_id == self.tx_id:
            raise self.exc
        return self.inner.update_and_get(tx)


def _dbapi(cls, **kwargs):
    # Como las crea SQLAlchemy: sentencia, parametros (con datos de la tarjeta) y el
    # error original del driver.
    return cls("INSERT INTO alerts (card_id) VALUES (%(card_id)s)",
               {"card_id": "TARJETA-SECRETA"}, Exception("fallo del driver"), **kwargs)


@pytest.mark.parametrize(
    ("exc", "se_reintenta"),
    [
        # Transitorios: BD caida o desconectada, pool agotado, red, cola llena.
        (_dbapi(sa_exc.OperationalError), True),
        (_dbapi(sa_exc.InterfaceError), True),
        (sa_exc.DisconnectionError("conexion perdida"), True),
        (sa_exc.TimeoutError("QueuePool limit reached"), True),
        (_dbapi(sa_exc.InternalError, connection_invalidated=True), True),
        (BufferError("Local: Queue full"), True),
        (ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused"), True),
        (TimeoutError("timed out"), True),
        (socket.gaierror(socket.EAI_NONAME, "Name or service not known"), True),
        (OSError(errno.ENETUNREACH, "Network is unreachable"), True),
        # Sistemicos: esquema de la BD sin migrar, falla para todos los mensajes.
        (_dbapi(sa_exc.ProgrammingError), True),
        (sa_exc.NoSuchTableError("alerts"), True),
        (sa_exc.NoSuchColumnError("score"), True),
        # Permanentes: propios del mensaje.
        (_dbapi(sa_exc.DataError), False),
        (FileNotFoundError(errno.ENOENT, "No such file or directory"), False),
        (KeyError("recent"), False),
        (ValueError("estado corrupto"), False),
        (TypeError("unsupported operand"), False),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, BaseException) else None,
)
def test_clasificacion_de_fallos(exc, se_reintenta):
    assert es_fallo_transitorio_o_sistemico(exc) is se_reintenta


def test_clasificacion_de_fallos_de_redis():
    redis_exc = pytest.importorskip("redis.exceptions")
    # No heredan del ConnectionError de Python: hay que nombrarlas.
    assert es_fallo_transitorio_o_sistemico(redis_exc.ConnectionError("Error 111 connecting"))
    assert es_fallo_transitorio_o_sistemico(redis_exc.TimeoutError("Timeout reading from socket"))
    assert es_fallo_transitorio_o_sistemico(redis_exc.BusyLoadingError("Redis is loading"))
    assert not es_fallo_transitorio_o_sistemico(redis_exc.ResponseError("WRONGTYPE Operation"))


@pytest.mark.parametrize("modo", ["directo", "pipeline", "cluster"])
@pytest.mark.parametrize("linea", errores_redis.RECHAZAN_ESCRITURAS, ids=errores_redis.codigo)
def test_redis_que_rechaza_las_escrituras_es_fallo_sistemico(linea, modo):
    exc = errores_redis.error_redis(linea, cluster=modo == "cluster",
                                    en_pipeline=modo == "pipeline")
    assert es_fallo_transitorio_o_sistemico(exc)


@pytest.mark.parametrize("modo", ["directo", "pipeline", "cluster"])
@pytest.mark.parametrize("linea", errores_redis.ERRORES_DE_DATOS, ids=errores_redis.codigo)
def test_un_error_de_datos_de_redis_es_permanente(linea, modo):
    exc = errores_redis.error_redis(linea, cluster=modo == "cluster",
                                    en_pipeline=modo == "pipeline")
    assert not es_fallo_transitorio_o_sistemico(exc)


def test_clasificacion_de_fallos_de_kafka():
    kafka = pytest.importorskip("confluent_kafka")
    error, exception = kafka.KafkaError, kafka.KafkaException
    assert es_fallo_transitorio_o_sistemico(exception(error(error._TRANSPORT, retriable=True)))
    # produce() da el error fatal del productor con el codigo y sin la marca fatal()
    assert es_fallo_transitorio_o_sistemico(exception(error(error._FATAL)))
    assert not es_fallo_transitorio_o_sistemico(exception(error(error.MSG_SIZE_TOO_LARGE)))


def test_fallo_permanente_se_descarta_y_sigue_con_el_siguiente(detector, caplog):
    det, bus = detector
    # Estado corrupto de la tarjeta: fallaria igual en cada reintento y reinicio.
    det.feature_store = _StoreEnvenenado(det.feature_store, _tx_payload()["tx_id"],
                                         KeyError("recent"))
    bus.publish(det.settings.transactions_topic, _tx_payload())
    bus.publish(det.settings.transactions_topic,
                _tx_payload("22222222-2222-2222-2222-222222222222"))
    sleeps = []
    with caplog.at_level("ERROR"):
        det.run_forever(sleep=sleeps.append)  # no relanza
    assert sleeps == []
    assert det.feature_store.calls == 2  # el siguiente mensaje se proceso
    assert bus.pending(det.settings.transactions_topic) == 0
    assert det.descartados["permanent"] == 1
    assert "Fallo permanente" in caplog.text and "KeyError" in caplog.text
    assert "tx_id='11111111-1111-1111-1111-111111111111'" in caplog.text
    assert "detector.py:" in caplog.text  # donde fallo, sin el mensaje de la excepcion


def test_dataerror_es_fallo_permanente_y_no_vuelca_los_parametros(detector, caplog):
    det, bus = detector
    det.feature_store = _StoreEnvenenado(det.feature_store, _tx_payload()["tx_id"],
                                         _dbapi(sa_exc.DataError))
    bus.publish(det.settings.transactions_topic, _tx_payload())
    sleeps = []
    with caplog.at_level("ERROR"):
        det.run_forever(sleep=sleeps.append)
    assert sleeps == []
    assert det.descartados["permanent"] == 1
    assert "DataError" in caplog.text
    assert "TARJETA-SECRETA" not in caplog.text


@pytest.mark.parametrize("cls", [sa_exc.OperationalError, sa_exc.ProgrammingError],
                         ids=["bd-caida", "esquema-sin-migrar"])
def test_fallo_transitorio_o_sistemico_de_la_bd_se_reintenta_y_se_relanza(detector, cls):
    det, bus = detector
    det.feature_store = _FlakyStore(det.feature_store, failures=99, exc=_dbapi(cls))
    bus.publish(det.settings.transactions_topic, _tx_payload())
    bus.publish(det.settings.transactions_topic,
                _tx_payload("22222222-2222-2222-2222-222222222222"))
    sleeps = []
    with pytest.raises(cls):
        det.run_forever(retry_delays=(1, 2), sleep=sleeps.append)
    assert sleeps == [1, 2]
    assert bus.pending(det.settings.transactions_topic) == 1
    assert not det.descartados


def test_con_dlq_los_mensajes_descartados_se_publican_con_su_motivo(detector):
    det, bus = detector
    det.settings = det.settings.model_copy(update={"dlq_topic": "transactions-dlq"})
    det.feature_store = _StoreEnvenenado(det.feature_store, _tx_payload()["tx_id"],
                                         KeyError("recent"))
    permanente = _tx_payload()
    invalido = _tx_payload("22222222-2222-2222-2222-222222222222") | {"amount": -5}
    for payload in (permanente, invalido, _tx_payload("33333333-3333-3333-3333-333333333333")):
        bus.publish(det.settings.transactions_topic, payload)
    det.run_forever(sleep=lambda s: None)
    dlq = list(bus.consume("transactions-dlq"))
    assert [m["reason"] for m in dlq] == ["permanent", "invalid"]
    assert dlq[0]["error_type"] == "KeyError" and dlq[0]["payload"] == permanente
    assert dlq[0]["source_topic"] == det.settings.transactions_topic
    assert dlq[1]["error_type"] == "ValidationError"
    assert "amount:greater_than" in dlq[1]["errors"]
    assert bus.pending(det.settings.transactions_topic) == 0


class _BusConDlqRota(InMemoryBus):
    def __init__(self, exc):
        super().__init__()
        self.exc = exc

    def publish(self, topic, message):
        if topic == "transactions-dlq":
            raise self.exc
        super().publish(topic, message)


@pytest.mark.parametrize(
    ("exc", "relanza"),
    [(BufferError("Local: Queue full"), True), (ValueError("rechazado"), False)],
    ids=["dlq-caida", "dlq-rechaza"],
)
def test_si_no_se_puede_publicar_en_la_dlq(detector, exc, relanza):
    det, _ = detector
    det.bus = bus = _BusConDlqRota(exc)
    det.settings = det.settings.model_copy(update={"dlq_topic": "transactions-dlq"})
    det.feature_store = _StoreEnvenenado(det.feature_store, _tx_payload()["tx_id"],
                                         KeyError("recent"))
    bus.publish(det.settings.transactions_topic, _tx_payload())
    bus.publish(det.settings.transactions_topic,
                _tx_payload("22222222-2222-2222-2222-222222222222"))
    if relanza:
        # DLQ no disponible: no se pierde el mensaje, se relanza sin confirmarlo.
        with pytest.raises(BufferError):
            det.run_forever(sleep=lambda s: None)
        assert bus.pending(det.settings.transactions_topic) == 1
    else:
        det.run_forever(sleep=lambda s: None)
        assert bus.pending(det.settings.transactions_topic) == 0
    assert det.descartados["permanent"] == 1
