import json
import time

import pytest
from sqlalchemy import exc as sa_exc
from sqlalchemy import select

from fraud.bus import DeliveryError, KafkaBus, KafkaException
from fraud.db import AlertOutbox
from fraud.outbox import RelayOutbox
from tests import errores_redis


class _Msg:
    def __init__(self, value):
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value


class _FakeConsumer:
    def __init__(self, messages, fallar_store_en=(), fallar_close=False):
        self.messages = list(messages)
        self.stored = []
        self.commits = []
        self.on_revoke = None
        self.closed = False
        self._fallar_store_en = set(fallar_store_en)
        self._fallar_close = fallar_close

    def subscribe(self, topics, **callbacks):
        self.on_revoke = callbacks.get("on_revoke")

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def store_offsets(self, message):
        if message in self._fallar_store_en:
            # Lo que hace confluent-kafka cuando la particion ya no esta asignada
            raise KafkaException("Local: Erroneous state")
        self.stored.append(message)

    def commit(self, asynchronous=True):
        self.commits.append(asynchronous)
        if not self.stored:
            raise KafkaException("Local: No offset stored")

    def close(self):
        self.closed = True
        if self._fallar_close:
            # close() confirma offsets: con el broker caido lanza KafkaException
            raise KafkaException("Local: Broker transport failure")


class _FakeKafkaMsg:
    def __init__(self, topic):
        self._topic = topic

    def topic(self):
        return self._topic


class _FakeProducer:
    """`entrega`: "ok" (Kafka la confirma en el siguiente poll), "fallo" (informa de
    un error) o "nunca" (el informe no llega)."""

    def __init__(self, buffer_lleno=0, pendientes_al_cerrar=0, entrega="ok"):
        self.produced = []
        self.keys = []
        self.flushes = []
        self._buffer_lleno = buffer_lleno
        self._pendientes = pendientes_al_cerrar
        self._entrega = entrega
        self._informes = []

    def produce(self, topic, value, key=None, on_delivery=None):
        if self._buffer_lleno:
            self._buffer_lleno -= 1
            raise BufferError("Local: Queue full")
        self.produced.append((topic, json.loads(value)))
        self.keys.append(key)
        if on_delivery is not None:
            self._informes.append((topic, on_delivery))

    def poll(self, timeout):
        if self._entrega == "nunca":
            time.sleep(min(timeout, 0.01))
            return 0
        informes, self._informes = self._informes, []
        err = None if self._entrega == "ok" else "KafkaError{code=_MSG_TIMED_OUT}"
        for topic, on_delivery in informes:
            on_delivery(err, _FakeKafkaMsg(topic))
        return len(informes)

    def flush(self, timeout):
        self.flushes.append(timeout)
        return self._pendientes


def _bus_con(consumer, producer=None):
    bus = KafkaBus.__new__(KafkaBus)
    bus._consumer_config = {}
    bus._consumer_cls = lambda config: consumer
    bus._producer = producer or _FakeProducer()
    return bus


def _msg(n):
    return _Msg(json.dumps({"n": n}).encode())


def test_mensajes_envenenados_no_tumban_el_consumidor():
    buenos = [_msg(1), _msg(2)]
    consumer = _FakeConsumer([_Msg(None), buenos[0], _Msg(b"\xff\xfe\x00no-json"), buenos[1]])
    stream = _bus_con(consumer).consume("transactions")
    assert next(stream) == {"n": 1}
    # El offset de un mensaje solo se guarda despues de procesarlo
    assert len(consumer.stored) == 1
    assert next(stream) == {"n": 2}
    assert len(consumer.stored) == 3
    stream.close()
    assert consumer.closed


def test_un_rebalanceo_al_guardar_el_offset_no_tumba_el_consumidor():
    primero, segundo, tercero = _msg(1), _msg(2), _msg(3)
    consumer = _FakeConsumer([primero, segundo, tercero], fallar_store_en=[primero])
    stream = _bus_con(consumer).consume("transactions")
    assert next(stream) == {"n": 1}
    # Al reanudarse, store_offsets() del primero falla porque la particion ya no es
    # nuestra: se registra y el consumidor sigue con el siguiente mensaje
    assert next(stream) == {"n": 2}
    assert next(stream) == {"n": 3}
    assert consumer.stored == [segundo]
    stream.close()
    assert consumer.closed


def test_al_perder_particiones_se_confirman_los_offsets_guardados():
    consumer = _FakeConsumer([_msg(1)])
    stream = _bus_con(consumer).consume("transactions")
    assert next(stream) == {"n": 1}
    assert consumer.on_revoke is not None
    # Sin offsets guardados, commit() falla con _NO_OFFSET y no debe propagarse
    consumer.on_revoke(consumer, [])
    consumer.stored.append(object())
    # Con offsets guardados, se confirman de forma sincrona antes de ceder la particion
    consumer.on_revoke(consumer, [])
    assert consumer.commits == [False, False]
    stream.close()
    assert consumer.closed


def test_al_cerrar_el_consumidor_se_vacia_la_cola_del_productor():
    producer = _FakeProducer()
    bus = _bus_con(_FakeConsumer([_msg(1)]), producer)
    stream = bus.consume("transactions")
    assert next(stream) == {"n": 1}
    bus.publish("fraud-alerts", {"tx_id": "t1"})
    # Un fallo del detector cierra el generador: las alertas encoladas se entregan
    stream.close()
    assert producer.flushes and producer.produced == [("fraud-alerts", {"tx_id": "t1"})]


def test_cola_del_productor_llena_se_reintenta(caplog):
    producer = _FakeProducer(buffer_lleno=1, pendientes_al_cerrar=2)
    bus = _bus_con(_FakeConsumer([]), producer)
    bus.publish("fraud-alerts", {"tx_id": "t1"})
    assert producer.produced == [("fraud-alerts", {"tx_id": "t1"})]
    with caplog.at_level("ERROR"):
        bus.flush(timeout=0.1)
    assert "2 mensajes sin entregar" in caplog.text


def test_si_falla_el_cierre_del_consumidor_se_vacia_igualmente_la_cola_del_productor():
    producer = _FakeProducer()
    consumer = _FakeConsumer([_msg(1)], fallar_close=True)
    bus = _bus_con(consumer, producer)
    stream = bus.consume("transactions")
    assert next(stream) == {"n": 1}
    bus.publish("fraud-alerts", {"tx_id": "t1"})
    with pytest.raises(KafkaException):
        stream.close()
    assert consumer.closed
    assert producer.flushes and producer.produced == [("fraud-alerts", {"tx_id": "t1"})]


def test_un_fallo_permanente_guarda_el_offset_y_sigue_con_el_siguiente(detector):
    det, _ = detector
    primero, segundo = _msg(1), _msg(2)
    consumer = _FakeConsumer([primero, segundo])
    det.bus = bus = _bus_con(consumer)

    def process(payload):
        if payload == {"n": 1}:
            raise KeyError("estado corrupto")  # falla igual en cada intento

    det.process = process
    stream = bus.consume("transactions")
    sleeps = []
    det._handle(next(stream), (1, 2, 4), sleeps.append)  # no relanza ni reintenta
    assert sleeps == []
    assert next(stream) == {"n": 2}
    assert consumer.stored == [primero]
    stream.close()


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionError("redis caido"),
        # Esquema sin migrar: no es transitorio, pero para el detector igual.
        sa_exc.ProgrammingError("INSERT INTO alerts (score) VALUES (%(score)s)", {},
                                Exception('column "score" of relation "alerts" does not exist')),
    ],
    ids=["infraestructura", "esquema-sin-migrar"],
)
def test_un_fallo_transitorio_o_sistemico_persistente_no_guarda_el_offset(detector, exc):
    det, _ = detector
    consumer = _FakeConsumer([_msg(1), _msg(2)])
    det.bus = bus = _bus_con(consumer)

    def process(payload):
        raise exc

    det.process = process
    stream = bus.consume("transactions")
    sleeps = []
    with pytest.raises(type(exc)):
        det._handle(next(stream), (1, 2), sleeps.append)
    stream.close()  # lo que ocurre al terminar el proceso
    assert sleeps == [1, 2]
    assert consumer.stored == [] and consumer.closed


def test_publish_y_publish_and_wait_envian_la_clave():
    producer = _FakeProducer()
    bus = _bus_con(_FakeConsumer([]), producer)
    bus.publish_and_wait("fraud-alerts", {"tx_id": "t1"}, timeout=0.05, key="t1")
    bus.publish("transactions", {"tx_id": "t2"})  # sin clave, como el simulador
    assert producer.keys == ["t1", None]


def test_sin_mensajes_el_consumidor_llama_a_on_idle():
    consumer = _FakeConsumer([None, None, _msg(1)])  # dos poll() vacios
    ociosos = []
    stream = _bus_con(consumer).consume("transactions", on_idle=lambda: ociosos.append(1))
    assert next(stream) == {"n": 1}
    assert ociosos == [1, 1]
    stream.close()


def test_publish_and_wait_vuelve_cuando_kafka_confirma_la_entrega():
    producer = _FakeProducer()
    bus = _bus_con(_FakeConsumer([]), producer)
    bus.publish_and_wait("transactions-dlq", {"tx_id": "t1"}, timeout=0.05)
    assert producer.produced == [("transactions-dlq", {"tx_id": "t1"})]


@pytest.mark.parametrize("entrega", ["fallo", "nunca"])
def test_publish_and_wait_lanza_si_la_entrega_falla_o_no_se_confirma(entrega):
    bus = _bus_con(_FakeConsumer([]), _FakeProducer(entrega=entrega))
    with pytest.raises(DeliveryError):
        bus.publish_and_wait("transactions-dlq", {"tx_id": "t1"}, timeout=0.05)


@pytest.mark.parametrize(
    ("entrega", "guarda_offset"), [("ok", True), ("fallo", False), ("nunca", False)]
)
def test_el_offset_solo_se_guarda_si_kafka_confirma_la_entrega_en_la_dlq(
    detector, monkeypatch, entrega, guarda_offset
):
    monkeypatch.setattr("fraud.detector.DLQ_DELIVERY_TIMEOUT_SECONDS", 0.05)
    det, _ = detector
    det.settings = det.settings.model_copy(update={"dlq_topic": "transactions-dlq"})
    primero = _msg(1)
    consumer = _FakeConsumer([primero, _msg(2)])
    producer = _FakeProducer(entrega=entrega)
    det.bus = bus = _bus_con(consumer, producer)

    def process(payload):
        raise KeyError("estado corrupto")  # fallo permanente: va al dead-letter

    det.process = process
    stream = bus.consume("transactions")
    if guarda_offset:
        det._handle(next(stream), (1, 2), lambda s: None)
        assert next(stream) == {"n": 2}
        assert consumer.stored == [primero]
    else:
        # Entrega fallida o sin confirmar: transitorio, se relanza sin guardar offset.
        with pytest.raises(DeliveryError):
            det._handle(next(stream), (1, 2), lambda s: None)
        assert consumer.stored == []
    assert producer.produced[0][0] == "transactions-dlq"
    stream.close()


_ALERTA = {"tx_id": "44444444-4444-4444-4444-444444444444", "card_id": "card-kafka",
           "amount": 999.0, "country": "NG", "merchant_category": "cripto",
           "timestamp": 1_760_000_000.0}


def _fila_del_outbox(det):
    with det.session_factory() as session:
        return session.scalars(select(AlertOutbox)).one()


@pytest.mark.parametrize(
    ("entrega", "publicada"), [("ok", True), ("fallo", False), ("nunca", False)]
)
def test_el_outbox_solo_marca_la_alerta_publicada_si_kafka_confirma_la_entrega(
    detector, entrega, publicada
):
    det, _ = detector
    det.settings = det.settings.model_copy(
        update={"alert_threshold": 0.0, "outbox_publish_timeout_seconds": 0.05}
    )
    primero = _Msg(json.dumps(_ALERTA).encode())
    consumer = _FakeConsumer([primero, _msg(2)])
    producer = _FakeProducer(entrega=entrega)
    det.bus = bus = _bus_con(consumer, producer)

    stream = bus.consume("transactions")
    det._handle(next(stream), (1, 2), lambda s: None)  # no relanza aunque Kafka no confirme
    assert next(stream) == {"n": 2}
    # Al contrario que con la DLQ, el offset se guarda igual: la alerta esta en el outbox.
    assert consumer.stored == [primero]
    fila = _fila_del_outbox(det)
    assert producer.produced == [("fraud-alerts", fila.payload)]
    assert producer.keys == [_ALERTA["card_id"]]
    assert (fila.published_at is not None) is publicada
    assert fila.attempts == 1
    assert (fila.last_error is None) is publicada
    stream.close()


class _Fin(BaseException):
    """Para el bucle del consumidor, que no termina nunca por si solo."""


class _ConsumidorOcioso(_FakeConsumer):
    """Sin trafico: cada poll() espera su timeout (en el reloj de pruebas) y vuelve vacio."""

    def __init__(self, reloj, polls):
        super().__init__([])
        self.reloj, self.polls = reloj, polls

    def poll(self, timeout):
        if self.polls == 0:
            raise _Fin
        self.polls -= 1
        self.reloj.ahora += timeout
        return None


def test_sin_trafico_el_detector_reintenta_el_outbox_en_los_poll_vacios(detector):
    det, _ = detector
    det.settings = det.settings.model_copy(
        update={"alert_threshold": 0.0, "outbox_publish_timeout_seconds": 0.05}
    )
    reloj = type("Reloj", (), {"ahora": 1000.0, "__call__": lambda self: self.ahora})()
    det.outbox = RelayOutbox(reloj=reloj)
    det.bus = _bus_con(_FakeConsumer([]), _FakeProducer(entrega="fallo"))
    det.process(_ALERTA)  # Kafka no confirma: reintento dentro de 5 s
    assert _fila_del_outbox(det).published_at is None

    producer = _FakeProducer()
    det.bus = _bus_con(_ConsumidorOcioso(reloj, polls=7), producer)
    with pytest.raises(_Fin):
        det.run_forever()
    # El quinto poll() vacio (5 s) toca barrer: Kafka ya confirma y la alerta sale.
    assert _fila_del_outbox(det).published_at is not None
    assert [topic for topic, _ in producer.produced] == ["fraud-alerts"]


@pytest.mark.parametrize(
    "linea", errores_redis.RECHAZAN_ESCRITURAS + errores_redis.ERRORES_DE_DATOS,
    ids=errores_redis.codigo,
)
def test_un_error_de_redis_solo_guarda_el_offset_si_es_de_datos(detector, linea):
    # Como en RedisFeatureStore: la escritura va dentro de MULTI/EXEC.
    exc = errores_redis.error_redis(linea, en_pipeline=True)
    det, _ = detector
    primero = _msg(1)
    consumer = _FakeConsumer([primero, _msg(2)])
    det.bus = bus = _bus_con(consumer)

    def process(payload):
        raise exc

    det.process = process
    stream = bus.consume("transactions")
    sleeps = []
    if linea in errores_redis.RECHAZAN_ESCRITURAS:
        with pytest.raises(type(exc)):
            det._handle(next(stream), (1, 2), sleeps.append)
        assert sleeps == [1, 2] and consumer.stored == []
    else:
        det._handle(next(stream), (1, 2), sleeps.append)
        assert next(stream) == {"n": 2}
        assert sleeps == [] and consumer.stored == [primero]
    stream.close()
