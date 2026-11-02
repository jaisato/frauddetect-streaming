import json

import pytest
from sqlalchemy import exc as sa_exc

from fraud.bus import KafkaBus, KafkaException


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


class _FakeProducer:
    def __init__(self, buffer_lleno=0, pendientes_al_cerrar=0):
        self.produced = []
        self.flushes = []
        self._buffer_lleno = buffer_lleno
        self._pendientes = pendientes_al_cerrar

    def produce(self, topic, value, on_delivery=None):
        if self._buffer_lleno:
            self._buffer_lleno -= 1
            raise BufferError("Local: Queue full")
        self.produced.append((topic, json.loads(value)))

    def poll(self, timeout):
        return 0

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
