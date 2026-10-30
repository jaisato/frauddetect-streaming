import json

from fraud.bus import KafkaBus, KafkaException


class _Msg:
    def __init__(self, value):
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value


class _FakeConsumer:
    def __init__(self, messages, fallar_store_en=()):
        self.messages = list(messages)
        self.stored = []
        self.commits = []
        self.on_revoke = None
        self.closed = False
        self._fallar_store_en = set(fallar_store_en)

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


def _bus_con(consumer):
    bus = KafkaBus.__new__(KafkaBus)
    bus._consumer_config = {}
    bus._consumer_cls = lambda config: consumer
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
