import json

from fraud.bus import KafkaBus


class _Msg:
    def __init__(self, value):
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value


class _FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.stored = []
        self.closed = False

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def store_offsets(self, message):
        self.stored.append(message)

    def close(self):
        self.closed = True


def _bus_con(consumer):
    bus = KafkaBus.__new__(KafkaBus)
    bus._consumer_config = {}
    bus._consumer_cls = lambda config: consumer
    return bus


def test_mensajes_envenenados_no_tumban_el_consumidor():
    buenos = [_Msg(json.dumps({"n": 1}).encode()), _Msg(json.dumps({"n": 2}).encode())]
    consumer = _FakeConsumer([_Msg(None), buenos[0], _Msg(b"\xff\xfe\x00no-json"), buenos[1]])
    stream = _bus_con(consumer).consume("transactions")
    assert next(stream) == {"n": 1}
    # El offset de un mensaje solo se guarda despues de procesarlo
    assert len(consumer.stored) == 1
    assert next(stream) == {"n": 2}
    assert len(consumer.stored) == 3
    stream.close()
    assert consumer.closed
