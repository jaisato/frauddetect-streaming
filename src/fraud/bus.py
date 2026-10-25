"""Bus de mensajes intercambiable: Kafka en produccion, memoria en tests."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from collections.abc import Iterator
from typing import Any, Protocol

logger = logging.getLogger(__name__)


class MessageBus(Protocol):
    def publish(self, topic: str, message: dict[str, Any]) -> None: ...

    def consume(self, topic: str) -> Iterator[dict[str, Any]]: ...


class InMemoryBus:
    """Cola en memoria para tests y desarrollo sin infraestructura."""

    def __init__(self) -> None:
        self._topics: dict[str, list[dict[str, Any]]] = defaultdict(list)

    def publish(self, topic: str, message: dict[str, Any]) -> None:
        self._topics[topic].append(message)

    def consume(self, topic: str) -> Iterator[dict[str, Any]]:
        while self._topics[topic]:
            yield self._topics[topic].pop(0)

    def pending(self, topic: str) -> int:
        return len(self._topics[topic])


class KafkaBus:
    """Adaptador de Kafka con confluent-kafka (import perezoso)."""

    def __init__(self, bootstrap_servers: str, group_id: str) -> None:
        from confluent_kafka import Consumer, Producer  # import perezoso

        self._producer = Producer({"bootstrap.servers": bootstrap_servers})
        self._consumer_config = {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            # El offset solo se guarda (y el auto-commit solo lo confirma) cuando el
            # mensaje ya se proceso: con el guardado automatico, un fallo entre poll()
            # y el procesado perdia el mensaje (at-most-once).
            "enable.auto.offset.store": False,
        }
        self._consumer_cls = Consumer

    def publish(self, topic: str, message: dict[str, Any]) -> None:
        self._producer.produce(topic, json.dumps(message).encode("utf-8"))
        self._producer.poll(0)

    def consume(self, topic: str) -> Iterator[dict[str, Any]]:
        consumer = self._consumer_cls(self._consumer_config)
        consumer.subscribe([topic])
        logger.info("Consumiendo de %s", topic)
        try:
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    logger.error("Error de Kafka: %s", msg.error())
                    continue
                try:
                    # Un tombstone (valor None) o bytes no UTF-8 tumbaban el generador y
                    # con el el detector entero (mensaje envenenado).
                    message = json.loads(msg.value())
                except (TypeError, ValueError):
                    logger.warning("Mensaje no-JSON descartado")
                else:
                    # Al reanudarse el generador, el consumidor ya proceso el mensaje.
                    yield message
                consumer.store_offsets(message=msg)
        finally:
            consumer.close()


def build_bus(settings) -> MessageBus:
    if settings.bus_backend == "memory":
        return InMemoryBus()
    if settings.bus_backend == "kafka":
        return KafkaBus(settings.kafka_bootstrap_servers, settings.kafka_group_id)
    raise ValueError(f"Backend de bus desconocido: {settings.bus_backend}")
