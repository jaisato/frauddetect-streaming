"""Bus de mensajes intercambiable: Kafka en produccion, memoria en tests."""

from __future__ import annotations

import json
import logging
import math
import time
from collections import defaultdict
from collections.abc import Callable, Iterator
from typing import Any, Protocol

try:
    from confluent_kafka import KafkaException
except ImportError:  # pragma: no cover - entornos sin confluent-kafka (tests, bus en memoria)

    class KafkaException(Exception):  # type: ignore[no-redef]
        """Sustituto del KafkaException real cuando confluent-kafka no esta instalado."""


logger = logging.getLogger(__name__)


class DeliveryError(Exception):
    """Kafka no confirmo la entrega de un mensaje: fallo o vencio el plazo de espera."""


class MessageBus(Protocol):
    def publish(self, topic: str, message: dict[str, Any], *, key: str | None = None) -> None: ...

    def publish_and_wait(
        self, topic: str, message: dict[str, Any], timeout: float = 10.0, *,
        key: str | None = None,
    ) -> None: ...

    def consume(
        self, topic: str, on_idle: Callable[[], None] | None = None
    ) -> Iterator[dict[str, Any]]: ...


class InMemoryBus:
    """Cola en memoria para tests y desarrollo sin infraestructura (sin claves)."""

    def __init__(self) -> None:
        self._topics: dict[str, list[dict[str, Any]]] = defaultdict(list)

    def publish(self, topic: str, message: dict[str, Any], *, key: str | None = None) -> None:
        self._topics[topic].append(message)

    def publish_and_wait(
        self, topic: str, message: dict[str, Any], timeout: float = 10.0, *,
        key: str | None = None,
    ) -> None:
        # En memoria la entrega es inmediata.
        self.publish(topic, message)

    def consume(
        self, topic: str, on_idle: Callable[[], None] | None = None
    ) -> Iterator[dict[str, Any]]:
        while self._topics[topic]:
            yield self._topics[topic].pop(0)
        # Sin mas mensajes, como el poll() vacio de Kafka, antes de terminar.
        if on_idle is not None:
            on_idle()

    def pending(self, topic: str) -> int:
        return len(self._topics[topic])


# Maximo de message.timeout.ms en librdkafka (un int32 de milisegundos).
_MESSAGE_TIMEOUT_MAXIMO_MS = 2_147_483_647
# librdkafka mira cada segundo que mensajes han agotado su message.timeout.ms: quien
# espera ese plazo mas este margen recibe siempre su veredicto (KafkaBus.publish_and_wait).
MARGEN_DEL_VEREDICTO_SEGUNDOS = 1.5


def configuracion_del_productor(
    bootstrap_servers: str, message_timeout_seconds: float | None = None
) -> dict[str, Any]:
    """Configuracion del productor de librdkafka.

    `message_timeout_seconds` fija `message.timeout.ms` (en librdkafka
    `delivery.timeout.ms` es un alias suyo, asi que no se pone): lo que puede esperar
    un mensaje, en la cola local o en una peticion en curso, antes de darse por
    fallido con un informe de entrega de error; despues ya no se reintenta ni se
    entrega. None deja el de librdkafka, 300 s. Se redondea hacia arriba a
    milisegundos para no llegar nunca a 0, que en librdkafka es infinito.

    librdkafka solo exige que `message.timeout.ms` supere a `linger.ms` cuando
    `linger.ms` se configura; aqui no se configura y, si hiciera falta, la propia
    librdkafka lo baja. Con `request.timeout.ms` no hay restriccion: es lo que el
    broker espera las confirmaciones de las replicas, y una peticion en curso vence
    en el cliente con el `message.timeout.ms` de su primer mensaje (o con
    `socket.timeout.ms`, 60 s, si es menor).
    """
    config: dict[str, Any] = {"bootstrap.servers": bootstrap_servers}
    if message_timeout_seconds is not None:
        if not 0 < message_timeout_seconds * 1000 <= _MESSAGE_TIMEOUT_MAXIMO_MS:
            raise ValueError("message_timeout_seconds debe ser positivo (0 es infinito en "
                             "librdkafka) y caber en message.timeout.ms")
        config["message.timeout.ms"] = math.ceil(message_timeout_seconds * 1000)
    return config


class KafkaBus:
    """Adaptador de Kafka con confluent-kafka (import perezoso).

    `message_timeout_seconds`: el `message.timeout.ms` del productor (ver
    configuracion_del_productor). Quien publica con publish_and_wait y reintenta lo
    que no se confirma debe igualarlo a su espera: con el de librdkafka (300 s), una
    copia que vence la espera sigue en la cola y se entrega si Kafka vuelve, ademas
    de la del reintento. El detector lo hace; el simulador, que publica sin esperar,
    deja el de librdkafka.
    """

    message_timeout_seconds: float | None = None

    def __init__(
        self, bootstrap_servers: str, group_id: str, *,
        message_timeout_seconds: float | None = None,
    ) -> None:
        from confluent_kafka import Consumer, Producer  # import perezoso

        self._producer = Producer(
            configuracion_del_productor(bootstrap_servers, message_timeout_seconds)
        )
        self.message_timeout_seconds = message_timeout_seconds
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

    def publish(self, topic: str, message: dict[str, Any], *, key: str | None = None) -> None:
        self._produce(topic, json.dumps(message).encode("utf-8"), _informar_entrega, key)
        self._producer.poll(0)

    def publish_and_wait(
        self, topic: str, message: dict[str, Any], timeout: float = 10.0, *,
        key: str | None = None,
    ) -> None:
        """Publica y espera el informe de entrega de Kafka, como mucho `timeout` s.

        Para lo que no puede perderse una vez guardado el offset del mensaje de
        origen (el dead-letter) o marcado como publicado (el outbox de alertas):
        lanza DeliveryError si la entrega falla o no se confirma a tiempo. Si vence
        el plazo, el mensaje sigue en la cola del productor hasta su
        `message.timeout.ms` y puede entregarse despues: quien reintente lo
        publicara dos veces (al menos una vez). Por eso, si `message.timeout.ms` no
        supera el plazo, se espera hasta el veredicto de librdkafka
        (_espera_del_veredicto): entregado o descartado, no queda nada en la cola.
        Solo un mensaje que ya iba en camino al broker puede haber quedado escrito.
        """
        informes: list[Any] = []

        def al_entregar(err: Any, msg: Any) -> None:
            _informar_entrega(err, msg)
            informes.append(err)

        self._produce(topic, json.dumps(message).encode("utf-8"), al_entregar, key)
        limite = time.monotonic() + self._espera_del_veredicto(timeout)
        while not informes:
            restante = limite - time.monotonic()
            if restante <= 0:
                raise DeliveryError(f"Kafka no confirmo la entrega en {topic} en {timeout:g} s")
            self._producer.poll(min(restante, 0.5))
        if informes[0] is not None:
            raise DeliveryError(f"Kafka no pudo entregar el mensaje en {topic}: {informes[0]}")

    def _espera_del_veredicto(self, timeout: float) -> float:
        """Lo que publish_and_wait espera el informe de entrega.

        `timeout`, salvo que el productor descarte antes lo que no se confirma
        (`message.timeout.ms` no mayor que `timeout`). Entonces se espera hasta el
        veredicto de librdkafka, que lo comprueba cada segundo: como mucho
        MARGEN_DEL_VEREDICTO_SEGUNDOS mas que `message.timeout.ms`. Rendirse antes
        dejaria la copia en la cola, de donde aun podria salir y duplicarse con el
        reintento; y si en ese margen resulta entregada, no hay reintento.
        """
        plazo = self.message_timeout_seconds
        if plazo is None or plazo > timeout:
            return timeout
        return max(timeout, plazo + MARGEN_DEL_VEREDICTO_SEGUNDOS)

    def _produce(self, topic: str, value: bytes, on_delivery: Any, key: str | None) -> None:
        try:
            self._producer.produce(topic, value, key=key, on_delivery=on_delivery)
        except BufferError:
            # Cola local del productor llena: se atienden entregas pendientes y se
            # reintenta una vez en lugar de propagar el error al detector.
            self._producer.poll(1.0)
            self._producer.produce(topic, value, key=key, on_delivery=on_delivery)

    def flush(self, timeout: float = 10.0) -> None:
        """Entrega lo que quede en la cola del productor."""
        pendientes = self._producer.flush(timeout)
        if pendientes:
            logger.error("%d mensajes sin entregar a Kafka al cerrar el productor", pendientes)

    def consume(
        self, topic: str, on_idle: Callable[[], None] | None = None
    ) -> Iterator[dict[str, Any]]:
        """Entrega los mensajes de `topic` y guarda cada offset tras procesarlo.

        `on_idle` se llama cada vez que poll() vuelve sin mensaje (como mucho cada
        segundo sin trafico): el detector barre ahi el outbox de alertas.
        """
        consumer = self._consumer_cls(self._consumer_config)
        consumer.subscribe([topic], on_revoke=_confirmar_offsets_al_perder_particiones)
        logger.info("Consumiendo de %s", topic)
        try:
            while True:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    if on_idle is not None:
                        on_idle()
                    continue
                if msg.error():
                    logger.error("Error de Kafka: %s", msg.error())
                    continue
                try:
                    # Un tombstone (valor None) o bytes no UTF-8 tumbaban el generador y
                    # con el el detector entero (mensaje envenenado). Un JSON anidado a
                    # miles de niveles ("[[[[...") lanza RecursionError, que no es un
                    # ValueError: el detector moria sin guardar el offset, Kafka le
                    # reentregaba el mismo mensaje tras el reinicio y la particion se
                    # quedaba parada en un bucle de reinicios.
                    message = json.loads(msg.value())
                except (TypeError, ValueError, RecursionError):
                    logger.warning("Mensaje no-JSON descartado")
                else:
                    # Al reanudarse el generador, el consumidor ya proceso el mensaje.
                    yield message
                _guardar_offset(consumer, msg)
        finally:
            # Lo que siga en la cola local del productor (lo publicado con publish(),
            # o una entrega cuya espera vencio) se intenta entregar antes de salir.
            # El flush va en su propio finally: si close() lanza (KafkaException al
            # confirmar offsets con el broker caido) se vacia igual.
            try:
                consumer.close()
            finally:
                self.flush()


def _informar_entrega(err: Any, msg: Any) -> None:
    if err is not None:
        logger.error("No se pudo entregar un mensaje a Kafka (%s): %s", msg.topic(), err)


def _guardar_offset(consumer: Any, msg: Any) -> None:
    """Guarda el offset del mensaje ya procesado sin que un rebalanceo tumbe el consumidor.

    Si el grupo se rebalancea mientras se procesaba el mensaje, la particion ya no es
    nuestra y store_offsets() falla con KafkaException (_STATE). No es un error del
    detector: el nuevo dueño de la particion releera el mensaje desde el ultimo offset
    confirmado (at-least-once), asi que basta con registrarlo y seguir con poll().
    """
    try:
        consumer.store_offsets(message=msg)
    except KafkaException as exc:
        logger.warning("No se pudo guardar el offset (¿rebalanceo en curso?): %s", exc)


def _confirmar_offsets_al_perder_particiones(consumer: Any, partitions: Any) -> None:
    """Antes de ceder particiones, confirma de forma sincrona los offsets guardados.

    Asi el nuevo dueño arranca justo detras del ultimo mensaje procesado en vez de
    repetir todo lo consumido desde el ultimo auto-commit. Sin offsets pendientes,
    commit() falla con _NO_OFFSET y no hay nada que confirmar.
    """
    try:
        consumer.commit(asynchronous=False)
    except KafkaException as exc:
        logger.warning("No se pudieron confirmar los offsets al perder particiones: %s", exc)


def build_bus(settings, *, message_timeout_seconds: float | None = None) -> MessageBus:
    """El bus de `settings.bus_backend`; `message_timeout_seconds`, para KafkaBus."""
    if settings.bus_backend == "memory":
        return InMemoryBus()
    if settings.bus_backend == "kafka":
        return KafkaBus(settings.kafka_bootstrap_servers, settings.kafka_group_id,
                        message_timeout_seconds=message_timeout_seconds)
    raise ValueError(f"Backend de bus desconocido: {settings.bus_backend}")
