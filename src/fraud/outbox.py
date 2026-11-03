"""Outbox transaccional: ninguna alerta de una transaccion consumida se queda sin publicar.

El detector guarda cada alerta y su mensaje para `fraud-alerts` en la misma
transaccion (tablas `alerts` y `alert_outbox`): quedan las dos filas o ninguna.
Despues, `publicar_pendientes` publica las filas pendientes en orden de creacion y
solo marca `published_at` cuando Kafka confirma la entrega; `RelayOutbox` decide
cuando: justo tras cada alerta si no hay fallos y, ademas, en barridos periodicos
(al arrancar, tras cada mensaje y con el consumidor ocioso) que se espacian con
backoff exponencial mientras Kafka no confirme. POST /score tambien escribe la fila
de sus alertas, en su transaccion, pero no publica: lo hace el relay de un detector.
Si se encuentra ya guardada una alerta sin fila (de antes del outbox o de POST /score
sin publicar), se la crea.

La clave del mensaje es el card_id: las alertas de una tarjeta van a la misma
particion, en el orden en que se publican. La entrega es al menos una vez: si el
proceso muere entre la confirmacion de Kafka y el commit de `published_at`, o si
llega tarde una entrega que se dio por fallida, la alerta se publica otra vez. Los
consumidores deduplican por `event_id` (o `tx_id`, que lo determina).
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable
from typing import Any

from sqlalchemy import Select, select
from sqlalchemy.orm import Session

from fraud.bus import DeliveryError, KafkaException, MessageBus
from fraud.config import Settings
from fraud.db import Alert, AlertOutbox, utcnow
from fraud.logging_conf import origen

logger = logging.getLogger(__name__)

# Los event_id son uuid5 de este espacio de nombres y del tx_id: el mismo tx_id da
# siempre el mismo event_id, en cualquier replica y en cada reintento.
_ESPACIO_EVENT_ID = uuid.UUID("14e420e1-3a48-47fd-8531-d0488ef6e34e")
# Espera maxima entre barridos mientras Kafka no confirma las entregas.
ESPERA_MAXIMA_SEGUNDOS = 60.0
_LONGITUD_ERROR = 500  # la de AlertOutbox.last_error


def event_id_de_alerta(tx_id: str) -> str:
    return str(uuid.uuid5(_ESPACIO_EVENT_ID, tx_id))


def mensaje_de_alerta(alert: Alert) -> dict[str, Any]:
    """Cuerpo del mensaje en fraud-alerts.

    Los campos de siempre (tx_id, card_id, score, reasons) y tres nuevos: event_id
    para deduplicar, alert_id (el de GET /alerts/{id}) y created_at de la alerta.
    """
    return {
        "tx_id": alert.tx_id,
        "card_id": alert.card_id,
        "score": alert.score,
        "reasons": list(alert.reasons or []),
        "event_id": event_id_de_alerta(alert.tx_id),
        "alert_id": alert.id,
        "created_at": alert.created_at.isoformat() if alert.created_at else None,
    }


def fila_de_outbox(alert: Alert, topic: str) -> AlertOutbox:
    """Fila del outbox de una alerta que ya lleva id y created_at.

    Va en la misma sesion (y transaccion) que la alerta. La clave del mensaje en
    Kafka es el card_id, para que las alertas de cada tarjeta lleguen en orden dentro
    de su particion; el event_id, para deduplicar, sigue saliendo del tx_id. El
    created_at de la fila es el de su entrada en el outbox.
    """
    mensaje = mensaje_de_alerta(alert)
    return AlertOutbox(
        event_id=mensaje["event_id"],
        tx_id=alert.tx_id,
        topic=topic,
        message_key=alert.card_id,
        payload=mensaje,
        attempts=0,
    )


def describir_fallo(exc: BaseException) -> str:
    """Tipo de la excepcion y, si es de Kafka o del bus, tambien su texto.

    El texto de esas no lleva datos de la alerta; el de otras (un error de la BD con
    sus parametros SQL, por ejemplo) podria llevarlos y se omite.
    """
    if isinstance(exc, (DeliveryError, KafkaException, BufferError)):
        return f"{type(exc).__name__}: {exc}"[:_LONGITUD_ERROR]
    return type(exc).__name__


class ErrorDePublicacion(Exception):
    """Kafka no confirmo la entrega de una fila del outbox, que sigue pendiente."""

    def __init__(self, fila: AlertOutbox, causa: BaseException) -> None:
        super().__init__(f"{fila.topic} tx_id={fila.tx_id}: {describir_fallo(causa)}")
        self.topic = fila.topic
        self.tx_id = fila.tx_id
        self.causa = causa


def siguiente_pendiente() -> Select:
    """La fila pendiente mas antigua, bloqueada hasta el commit.

    En PostgreSQL, FOR UPDATE SKIP LOCKED: otra replica que barra a la vez se salta
    la fila en lugar de publicarla tambien. SQLite no tiene FOR UPDATE y SQLAlchemy
    lo omite.
    """
    return (
        select(AlertOutbox)
        .where(AlertOutbox.published_at.is_(None))
        .order_by(AlertOutbox.id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )


def publicar_pendientes(
    session_factory: Callable[[], Session],
    bus: MessageBus,
    *,
    limite: int,
    timeout: float,
    plazo: float | None = None,
    reloj: Callable[[], float] = time.monotonic,
) -> int:
    """Publica en orden de creacion hasta `limite` filas pendientes; devuelve cuantas.

    Cada fila va en su propia transaccion: se bloquea, se publica con la clave con la
    que se escribio (el card_id; el tx_id en las de antes) esperando el informe de
    entrega de Kafka (como mucho `timeout` s) y solo entonces se marca
    `published_at`. Si la publicacion falla, se anotan el intento y el error en la
    fila y se lanza ErrorDePublicacion: las siguientes no se intentan, para que
    ninguna adelante a la que fallo. Los errores de la BD se propagan tal cual.
    Pasado `plazo` (un instante de `reloj`) no se empieza otra fila.
    """
    publicadas = 0
    while publicadas < limite and (plazo is None or reloj() < plazo):
        with session_factory() as session:
            fila = session.scalars(siguiente_pendiente()).first()
            if fila is None:
                break
            fila.attempts += 1
            fila.last_attempt_at = utcnow()
            try:
                bus.publish_and_wait(fila.topic, fila.payload, timeout, key=fila.message_key)
            except Exception as exc:  # noqa: BLE001 - cualquier fallo deja la fila pendiente
                fila.last_error = describir_fallo(exc)
                session.commit()
                raise ErrorDePublicacion(fila, exc) from exc
            fila.published_at = utcnow()
            session.commit()
        publicadas += 1
    return publicadas


def espera_tras_fallos(intervalo: float, fallos: int) -> float:
    """Backoff exponencial: el intervalo y el doble con cada fallo seguido, con tope.

    El tope es ESPERA_MAXIMA_SEGUNDOS (o el intervalo, si es mayor). El exponente se
    acota: tras unos mil fallos seguidos (horas de caida) 2**n ya no cabe en un float.
    """
    tope = max(ESPERA_MAXIMA_SEGUNDOS, intervalo)
    return min(intervalo * 2 ** min(fallos - 1, 32), tope)


class RelayOutbox:
    """Cuando se publica el outbox de alertas: tras cada alerta y en barridos periodicos.

    Corre en el hilo del consumidor y nunca relanza. Una alerta pendiente ya esta a
    salvo en la BD, asi que no poder publicarla no es motivo para parar el detector
    (al contrario que en el dead-letter, cuyo mensaje solo existe en Kafka): se sigue
    consumiendo y las alertas se acumulan en el outbox. Tras un fallo ya no se
    publica al momento (cada intento bloquearia el consumo hasta
    `outbox_publish_timeout_seconds`) y los barridos se espacian: el intervalo y el
    doble con cada fallo seguido, hasta ESPERA_MAXIMA_SEGUNDOS. El primer barrido
    sin fallos lo restablece.
    """

    def __init__(self, reloj: Callable[[], float] = time.monotonic) -> None:
        self.reloj = reloj
        self.fallos_seguidos = 0
        # El primer barrido, en cuanto se pueda: publica lo que quedo pendiente antes
        # del arranque (una caida entre el commit y la entrega, por ejemplo).
        self.proximo_barrido = 0.0

    @property
    def sano(self) -> bool:
        return self.fallos_seguidos == 0

    def tras_alerta(
        self, session_factory: Callable[[], Session], bus: MessageBus, settings: Settings
    ) -> None:
        """Publica nada mas confirmarse la transaccion de una alerta, si no hay fallos.

        Empieza por la pendiente mas antigua, que sin cola es la recien creada.
        """
        if self.sano:
            self.barrer(session_factory, bus, settings, tras_alerta=True)

    def barrer_si_toca(
        self, session_factory: Callable[[], Session], bus: MessageBus, settings: Settings
    ) -> None:
        if self.reloj() >= self.proximo_barrido:
            self.barrer(session_factory, bus, settings)

    def barrer(
        self,
        session_factory: Callable[[], Session],
        bus: MessageBus,
        settings: Settings,
        *,
        tras_alerta: bool = False,
    ) -> int:
        """Publica hasta `outbox_batch_size` pendientes y programa el siguiente barrido."""
        intervalo = settings.outbox_sweep_interval_seconds
        # Pasado este plazo no se empieza otra fila: aunque Kafka confirme muy despacio,
        # un barrido no retiene el consumo mas de unas dos veces el timeout.
        plazo = self.reloj() + settings.outbox_publish_timeout_seconds
        try:
            publicadas = publicar_pendientes(
                session_factory,
                bus,
                limite=settings.outbox_batch_size,
                timeout=settings.outbox_publish_timeout_seconds,
                plazo=plazo,
                reloj=self.reloj,
            )
        except Exception as exc:  # noqa: BLE001 - la alerta sigue en el outbox: nada se pierde
            self.fallos_seguidos += 1
            espera = espera_tras_fallos(intervalo, self.fallos_seguidos)
            self.proximo_barrido = self.reloj() + espera
            if isinstance(exc, ErrorDePublicacion):
                logger.error("Outbox: no se pudo publicar en %s la alerta tx_id=%r (%s); sigue "
                             "pendiente, reintento en %g s (fallo %d seguido)", exc.topic,
                             exc.tx_id, describir_fallo(exc.causa), espera, self.fallos_seguidos)
            else:
                logger.error("Outbox: no se pudieron leer o marcar las alertas pendientes (%s "
                             "en %s); reintento en %g s (fallo %d seguido)",
                             type(exc).__name__, origen(exc), espera, self.fallos_seguidos)
            return 0
        if self.fallos_seguidos:
            logger.info("Outbox: publicadas %d alertas pendientes tras %d fallos seguidos",
                        publicadas, self.fallos_seguidos)
        elif publicadas and not tras_alerta:
            logger.info("Outbox: publicadas %d alertas pendientes", publicadas)
        self.fallos_seguidos = 0
        # Lote completo o plazo agotado: puede quedar cola (tras una caida) y el
        # siguiente barrido no espera.
        quiza_quede_cola = publicadas >= settings.outbox_batch_size or self.reloj() >= plazo
        self.proximo_barrido = self.reloj() + (0.0 if quiza_quede_cola else intervalo)
        return publicadas
