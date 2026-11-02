"""Servicio detector: consume transacciones, calcula features online, puntua
con el modelo y persiste/publica alertas.

Es el nucleo del sistema y esta desacoplado de la infraestructura: recibe el
bus, el feature store y la sesion de BD ya construidos (inyeccion de
dependencias), por lo que se testea integro con backends en memoria.
"""

from __future__ import annotations

import errno
import functools
import logging
import os
import socket
import time
import traceback
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from pydantic import ValidationError
from sqlalchemy import exc as sa_exc
from sqlalchemy.exc import IntegrityError

from fraud.bus import KafkaException, MessageBus
from fraud.config import Settings
from fraud.db import Alert
from fraud.domain import Transaction
from fraud.features import FeatureStore, build_vector, reasons

logger = logging.getLogger(__name__)

# Esperas entre reintentos ante un fallo transitorio o sistemico (Redis, BD, bus).
RETRY_DELAYS_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0)


class InvalidMessage(ValueError):
    """El mensaje no es una transaccion valida: reintentarlo no sirve de nada."""


def _describe_invalid(exc: ValidationError) -> list[str]:
    # Solo campo y tipo de error: str(exc) incluye los valores recibidos
    # (tarjeta, importe...), que no deben acabar en los logs.
    return [".".join(str(p) for p in err["loc"]) + ":" + err["type"] for err in exc.errors()]


# Cola local del productor llena, conexion rechazada/reseteada/abortada, tuberia
# rota, timeout y fallos de resolucion DNS.
_TRANSITORIOS_DE_PYTHON = (
    BufferError,
    ConnectionError,
    TimeoutError,
    socket.gaierror,
    socket.herror,
)
# Errores de red del sistema sin subclase propia (los anteriores ya la tienen).
_ERRNOS_DE_RED = frozenset(
    {errno.ENETDOWN, errno.ENETUNREACH, errno.ENETRESET, errno.EHOSTDOWN, errno.EHOSTUNREACH}
)
# Conexion perdida o rechazada, servidor caido o reiniciandose, interbloqueo y pool
# de conexiones agotado (TimeoutError de SQLAlchemy, no el de Python).
_SQLALCHEMY_TRANSITORIOS = (
    sa_exc.OperationalError,
    sa_exc.InterfaceError,
    sa_exc.DisconnectionError,
    sa_exc.TimeoutError,
)
# Esquema de la BD que no corresponde al codigo (tabla o columna inexistente,
# permisos): no es transitorio, pero falla igual para todos los mensajes que generan
# alerta. Descartarlos perderia en silencio todas las alertas; es un fallo sistemico.
_ESQUEMA_DE_BD = (sa_exc.ProgrammingError, sa_exc.NoSuchTableError, sa_exc.NoSuchColumnError)


@functools.cache
def _redis_transitorios() -> tuple[type[Exception], ...]:
    try:
        from redis import exceptions as redis_exc
    except ImportError:  # pragma: no cover - sin redis no hay feature store Redis
        return ()
    # No heredan del ConnectionError/TimeoutError de Python sino de RedisError.
    # BusyLoadingError (Redis cargando el volcado) es una subclase de ConnectionError.
    return (redis_exc.ConnectionError, redis_exc.TimeoutError)


def _kafka_transitorio(exc: KafkaException) -> bool:
    err = exc.args[0] if exc.args else None
    if not hasattr(err, "retriable"):
        return False
    from confluent_kafka import KafkaError

    # Un error fatal deja inservible el productor y solo lo arregla el reinicio que
    # provoca relanzar; produce() lo da con el codigo _FATAL sin la marca fatal().
    return bool(err.retriable() or err.fatal() or err.code() == KafkaError._FATAL)


def es_fallo_transitorio_o_sistemico(exc: BaseException) -> bool:
    """True si el fallo es del entorno y no del mensaje: se reintenta y, si persiste, para.

    - Transitorio: errores de conexion o timeout de Redis, de la BD o de red, la
      cola local del productor llena y los errores de Kafka que se pueden reintentar
      (o los fatales, que solo arregla el reinicio).
    - Sistemico: el esquema de la BD no corresponde al codigo (ProgrammingError,
      NoSuchTableError, NoSuchColumnError). Afecta a todos los mensajes que generan
      alerta: mejor parar el detector y que Kafka los reentregue cuando se arregle.

    Todo lo demas es un fallo permanente del propio mensaje (un bug ante un payload
    no previsto, el estado corrupto de una tarjeta, un DataError): se repetiria
    igual en cada reintento y los demas mensajes si se pueden procesar.
    """
    if isinstance(exc, _TRANSITORIOS_DE_PYTHON):
        return True
    if isinstance(exc, OSError) and exc.errno in _ERRNOS_DE_RED:
        return True
    if isinstance(exc, _SQLALCHEMY_TRANSITORIOS + _ESQUEMA_DE_BD + _redis_transitorios()):
        return True
    if isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated:
        # SQLAlchemy detecto una desconexion aunque el driver la diera con otra clase.
        return True
    if isinstance(exc, KafkaException):
        return _kafka_transitorio(exc)
    return False


def _origen(exc: BaseException) -> str:
    """Fichero:linea del codigo propio mas interno por el que paso la excepcion.

    Senala donde fallo sin registrar el mensaje de la excepcion, que puede llevar
    valores de la transaccion (los parametros SQL de un DataError, por ejemplo).
    """
    frames = traceback.extract_tb(exc.__traceback__)
    propios = [f for f in frames if f"{os.sep}fraud{os.sep}" in f.filename]
    if not frames:
        return "?"
    frame = (propios or frames)[-1]
    return f"{os.path.basename(frame.filename)}:{frame.lineno}"


@dataclass(frozen=True)
class ScoringOutcome:
    tx_id: str
    score: float
    is_alert: bool
    reasons: list[str]


class FraudDetector:
    def __init__(
        self,
        model,
        feature_store: FeatureStore,
        bus: MessageBus,
        session_factory,
        settings: Settings,
    ) -> None:
        self.model = model
        self.feature_store = feature_store
        self.bus = bus
        self.session_factory = session_factory
        self.settings = settings
        # Mensajes descartados desde el arranque, por motivo ("invalid", "permanent").
        # El detector no expone metricas: el total sale en el log de cada descarte.
        self.descartados: Counter[str] = Counter()

    def process(self, payload: dict) -> ScoringOutcome:
        if not isinstance(payload, dict):
            raise InvalidMessage(f"se esperaba un objeto JSON, llego {type(payload).__name__}")
        payload = {k: v for k, v in payload.items() if not k.startswith("_")}
        tx = Transaction(**payload)
        online = self.feature_store.update_and_get(tx)
        vector = build_vector(tx, online)
        score = float(self.model.predict_proba([vector])[0, 1])
        is_alert = score >= self.settings.alert_threshold

        if is_alert:
            why = reasons(tx, online)
            # Kafka entrega al menos una vez: una transaccion repetida no vuelve a
            # publicar en fraud-alerts una alerta que ya se persistio y publico.
            if self._persist_alert(tx, score, why):
                self.bus.publish(
                    self.settings.alerts_topic,
                    {"tx_id": tx.tx_id, "card_id": tx.card_id, "score": round(score, 4),
                     "reasons": why},
                )
                logger.warning(
                    "ALERTA fraude %.3f tarjeta=%s razones=%s", score, tx.card_id, why
                )
            return ScoringOutcome(tx.tx_id, round(score, 4), True, why)
        return ScoringOutcome(tx.tx_id, round(score, 4), False, [])

    def _persist_alert(self, tx: Transaction, score: float, why: list[str]) -> bool:
        """Guarda la alerta; False si ya existia una para el mismo ``tx_id``."""
        with self.session_factory() as session:
            exists = session.query(Alert).filter_by(tx_id=tx.tx_id).first()
            if exists:
                return False
            session.add(
                Alert(
                    card_id=tx.card_id,
                    tx_id=tx.tx_id,
                    amount=tx.amount,
                    country=tx.country,
                    merchant_category=tx.merchant_category,
                    score=round(score, 4),
                    reasons=why,
                )
            )
            try:
                session.commit()
            except IntegrityError:
                # Otro proceso (API /score o detector) inserto el mismo tx_id entre la
                # consulta y el commit: la alerta ya existe, no es un error.
                session.rollback()
                return False
        return True

    def run_forever(
        self,
        retry_delays: Sequence[float] = RETRY_DELAYS_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        logger.info("Detector arrancado (umbral=%.2f)", self.settings.alert_threshold)
        for payload in self.bus.consume(self.settings.transactions_topic):
            self._handle(payload, retry_delays, sleep)

    def _handle(
        self,
        payload,
        retry_delays: Sequence[float],
        sleep: Callable[[float], None],
    ) -> None:
        """Procesa un mensaje distinguiendo tres casos.

        - Mensaje invalido (ValidationError o un JSON que no es objeto): se
          descarta y se registra sin sus valores.
        - Fallo transitorio o sistemico (es_fallo_transitorio_o_sistemico): Redis,
          la BD o Kafka no responden, o el esquema de la BD no corresponde al
          codigo. Se reintenta con espera creciente; si persiste se relanza, el
          consumidor se cierra SIN guardar el offset de este mensaje y el proceso
          termina (Compose lo reinicia: restart unless-stopped). Kafka lo vuelve a
          entregar y el procesado es idempotente (features por tx_id y alerta
          unica por tx_id).
        - Cualquier otro fallo es permanente para ESE mensaje (un bug ante un
          payload no previsto, el estado corrupto de una tarjeta en Redis, un
          DataError de la BD): ni reintentar ni reiniciar lo arregla, y relanzarlo
          dejaba el detector en un bucle de reinicios con la particion parada. Se
          registra (tipo, tx_id y punto del codigo, sin valores), se cuenta y se
          sigue con el siguiente mensaje: el bus guarda su offset.

        Los mensajes descartados (invalidos o permanentes) se publican en el
        topico dead-letter si FRAUD_DLQ_TOPIC esta definido.
        """
        raw_id = payload.get("tx_id") if isinstance(payload, dict) else None
        # Viene del payload sin validar: se acota a la longitud de un tx_id valido y
        # se registra con %r para que un salto de linea no fabrique entradas de log.
        tx_id = None if raw_id is None else str(raw_id)[:36]
        for attempt in range(len(retry_delays) + 1):
            try:
                self.process(payload)
                return
            except ValidationError as exc:
                self.descartados["invalid"] += 1
                logger.warning("Mensaje invalido descartado tx_id=%r errores=%s",
                               tx_id, _describe_invalid(exc))
                self._enviar_a_dlq(payload, tx_id, "invalid", exc)
                return
            except InvalidMessage as exc:
                self.descartados["invalid"] += 1
                logger.warning("Mensaje invalido descartado: %s", exc)
                self._enviar_a_dlq(payload, tx_id, "invalid", exc)
                return
            except Exception as exc:  # noqa: BLE001 - transitorio/sistemico o permanente
                if not es_fallo_transitorio_o_sistemico(exc):
                    self.descartados["permanent"] += 1
                    logger.error("Fallo permanente procesando tx_id=%r (%s en %s): mensaje "
                                 "descartado (%d desde el arranque)", tx_id,
                                 type(exc).__name__, _origen(exc),
                                 self.descartados["permanent"])
                    self._enviar_a_dlq(payload, tx_id, "permanent", exc)
                    return
                if attempt >= len(retry_delays):
                    logger.error("Fallo persistente procesando tx_id=%r (%s): se reinicia "
                                 "el detector sin confirmar el mensaje",
                                 tx_id, type(exc).__name__)
                    raise
                delay = retry_delays[attempt]
                logger.warning("Fallo procesando tx_id=%r (%s); reintento en %.1fs",
                               tx_id, type(exc).__name__, delay)
                sleep(delay)

    def _enviar_a_dlq(self, payload, tx_id, motivo: str, exc: Exception) -> None:
        """Publica el mensaje descartado en el topico dead-letter, si hay uno."""
        topic = self.settings.dlq_topic
        if not topic:
            return
        envelope = {
            "source_topic": self.settings.transactions_topic,
            "reason": motivo,
            "error_type": type(exc).__name__,
            "payload": payload,
        }
        if isinstance(exc, ValidationError):
            envelope["errors"] = _describe_invalid(exc)
        try:
            self.bus.publish(topic, envelope)
        except Exception as pub_exc:  # noqa: BLE001 - se clasifica igual que el procesado
            if es_fallo_transitorio_o_sistemico(pub_exc):
                # Sin el dead-letter disponible no se pierde el mensaje: se relanza
                # sin guardar su offset y Kafka lo vuelve a entregar tras el reinicio.
                logger.error("No se pudo publicar en %s el mensaje descartado tx_id=%r (%s): "
                             "se reinicia el detector sin confirmarlo",
                             topic, tx_id, type(pub_exc).__name__)
                raise
            logger.error("No se pudo publicar en %s el mensaje descartado tx_id=%r (%s)",
                         topic, tx_id, type(pub_exc).__name__)


def main() -> None:
    from fraud.bus import build_bus
    from fraud.config import get_settings
    from fraud.db import build_session_factory
    from fraud.features import build_feature_store
    from fraud.logging_conf import configure_logging
    from fraud.model import ensure_model, load

    settings = get_settings()
    configure_logging(settings.log_level)
    ensure_model(settings.model_dir)
    model, metadata = load(settings.model_dir)
    logger.info("Modelo %s (AUC=%s)", metadata["model_version"], metadata["metrics"]["roc_auc"])
    detector = FraudDetector(
        model=model,
        feature_store=build_feature_store(settings),
        bus=build_bus(settings),
        session_factory=build_session_factory(settings.database_url),
        settings=settings,
    )
    detector.run_forever()


if __name__ == "__main__":
    main()
