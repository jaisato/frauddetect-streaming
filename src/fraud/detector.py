"""Servicio detector: consume transacciones, calcula features online, puntua
con el modelo y persiste/publica alertas (outbox transaccional, `fraud.outbox`).

Es el nucleo del sistema y esta desacoplado de la infraestructura: recibe el
bus, el feature store y la sesion de BD ya construidos (inyeccion de
dependencias), por lo que se testea integro con backends en memoria.
"""

from __future__ import annotations

import errno
import functools
import logging
import socket
import time
import uuid
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta, timezone

from pydantic import ValidationError
from sqlalchemy import exc as sa_exc
from sqlalchemy.exc import IntegrityError

from fraud.bus import DeliveryError, KafkaException, MessageBus
from fraud.config import Settings
from fraud.db import Alert, AlertOutbox, utcnow
from fraud.domain import Transaction
from fraud.features import FeatureStore, build_vector, reasons
from fraud.logging_conf import origen
from fraud.outbox import RelayOutbox, fila_de_outbox

logger = logging.getLogger(__name__)

# Esperas entre reintentos ante un fallo transitorio o sistemico (Redis, BD, bus).
RETRY_DELAYS_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0)
# Espera a que Kafka confirme la entrega en el dead-letter antes de que el bus guarde
# el offset del mensaje original; o mas, si el productor espera mas (espera_del_dlq).
DLQ_DELIVERY_TIMEOUT_SECONDS = 10.0


def plazo_de_entrega(settings: Settings) -> float:
    """El `message.timeout.ms` del productor del detector, en segundos.

    Es lo que el relay espera a que Kafka confirme cada alerta. KafkaBus espera
    ademas hasta el veredicto de librdkafka (como mucho MARGEN_DEL_VEREDICTO_SEGUNDOS
    mas): el relay no se rinde con su copia aun en la cola, que ya no puede llegar
    despues y duplicarse con el reintento (salvo si ya iba en camino al broker). Con
    los 300 s de librdkafka, cada intento fallido de una caida dejaba la suya en la
    cola y se entregaban todas al volver Kafka.
    """
    return settings.outbox_publish_timeout_seconds


def espera_del_dlq(settings: Settings) -> float:
    """Lo que espera el dead-letter la confirmacion: 10 s, o el plazo de entrega si es mayor.

    Comparte productor con el relay. Esperando al menos `plazo_de_entrega`, KafkaBus
    espera tambien el veredicto de librdkafka (entregado o descartado) y no deja una
    copia en la cola que se entregaria despues del reinicio; con un plazo menor que
    10 s, librdkafka da el fallo al cumplirse el plazo.
    """
    return max(DLQ_DELIVERY_TIMEOUT_SECONDS, plazo_de_entrega(settings))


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


# Codigos con los que Redis rechaza todas las escrituras (o todos los comandos) por su
# propio estado y no por el mensaje: memoria llena, replica de solo lectura tras un
# failover, volcado a disco fallido, autenticacion, carga del volcado, script
# bloqueante, cluster caido o rehaciendo slots. redis-py da algunos con subclase
# propia y sin el codigo; el resto, como ResponseError con el mensaje del servidor,
# que empieza por el codigo (tras _MARCA_PIPELINE_REDIS si el comando iba dentro de
# MULTI/EXEC, como la escritura de RedisFeatureStore).
_CODIGOS_REDIS_SISTEMICOS = frozenset(
    {"OOM", "READONLY", "MISCONF", "NOAUTH", "WRONGPASS", "LOADING", "BUSY",
     "CLUSTERDOWN", "TRYAGAIN", "MASTERDOWN"}
)
_MARCA_PIPELINE_REDIS = " of pipeline caused error: "


@functools.cache
def _redis_exc():
    try:
        from redis import exceptions
    except ImportError:  # pragma: no cover - sin redis no hay feature store Redis
        return None
    return exceptions


def _redis_transitorio_o_sistemico(exc: Exception, redis_exc) -> bool:
    # Conexion o timeout: no heredan de los de Python sino de RedisError. Incluyen
    # BusyLoadingError (LOADING) y AuthenticationError (NOAUTH, WRONGPASS).
    if isinstance(exc, (redis_exc.ConnectionError, redis_exc.TimeoutError)):
        return True
    # Rechazos con subclase propia: OOM, READONLY, permisos ACL que faltan (NOPERM),
    # AUTH que el servidor no acepta y, con el cliente de cluster, CLUSTERDOWN,
    # MASTERDOWN (subclase de ClusterDownError) y TRYAGAIN.
    sistemicos = (
        redis_exc.OutOfMemoryError,
        redis_exc.ReadOnlyError,
        redis_exc.NoPermissionError,
        redis_exc.AuthenticationWrongNumberOfArgsError,
        redis_exc.ClusterDownError,
        redis_exc.TryAgainError,
    )
    if isinstance(exc, sistemicos):
        return True
    if isinstance(exc, redis_exc.ResponseError) and exc.args and isinstance(exc.args[0], str):
        mensaje = exc.args[0].partition(_MARCA_PIPELINE_REDIS)[2] or exc.args[0]
        return mensaje.split(" ", 1)[0] in _CODIGOS_REDIS_SISTEMICOS
    # El resto (WRONGTYPE y demas errores ligados a la clave o al comando) es del
    # mensaje: permanente.
    return False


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
      cola local del productor llena, los errores de Kafka que se pueden reintentar
      (o los fatales, que solo arregla el reinicio) y una entrega al dead-letter que
      Kafka no confirma (DeliveryError).
    - Sistemico: afecta a todos los mensajes. El esquema de la BD no corresponde al
      codigo (ProgrammingError, NoSuchTableError, NoSuchColumnError) o Redis rechaza
      todas las escrituras (memoria llena, replica de solo lectura, MISCONF,
      permisos, cluster caido...). Mejor parar el detector y que Kafka reentregue
      los mensajes cuando se arregle.

    Todo lo demas es un fallo permanente del propio mensaje (un bug ante un payload
    no previsto, un DataError, un WRONGTYPE de Redis): se repetiria igual en cada
    reintento y los demas mensajes si se pueden procesar. Un estado de tarjeta
    ilegible no llega aqui: el feature store lo reinicia.
    """
    if isinstance(exc, _TRANSITORIOS_DE_PYTHON):
        return True
    if isinstance(exc, DeliveryError):
        return True
    if isinstance(exc, OSError) and exc.errno in _ERRNOS_DE_RED:
        return True
    if isinstance(exc, _SQLALCHEMY_TRANSITORIOS + _ESQUEMA_DE_BD):
        return True
    redis_exc = _redis_exc()
    if redis_exc is not None and isinstance(exc, redis_exc.RedisError):
        return _redis_transitorio_o_sistemico(exc, redis_exc)
    if isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated:
        # SQLAlchemy detecto una desconexion aunque el driver la diera con otra clase.
        return True
    if isinstance(exc, KafkaException):
        return _kafka_transitorio(exc)
    return False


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
        *,
        encolar_alertas: bool = True,
        publicar_alertas: bool = True,
    ) -> None:
        """`encolar_alertas`: guarda el mensaje de cada alerta en el outbox, en la misma
        transaccion. `publicar_alertas`: ademas corre el relay, que publica en Kafka
        las filas pendientes del outbox (las suyas y las de la API). El detector hace
        las dos cosas; el detector embebido de la API para POST /score solo encola
        (o nada, con FRAUD_SCORE_API_PUBLICA_ALERTAS=false): sin relay, su bus en
        memoria nunca marca una fila como publicada.
        """
        if publicar_alertas and not encolar_alertas:
            raise ValueError("publicar_alertas requiere encolar_alertas: sin fila en el "
                             "outbox, las alertas propias no se publicarian")
        self.model = model
        self.feature_store = feature_store
        self.bus = bus
        self.session_factory = session_factory
        self.settings = settings
        self.encolar_alertas = encolar_alertas
        self.publicar_alertas = publicar_alertas
        self.outbox = RelayOutbox() if publicar_alertas else None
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
            # Kafka entrega al menos una vez: una transaccion repetida no crea otra
            # alerta ni otra fila de outbox (idempotencia por tx_id).
            if self._persist_alert(tx, score, why):
                logger.warning(
                    "ALERTA fraude %.3f tarjeta=%s razones=%s", score, tx.card_id, why
                )
            if self.publicar_alertas:
                # Con la transaccion ya confirmada, se publica al momento; tambien
                # una fila que siguiera pendiente si la transaccion es una reentrega.
                # Nunca relanza: si Kafka no confirma, la alerta sigue en el outbox,
                # el bus guarda el offset y la publica un barrido posterior.
                self.outbox.tras_alerta(self.session_factory, self.bus, self.settings)
            return ScoringOutcome(tx.tx_id, round(score, 4), True, why)
        return ScoringOutcome(tx.tx_id, round(score, 4), False, [])

    def _persist_alert(self, tx: Transaction, score: float, why: list[str]) -> bool:
        """Guarda la alerta y, en la misma transaccion, su mensaje en el outbox.

        False si ya existia una alerta para el mismo ``tx_id``: ni otra alerta ni
        otra fila de outbox. Si falla cualquiera de las dos inserciones no queda
        ninguna, y el fallo se clasifica como cualquier otro del procesado.
        """
        with self.session_factory() as session:
            exists = session.query(Alert).filter_by(tx_id=tx.tx_id).first()
            if exists:
                if self.encolar_alertas:
                    self._encolar_si_falta(session, exists)
                return False
            alert = Alert(
                # Explicitos (no los de la columna) para que el mensaje los lleve.
                id=str(uuid.uuid4()),
                created_at=utcnow(),
                card_id=tx.card_id,
                tx_id=tx.tx_id,
                amount=tx.amount,
                country=tx.country,
                merchant_category=tx.merchant_category,
                score=round(score, 4),
                reasons=why,
            )
            session.add(alert)
            if self.encolar_alertas:
                session.add(fila_de_outbox(alert, self.settings.alerts_topic))
            try:
                session.commit()
            except IntegrityError:
                # Otro proceso (POST /score u otro detector) inserto el mismo tx_id
                # entre la consulta y el commit: la alerta ya existe, no es un error.
                # Si la guardo sin fila, se le da aqui, como a cualquier otra.
                session.rollback()
                if self.encolar_alertas:
                    exists = session.query(Alert).filter_by(tx_id=tx.tx_id).first()
                    if exists:
                        self._encolar_si_falta(session, exists)
                return False
        return True

    def _encolar_si_falta(self, session, alert: Alert) -> None:
        """Da su fila de outbox a una alerta ya guardada que no la tiene.

        Una alerta sin fila es de antes del outbox, de POST /score con
        FRAUD_SCORE_API_PUBLICA_ALERTAS=false o de una API de una version que aun no
        encolaba (durante un despliegue): si su transaccion vuelve a llegar, tambien
        tiene que llegar a fraud-alerts. Salvo que sea mas antigua que la retencion
        del outbox: entonces su fila pudo existir, publicarse y purgarse, y volver a
        encolarla la publicaria otra vez.
        """
        if session.query(AlertOutbox.id).filter_by(tx_id=alert.tx_id).first():
            return
        if self._fila_quiza_purgada(alert):
            logger.info("Alerta ya guardada sin mensaje en el outbox, pero anterior a la "
                        "retencion: su fila pudo publicarse y purgarse; no se encola "
                        "tx_id=%r", alert.tx_id)
            return
        session.add(fila_de_outbox(alert, self.settings.alerts_topic))
        try:
            session.commit()
        except IntegrityError:
            session.rollback()  # otro proceso se la dio a la vez
            return
        logger.info("Alerta ya guardada sin mensaje en el outbox (de antes del outbox o de "
                    "POST /score sin publicar): se encola para publicarla tx_id=%r",
                    alert.tx_id)

    def _fila_quiza_purgada(self, alert: Alert) -> bool:
        """True si la alerta es anterior a FRAUD_OUTBOX_RETENTION_HOURS (0: nunca).

        Una fila se purga cuando su published_at es anterior a la retencion, y
        published_at nunca es anterior a la alerta: si la alerta es mas reciente, su
        fila, de haber existido, sigue ahi. Supone una retencion fija e igual en todos
        los procesos: si se baja y despues se sube, una alerta cuya fila se purgo con
        la corta podria volver a publicarse (los consumidores deduplican por event_id).
        """
        horas = self.settings.outbox_retention_hours
        if horas <= 0 or alert.created_at is None:
            return False
        creada = alert.created_at
        if creada.tzinfo is None:  # SQLite no guarda la zona: es UTC (utcnow)
            creada = creada.replace(tzinfo=timezone.utc)
        return creada < utcnow() - timedelta(hours=horas)

    def run_forever(
        self,
        retry_delays: Sequence[float] = RETRY_DELAYS_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        logger.info("Detector arrancado (umbral=%.2f)", self.settings.alert_threshold)
        # El primer barrido del outbox, antes de consumir: alertas que quedaron sin
        # publicar antes del arranque.
        self._barrer_outbox()
        for payload in self.bus.consume(
            self.settings.transactions_topic, on_idle=self._barrer_outbox
        ):
            self._handle(payload, retry_delays, sleep)
            self._barrer_outbox()

    def _barrer_outbox(self) -> None:
        """Barre las alertas pendientes del outbox si toca (intervalo o backoff) y, si
        toca (cada hora), purga las publicadas mas antiguas que la retencion."""
        if self.publicar_alertas:
            self.outbox.barrer_si_toca(self.session_factory, self.bus, self.settings)
            self.outbox.purgar_si_toca(self.session_factory, self.settings)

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
          payload no previsto, un WRONGTYPE de Redis, un DataError de la BD): ni
          reintentar ni reiniciar lo arregla, y relanzarlo
          dejaba el detector en un bucle de reinicios con la particion parada. Se
          registra (tipo, tx_id y punto del codigo, sin valores), se cuenta y se
          sigue con el siguiente mensaje: el bus guarda su offset.

        Los mensajes descartados (invalidos o permanentes) se publican en el
        topico dead-letter si FRAUD_DLQ_TOPIC esta definido, y su offset solo se
        guarda cuando Kafka confirma esa entrega. En cambio, que Kafka no confirme
        una alerta no hace fallar el procesado: ya esta en el outbox (fraud.outbox).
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
                                 type(exc).__name__, origen(exc),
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
        """Publica el mensaje descartado en el topico dead-letter, si hay uno.

        Espera a que Kafka confirme la entrega: al volver, el bus guarda el offset del
        mensaje original, y si la entrega fallara despues el mensaje se perderia.
        """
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
            self.bus.publish_and_wait(topic, envelope, espera_del_dlq(self.settings))
        except Exception as pub_exc:  # noqa: BLE001 - se clasifica igual que el procesado
            if es_fallo_transitorio_o_sistemico(pub_exc):
                # Dead-letter no disponible o entrega fallida o sin confirmar: no se
                # pierde el mensaje, se relanza sin guardar su offset y Kafka lo
                # vuelve a entregar tras el reinicio.
                logger.error("No se pudo publicar en %s el mensaje descartado tx_id=%r (%s): "
                             "se reinicia el detector sin confirmarlo",
                             topic, tx_id, type(pub_exc).__name__)
                raise
            logger.error("No se pudo publicar en %s el mensaje descartado tx_id=%r (%s)",
                         topic, tx_id, type(pub_exc).__name__)


def bus_del_detector(settings: Settings) -> MessageBus:
    """El bus del detector, con el `message.timeout.ms` de su productor en plazo_de_entrega."""
    from fraud.bus import build_bus

    return build_bus(settings, message_timeout_seconds=plazo_de_entrega(settings))


def main() -> None:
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
        bus=bus_del_detector(settings),
        session_factory=build_session_factory(
            settings.database_url,
            schema_turn_timeout_seconds=settings.schema_turn_timeout_seconds),
        settings=settings,
    )
    detector.run_forever()


if __name__ == "__main__":
    main()
