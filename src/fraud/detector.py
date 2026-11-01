"""Servicio detector: consume transacciones, calcula features online, puntua
con el modelo y persiste/publica alertas.

Es el nucleo del sistema y esta desacoplado de la infraestructura: recibe el
bus, el feature store y la sesion de BD ya construidos (inyeccion de
dependencias), por lo que se testea integro con backends en memoria.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from fraud.bus import MessageBus
from fraud.config import Settings
from fraud.db import Alert
from fraud.domain import Transaction
from fraud.features import FeatureStore, build_vector, reasons

logger = logging.getLogger(__name__)

# Esperas entre reintentos ante un fallo de infraestructura (Redis, BD, bus).
RETRY_DELAYS_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0)


class InvalidMessage(ValueError):
    """El mensaje no es una transaccion valida: reintentarlo no sirve de nada."""


def _describe_invalid(exc: ValidationError) -> list[str]:
    # Solo campo y tipo de error: str(exc) incluye los valores recibidos
    # (tarjeta, importe...), que no deben acabar en los logs.
    return [".".join(str(p) for p in err["loc"]) + ":" + err["type"] for err in exc.errors()]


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
        """Procesa un mensaje distinguiendo mensaje invalido de fallo de infraestructura.

        Antes cualquier excepcion se registraba como "mensaje invalido" y se
        descartaba, y el bus guardaba igualmente su offset: una caida breve de
        Redis o de PostgreSQL perdia todas las transacciones consumidas mientras
        duraba (y el log volcaba el payload entero, con tarjeta e importe).

        - Mensaje invalido: se descarta y se registra sin sus valores.
        - Fallo de infraestructura: se reintenta con espera creciente; si persiste
          se relanza, el consumidor se cierra SIN guardar el offset de este
          mensaje y el proceso termina (Compose lo reinicia: restart
          unless-stopped). Kafka lo vuelve a entregar y el procesado es
          idempotente (features por tx_id y alerta unica por tx_id).

        Decision pendiente (no implementada): hoy cualquier excepcion que no sea
        de validacion se considera de infraestructura. Un fallo determinista para
        un mensaje concreto (un bug ante un payload no previsto, un estado de
        tarjeta corrupto en Redis) reiniciaria el detector en bucle sobre ese
        mensaje y detendria la particion entera. La alternativa es reintentar y
        relanzar solo una lista blanca (redis.exceptions.RedisError,
        sqlalchemy.exc.OperationalError/InterfaceError, KafkaException,
        BufferError, OSError) y descartar, o enviar a un topico dead-letter, el
        resto.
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
                logger.warning("Mensaje invalido descartado tx_id=%r errores=%s",
                               tx_id, _describe_invalid(exc))
                return
            except InvalidMessage as exc:
                logger.warning("Mensaje invalido descartado: %s", exc)
                return
            except Exception as exc:  # noqa: BLE001 - se reintenta y, si persiste, se relanza
                if attempt >= len(retry_delays):
                    logger.error("Fallo persistente procesando tx_id=%r (%s): se reinicia "
                                 "el detector sin confirmar el mensaje",
                                 tx_id, type(exc).__name__)
                    raise
                delay = retry_delays[attempt]
                logger.warning("Fallo procesando tx_id=%r (%s); reintento en %.1fs",
                               tx_id, type(exc).__name__, delay)
                sleep(delay)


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
