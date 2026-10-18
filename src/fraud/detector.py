"""Servicio detector: consume transacciones, calcula features online, puntua
con el modelo y persiste/publica alertas.

Es el nucleo del sistema y esta desacoplado de la infraestructura: recibe el
bus, el feature store y la sesion de BD ya construidos (inyeccion de
dependencias), por lo que se testea integro con backends en memoria.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from sqlalchemy.exc import IntegrityError

from fraud.bus import MessageBus
from fraud.config import Settings
from fraud.db import Alert
from fraud.domain import Transaction
from fraud.features import FeatureStore, build_vector, reasons

logger = logging.getLogger(__name__)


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

    def run_forever(self) -> None:
        logger.info("Detector arrancado (umbral=%.2f)", self.settings.alert_threshold)
        for payload in self.bus.consume(self.settings.transactions_topic):
            try:
                self.process(payload)
            except Exception:  # noqa: BLE001 - el consumidor no debe morir
                logger.exception("Mensaje invalido descartado: %s", payload)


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
