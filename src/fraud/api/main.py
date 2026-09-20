"""API de consulta de alertas y scoring bajo demanda."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request
from sqlalchemy import func, select

from fraud import __version__
from fraud.bus import InMemoryBus
from fraud.config import Settings, get_settings
from fraud.db import Alert, build_session_factory
from fraud.detector import FraudDetector
from fraud.domain import Transaction
from fraud.features import build_feature_store
from fraud.logging_conf import configure_logging
from fraud.model import ensure_model, load


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings
        app.state.session_factory = build_session_factory(settings.database_url)
        ensure_model(settings.model_dir)
        model, metadata = load(settings.model_dir)
        app.state.model_metadata = metadata
        # Detector embebido para el endpoint /score (bus en memoria: no re-publica)
        app.state.scorer = FraudDetector(
            model=model,
            feature_store=build_feature_store(settings),
            bus=InMemoryBus(),
            session_factory=app.state.session_factory,
            settings=settings,
        )
        yield

    app = FastAPI(
        title="FraudDetect Streaming",
        description="Deteccion de fraude en tiempo real: alertas y scoring bajo demanda.",
        version=__version__,
        lifespan=lifespan,
    )

    @app.get("/health", tags=["sistema"])
    def health(request: Request):
        return {
            "status": "ok",
            "version": __version__,
            "model_version": request.app.state.model_metadata["model_version"],
            "environment": settings.environment,
        }

    @app.get("/model/info", tags=["modelo"])
    def model_info(request: Request):
        return request.app.state.model_metadata

    @app.post("/score", tags=["scoring"])
    def score(request: Request, tx: Transaction):
        outcome = request.app.state.scorer.process(tx.model_dump())
        return {
            "tx_id": outcome.tx_id,
            "score": outcome.score,
            "is_alert": outcome.is_alert,
            "reasons": outcome.reasons,
            "threshold": settings.alert_threshold,
        }

    @app.get("/alerts", tags=["alertas"])
    def list_alerts(
        request: Request,
        card_id: str | None = Query(default=None),
        min_score: float = Query(default=0.0, ge=0, le=1),
        limit: int = Query(default=50, ge=1, le=500),
    ):
        with request.app.state.session_factory() as session:
            query = (
                select(Alert)
                .where(Alert.score >= min_score)
                .order_by(Alert.created_at.desc())
                .limit(limit)
            )
            if card_id:
                query = query.where(Alert.card_id == card_id)
            alerts = session.scalars(query).all()
        return {"alerts": [a.to_dict() for a in alerts]}

    @app.get("/alerts/{alert_id}", tags=["alertas"])
    def get_alert(request: Request, alert_id: str):
        with request.app.state.session_factory() as session:
            alert = session.get(Alert, alert_id)
        if alert is None:
            raise HTTPException(404, "Alerta no encontrada")
        return alert.to_dict()

    @app.get("/stats", tags=["sistema"])
    def stats(request: Request):
        with request.app.state.session_factory() as session:
            total = session.execute(select(func.count(Alert.id))).scalar() or 0
            avg_score = session.execute(select(func.avg(Alert.score))).scalar()
            top_cards = session.execute(
                select(Alert.card_id, func.count(Alert.id).label("n"))
                .group_by(Alert.card_id)
                .order_by(func.count(Alert.id).desc())
                .limit(5)
            ).all()
        return {
            "total_alerts": int(total),
            "avg_score": round(float(avg_score), 4) if avg_score is not None else None,
            "top_cards": [{"card_id": c, "alerts": n} for c, n in top_cards],
        }

    return app


app = create_app()
