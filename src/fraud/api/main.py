"""API de consulta de alertas y scoring bajo demanda."""

from __future__ import annotations

import hmac
import math
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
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


def _finite(value):
    """Sustituye inf/-inf/NaN por texto, recursivamente, para poder codificar."""
    if isinstance(value, float) and not math.isfinite(value):
        return repr(value)
    if isinstance(value, dict):
        return {k: _finite(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_finite(v) for v in value]
    return value


def _key_matches(received: str, expected: str) -> bool:
    """La API key recibida es la esperada, en bytes y en tiempo constante.

    Starlette decodifica las cabeceras como latin-1: una clave con caracteres no
    ASCII que el cliente envia en UTF-8 (curl, httpx, navegadores) llega como
    mojibake y solo recupera sus bytes originales al codificarla otra vez en
    latin-1. Se compara con la esperada en UTF-8 y, si cabe en latin-1, tambien en
    latin-1 (clientes que la envien asi), sin cortocircuito entre las dos.
    """
    raw = received.encode("latin-1", errors="replace")
    candidates = [expected.encode("utf-8")]
    try:
        candidates.append(expected.encode("latin-1"))
    except UnicodeEncodeError:
        pass
    matches = [hmac.compare_digest(raw, candidate) for candidate in candidates]
    return any(matches)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings
        app.state.session_factory = build_session_factory(
            settings.database_url,
            schema_turn_timeout_seconds=settings.schema_turn_timeout_seconds)
        ensure_model(settings.model_dir)
        model, metadata = load(settings.model_dir)
        app.state.model_metadata = metadata
        # Detector embebido para el endpoint /score. Guarda la alerta y, en la misma
        # transaccion, su fila en el outbox (salvo con FRAUD_SCORE_API_PUBLICA_ALERTAS
        # =false), pero no la publica: la API no conecta con Kafka y la publica el
        # relay del detector, que barre todas las pendientes. Sin relay, el bus en
        # memoria nunca se usa para publicar ni marca filas como publicadas.
        app.state.scorer = FraudDetector(
            model=model,
            feature_store=build_feature_store(settings),
            bus=InMemoryBus(),
            session_factory=app.state.session_factory,
            settings=settings,
            encolar_alertas=settings.score_api_publica_alertas,
            publicar_alertas=False,
        )
        yield

    def require_api_key(
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> None:
        # /score escribe en el estado de las tarjetas (Redis) y persiste alertas, y
        # /alerts expone datos de tarjetas: no basta con estar dentro de la VPN.
        expected = settings.api_key
        if not expected:
            if settings.environment.lower() in {"prod", "production"}:
                raise HTTPException(503, "FRAUD_API_KEY no configurada en produccion")
            return
        # En bytes: compare_digest rechaza (TypeError -> 500) str con caracteres no
        # ASCII. Y en los bytes que envio el cliente: ver _key_matches.
        if not x_api_key or not _key_matches(x_api_key, expected):
            raise HTTPException(401, "API key invalida o ausente")

    protected = [Depends(require_api_key)]

    app = FastAPI(
        title="FraudDetect Streaming",
        description="Deteccion de fraude en tiempo real: alertas y scoring bajo demanda.",
        version=__version__,
        lifespan=lifespan,
    )

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(request: Request, exc: RequestValidationError):
        """422 que se puede serializar aunque la entrada rechazada no lo sea.

        El manejador por defecto devuelve el valor ofensivo dentro de `input`.
        Cuando lo que se rechaza es precisamente un float no finito (`1e400` se
        descodifica como inf), json.dumps aborta con "Out of range float values
        are not JSON compliant" y el cliente recibe un error del servidor en vez
        del 422 que le corresponde. Aqui esos valores se sustituyen por su
        representacion textual antes de codificar.
        """
        detail = _finite(jsonable_encoder(exc.errors()))
        return JSONResponse(status_code=422, content={"detail": detail})

    @app.get("/health", tags=["sistema"])
    def health(request: Request):
        return {
            "status": "ok",
            "version": __version__,
            "model_version": request.app.state.model_metadata["model_version"],
            "environment": settings.environment,
        }

    @app.get("/model/info", tags=["modelo"], dependencies=protected)
    def model_info(request: Request):
        return request.app.state.model_metadata

    @app.post("/score", tags=["scoring"], dependencies=protected)
    def score(request: Request, tx: Transaction):
        outcome = request.app.state.scorer.process(tx.model_dump())
        return {
            "tx_id": outcome.tx_id,
            "score": outcome.score,
            "is_alert": outcome.is_alert,
            "reasons": outcome.reasons,
            "threshold": settings.alert_threshold,
        }

    @app.get("/alerts", tags=["alertas"], dependencies=protected)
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

    @app.get("/alerts/{alert_id}", tags=["alertas"], dependencies=protected)
    def get_alert(request: Request, alert_id: str):
        with request.app.state.session_factory() as session:
            alert = session.get(Alert, alert_id)
        if alert is None:
            raise HTTPException(404, "Alerta no encontrada")
        return alert.to_dict()

    @app.get("/stats", tags=["sistema"], dependencies=protected)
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
