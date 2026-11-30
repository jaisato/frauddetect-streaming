"""Feature store online: agregados por tarjeta calculados al vuelo.

El detector necesita, por cada transaccion, contexto historico de la tarjeta
(velocidad de gasto, desviacion sobre su media, pais habitual...). Backends:
  - InMemoryFeatureStore: dict en proceso (tests y desarrollo).
  - RedisFeatureStore: estado compartido entre replicas del detector (produccion).
"""

from __future__ import annotations

import json
import logging
import math
import threading
from dataclasses import asdict, dataclass
from typing import Protocol

from fraud.domain import Transaction

logger = logging.getLogger(__name__)

WINDOW_SECONDS = 3600
MAX_RECENT = 100
NEW_CARD_GAP = 86_400.0
# Transacciones ya vistas por tarjeta (tx_id -> features calculadas). Kafka entrega al
# menos una vez: una transaccion reentregada no debe volver a contar en el estado.
MAX_SEEN = 50

FEATURE_NAMES = [
    "amount",
    "hour",
    "is_foreign",
    "merchant_risk",
    "n_tx_1h",
    "sum_amount_1h",
    "seconds_since_last",
    "amount_ratio",
]


@dataclass(frozen=True)
class OnlineFeatures:
    n_tx_1h: int
    sum_amount_1h: float
    seconds_since_last: float
    avg_amount_hist: float
    is_foreign: bool


class FeatureStore(Protocol):
    def update_and_get(self, tx: Transaction) -> OnlineFeatures: ...


class _CardState:
    __slots__ = ("recent", "hist_count", "hist_sum", "home_country", "seen")

    def __init__(self) -> None:
        self.recent: list[tuple[float, float]] = []  # (ts, amount)
        self.hist_count = 0
        self.hist_sum = 0.0
        self.home_country: str | None = None
        self.seen: dict[str, dict] = {}  # tx_id -> OnlineFeatures (orden de insercion)

    def to_json(self) -> str:
        return json.dumps(
            {
                "recent": self.recent,
                "hist_count": self.hist_count,
                "hist_sum": self.hist_sum,
                "home_country": self.home_country,
                "seen": self.seen,
            }
        )

    @classmethod
    def from_json(cls, raw: str) -> _CardState:
        """Estado guardado en Redis; EstadoIlegible si no tiene la forma esperada.

        Se comprueban los tipos que usa ``_compute`` (pares numéricos finitos en
        ``recent``, features completas en ``seen``...): un estado que solo fallara
        más adelante, al calcular, también es ilegible.
        """
        try:
            data = json.loads(raw)
            state = cls()
            state.recent = [(_finito(ts), _finito(amount)) for ts, amount in data["recent"]]
            state.hist_count = int(data["hist_count"])
            _finito(state.hist_count)  # _compute divide entre él: tiene que caber en un float
            state.hist_sum = _finito(data["hist_sum"])
            home = data["home_country"]
            if home is not None and not isinstance(home, str):
                raise TypeError("home_country no es texto")
            state.home_country = home
            seen = data.get("seen", {})  # estados guardados antes de existir el campo
            if not isinstance(seen, dict):
                raise TypeError("seen no es un objeto")
            state.seen = {str(tx_id): _features(f) for tx_id, f in seen.items()}
            if state.hist_count < 0:
                raise ValueError("hist_count negativo")
            return state
        except (
            ValueError, TypeError, KeyError, AttributeError,
            # int(inf) y float() de un entero de cientos de cifras no dan ValueError,
            # y un JSON muy anidado tampoco: sin ellos el estado seguía sin reiniciarse.
            OverflowError, RecursionError,
        ) as exc:
            raise EstadoIlegible(type(exc).__name__) from exc


class EstadoIlegible(ValueError):
    """El estado de una tarjeta guardado en Redis no tiene la forma esperada."""


def _finito(valor) -> float:
    numero = float(valor)
    if not math.isfinite(numero):
        raise ValueError("número no finito")
    return numero


def _features(guardadas) -> dict:
    """Features de una transacción ya vista, con los tipos que usa la reentrega."""
    return asdict(OnlineFeatures(
        n_tx_1h=int(_finito(guardadas["n_tx_1h"])),
        sum_amount_1h=_finito(guardadas["sum_amount_1h"]),
        seconds_since_last=_finito(guardadas["seconds_since_last"]),
        avg_amount_hist=_finito(guardadas["avg_amount_hist"]),
        is_foreign=bool(guardadas["is_foreign"]),
    ))


def _compute(state: _CardState, tx: Transaction) -> OnlineFeatures:
    replay = state.seen.get(tx.tx_id)
    if replay is not None:
        # Reentrega (Kafka) o reintento de /score: mismas features que la primera vez y
        # sin tocar el estado; si no, la copia contaria como rafaga (n_tx_1h + 1,
        # 0 s desde la anterior) y podria generar una alerta falsa.
        return OnlineFeatures(**replay)
    window_start = tx.timestamp - WINDOW_SECONDS
    # Solo cuenta lo ANTERIOR a esta transaccion. Una que llega tarde (una compra
    # offline que el terminal sube despues, una reentrega tras otras mas nuevas, /score
    # con su propio timestamp) veia como «ultima hora» las posteriores a ella y como
    # «anterior» la mas reciente de todas: n_tx_1h inflado y 0 s desde la anterior
    # (velocidad_extrema), una alerta falsa por llegar desordenada.
    anteriores = [(ts, amt) for ts, amt in state.recent if ts <= tx.timestamp]
    recent_in_window = [(ts, amt) for ts, amt in anteriores if ts >= window_start]
    last_ts = max((ts for ts, _ in anteriores), default=None)
    seconds_since_last = (
        min(max(tx.timestamp - last_ts, 0.0), NEW_CARD_GAP) if last_ts is not None else NEW_CARD_GAP
    )
    avg_hist = state.hist_sum / state.hist_count if state.hist_count else tx.amount
    home = state.home_country or tx.country
    features = OnlineFeatures(
        n_tx_1h=len(recent_in_window),
        sum_amount_1h=round(sum(amt for _, amt in recent_in_window), 2),
        seconds_since_last=round(seconds_since_last, 1),
        avg_amount_hist=round(avg_hist, 2),
        is_foreign=tx.country != home,
    )
    # actualizar estado: las MAX_RECENT mas recientes en orden temporal, anteriores o
    # posteriores a esta. No se poda por la ventana de ESTA transaccion: una en vivo
    # borraba lo de hace mas de una hora y la tardia que llegaba despues (una rafaga
    # offline subida entre compras en vivo) se veia como tarjeta nueva, sin rafaga.
    state.recent = sorted(state.recent + [(tx.timestamp, tx.amount)])[-MAX_RECENT:]
    state.hist_count += 1
    state.hist_sum += tx.amount
    if state.home_country is None:
        state.home_country = tx.country
    state.seen[tx.tx_id] = asdict(features)
    while len(state.seen) > MAX_SEEN:
        del state.seen[next(iter(state.seen))]
    return features


class InMemoryFeatureStore:
    def __init__(self) -> None:
        self._states: dict[str, _CardState] = {}
        self._lock = threading.Lock()

    def update_and_get(self, tx: Transaction) -> OnlineFeatures:
        with self._lock:
            state = self._states.setdefault(tx.card_id, _CardState())
            return _compute(state, tx)


class RedisFeatureStore:
    """Estado por tarjeta serializado en Redis (import perezoso)."""

    def __init__(self, url: str, ttl_seconds: int = 7 * 86400) -> None:
        import redis  # import perezoso

        self._client = redis.Redis.from_url(url, decode_responses=True)
        self._ttl = ttl_seconds

    def update_and_get(self, tx: Transaction) -> OnlineFeatures:
        from redis import WatchError

        key = f"fraud:card:{tx.card_id}"
        with self._client.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(key)
                    raw = pipe.get(key)
                    state = self._cargar(raw, tx)
                    features = _compute(state, tx)
                    pipe.multi()
                    pipe.set(key, state.to_json(), ex=self._ttl)
                    pipe.execute()
                    return features
                except WatchError:
                    # Reload state after another worker updated this card.
                    continue


    @staticmethod
    def _cargar(raw: str | None, tx: Transaction) -> _CardState:
        """Estado de la tarjeta; uno nuevo si no hay o si el guardado es ilegible.

        Un estado ilegible (escrito por otra versión, editado a mano, truncado)
        hacía fallar como permanente cada transacción de esa tarjeta, porque el
        estado nunca se reescribía: la tarjeta quedaba fuera de la detección hasta
        que caducara su clave (7 días). Se registra y se empieza de cero: se
        pierde su historial, no sus transacciones, y el SET lo sustituye.
        """
        if not raw:
            return _CardState()
        try:
            return _CardState.from_json(raw)
        except EstadoIlegible as exc:
            logger.warning("Estado de tarjeta ilegible en Redis (%s): se reinicia su historial "
                           "tx_id=%r", exc, tx.tx_id)
            return _CardState()


def build_feature_store(settings) -> FeatureStore:
    if settings.feature_store_backend == "memory":
        return InMemoryFeatureStore()
    if settings.feature_store_backend == "redis":
        return RedisFeatureStore(settings.redis_url)
    raise ValueError(f"Backend de feature store desconocido: {settings.feature_store_backend}")


def build_vector(tx: Transaction, online: OnlineFeatures) -> list[float]:
    """Vector de features en el ORDEN CANONICO de FEATURE_NAMES (train == serve)."""
    hour = (tx.timestamp % 86_400) / 3600.0
    amount_ratio = tx.amount / max(online.avg_amount_hist, 1.0)
    return [
        float(tx.amount),
        float(hour),
        1.0 if online.is_foreign else 0.0,
        float(tx.merchant_risk),
        float(online.n_tx_1h),
        float(online.sum_amount_1h),
        float(online.seconds_since_last),
        float(min(amount_ratio, 50.0)),
    ]


def reasons(tx: Transaction, online: OnlineFeatures) -> list[str]:
    """Explicacion heuristica de la alerta (para el analista de fraude)."""
    hour = (tx.timestamp % 86_400) / 3600.0
    amount_ratio = tx.amount / max(online.avg_amount_hist, 1.0)
    flags: list[str] = []
    if amount_ratio >= 4:
        flags.append(f"importe_anomalo(x{amount_ratio:.1f} sobre su media)")
    if online.n_tx_1h >= 5:
        flags.append(f"rafaga_transacciones({online.n_tx_1h} en 1h)")
    if online.seconds_since_last <= 30:
        flags.append("velocidad_extrema(<30s desde la anterior)")
    if online.is_foreign:
        flags.append(f"pais_inusual({tx.country})")
    if tx.merchant_risk >= 0.7:
        flags.append(f"comercio_alto_riesgo({tx.merchant_category})")
    if hour < 6:
        flags.append("horario_nocturno")
    return flags


def _unused_math_guard() -> float:  # pragma: no cover
    return math.pi
