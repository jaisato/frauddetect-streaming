"""Simulador de transacciones de tarjeta con patrones de fraude inyectados.

Cada cliente tiene un perfil de comportamiento (importe medio, pais, categorias
habituales). El fraude se inyecta con dos patrones clasicos:
  - "burst": rafaga de compras en segundos (card testing / tarjeta robada).
  - "high_foreign": importes muy superiores al habitual desde pais extranjero,
    tipicamente de madrugada y en comercios de alto riesgo.

Usos:
  - Entrenamiento: `generate_labeled_stream` devuelve (transaccion, etiqueta).
  - Demo en vivo: `python -m fraud.simulator` publica en Kafka a un ritmo dado.
"""

from __future__ import annotations

import random
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

from fraud.domain import Transaction

NORMAL_CATEGORIES = ["supermercado", "restaurante", "transporte", "moda", "online", "viajes"]
RISKY_CATEGORIES = ["apuestas", "cripto", "electronica", "online"]
FOREIGN_COUNTRIES = ["RO", "NG", "US", "CN", "RU", "BR"]
BASE_TS = 1_760_000_000.0  # epoch fijo para reproducibilidad


@dataclass
class CustomerProfile:
    card_id: str
    avg_amount: float
    home_country: str = "ES"


def _make_profiles(n_customers: int, rng: random.Random) -> list[CustomerProfile]:
    return [
        CustomerProfile(card_id=f"card-{i:05d}", avg_amount=rng.uniform(12, 90))
        for i in range(n_customers)
    ]


def _normal_tx(profile: CustomerProfile, ts: float, rng: random.Random) -> Transaction:
    amount = max(1.0, rng.lognormvariate(0, 0.45) * profile.avg_amount)
    country = profile.home_country if rng.random() > 0.03 else rng.choice(FOREIGN_COUNTRIES)
    return Transaction(
        tx_id=str(uuid.uuid4()),
        card_id=profile.card_id,
        amount=round(amount, 2),
        country=country,
        merchant_category=rng.choice(NORMAL_CATEGORIES),
        timestamp=ts,
    )


def _fraud_episode(
    profile: CustomerProfile, ts: float, rng: random.Random
) -> list[Transaction]:
    pattern = rng.choice(["burst", "high_foreign"])
    txs: list[Transaction] = []
    if pattern == "burst":
        n = rng.randint(6, 10)
        for i in range(n):
            txs.append(
                Transaction(
                    tx_id=str(uuid.uuid4()),
                    card_id=profile.card_id,
                    amount=round(rng.uniform(1, 40), 2),
                    country=rng.choice([profile.home_country, rng.choice(FOREIGN_COUNTRIES)]),
                    merchant_category=rng.choice(RISKY_CATEGORIES),
                    timestamp=ts + i * rng.uniform(3, 15),
                )
            )
    else:  # high_foreign
        night_offset = rng.uniform(0, 5 * 3600)  # madrugada
        day_start = (ts // 86400) * 86400
        for i in range(rng.randint(1, 3)):
            txs.append(
                Transaction(
                    tx_id=str(uuid.uuid4()),
                    card_id=profile.card_id,
                    amount=round(profile.avg_amount * rng.uniform(8, 20), 2),
                    country=rng.choice(FOREIGN_COUNTRIES),
                    merchant_category=rng.choice(RISKY_CATEGORIES),
                    timestamp=day_start + night_offset + i * rng.uniform(30, 120),
                )
            )
    return txs


def generate_labeled_stream(
    n_customers: int = 200,
    n_events: int = 5000,
    fraud_ratio: float = 0.03,
    seed: int = 42,
) -> Iterator[tuple[Transaction, int]]:
    """Genera un flujo ORDENADO EN EL TIEMPO de (transaccion, etiqueta 0/1)."""
    rng = random.Random(seed)
    profiles = _make_profiles(n_customers, rng)
    ts = BASE_TS
    emitted = 0
    while emitted < n_events:
        ts += rng.expovariate(1 / 20)  # ~1 evento cada 20 s de tiempo simulado
        profile = rng.choice(profiles)
        if rng.random() < fraud_ratio:
            for tx in _fraud_episode(profile, ts, rng):
                yield tx, 1
                emitted += 1
        else:
            yield _normal_tx(profile, ts, rng), 0
            emitted += 1


def run_producer() -> None:
    """Publica transacciones simuladas en Kafka (servicio `simulator` en compose)."""
    from fraud.bus import build_bus
    from fraud.config import get_settings
    from fraud.logging_conf import configure_logging

    settings = get_settings()
    configure_logging(settings.log_level)
    bus = build_bus(settings)
    interval = 1.0 / settings.simulator_rate_tps
    stream = generate_labeled_stream(
        n_customers=300, n_events=10_000_000, fraud_ratio=settings.simulator_fraud_ratio
    )
    for tx, label in stream:
        publicar_transaccion(bus, settings.transactions_topic, tx, label)
        time.sleep(interval)


def publicar_transaccion(bus, topic: str, tx: Transaction, label: int) -> None:
    """Publica una transaccion en vivo con su card_id como clave.

    Sin clave, Kafka repartia las transacciones de una tarjeta entre particiones y,
    con varias replicas del detector, se procesaban a la vez y desordenadas: una
    anterior que llegaba despues contaba 0 s desde la "ultima" (velocidad_extrema) y
    entraba en la rafaga de la hora siguiente. Con la clave, todas las de una tarjeta
    van a la misma particion y las procesa una sola replica, en orden.
    """
    payload = tx.model_dump()
    payload["timestamp"] = time.time()  # en vivo usamos reloj real
    payload["_label"] = label  # solo para evaluacion en demo
    bus.publish(topic, payload, key=tx.card_id)


if __name__ == "__main__":
    run_producer()
