"""Modelos de dominio."""

from __future__ import annotations

from pydantic import BaseModel, Field

MERCHANT_RISK = {
    "supermercado": 0.10,
    "restaurante": 0.15,
    "transporte": 0.15,
    "moda": 0.25,
    "electronica": 0.50,
    "viajes": 0.35,
    "online": 0.45,
    "apuestas": 0.85,
    "cripto": 0.90,
}


class Transaction(BaseModel):
    tx_id: str
    card_id: str
    amount: float = Field(..., gt=0)
    currency: str = "EUR"
    country: str = Field(..., min_length=2, max_length=2)
    merchant_category: str
    timestamp: float  # epoch seconds

    @property
    def merchant_risk(self) -> float:
        return MERCHANT_RISK.get(self.merchant_category, 0.3)
