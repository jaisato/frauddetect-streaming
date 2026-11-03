"""Persistencia de alertas y de su outbox (SQLAlchemy 2.0; SQLite dev / PostgreSQL prod)."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    create_engine,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from sqlalchemy.pool import StaticPool


class Base(DeclarativeBase):
    pass


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Alert(Base):
    __tablename__ = "alerts"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    card_id: Mapped[str] = mapped_column(String(40), index=True)
    tx_id: Mapped[str] = mapped_column(String(36), unique=True)
    amount: Mapped[float] = mapped_column(Float)
    country: Mapped[str] = mapped_column(String(2))
    merchant_category: Mapped[str] = mapped_column(String(40))
    score: Mapped[float] = mapped_column(Float, index=True)
    reasons: Mapped[list | None] = mapped_column(JSON, nullable=True)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "card_id": self.card_id,
            "tx_id": self.tx_id,
            "amount": self.amount,
            "country": self.country,
            "merchant_category": self.merchant_category,
            "score": self.score,
            "reasons": self.reasons or [],
        }


class AlertOutbox(Base):
    """Mensaje de una alerta para `fraud-alerts`, pendiente o ya publicado (outbox).

    El detector lo inserta en la misma transaccion que su `Alert`, con el mensaje
    exacto que se publicara; el relay (`fraud.outbox`) lo publica y solo marca
    `published_at` cuando Kafka confirma la entrega. `published_at` nulo = pendiente.
    Las filas publicadas se conservan como registro de lo enviado.
    """

    __tablename__ = "alert_outbox"
    __table_args__ = (
        # Solo las pendientes y en orden de creacion: el barrido encuentra la mas
        # antigua sin recorrer las ya publicadas.
        Index(
            "ix_alert_outbox_pendientes",
            "id",
            postgresql_where=text("published_at IS NULL"),
            sqlite_where=text("published_at IS NULL"),
        ),
    )

    # Secuencia de la BD: da el orden de creacion en el que se publican. En SQLite
    # solo INTEGER PRIMARY KEY se autoincrementa.
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    # Estable por tx_id (uuid5): el mismo en cada reintento, para deduplicar.
    event_id: Mapped[str] = mapped_column(String(36), unique=True)
    tx_id: Mapped[str] = mapped_column(String(36), unique=True)
    topic: Mapped[str] = mapped_column(String(249))  # longitud maxima de un topico de Kafka
    message_key: Mapped[str] = mapped_column(String(36))
    payload: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(500), nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


def build_session_factory(database_url: str):
    url = make_url(database_url)
    if url.get_backend_name() == "sqlite" and url.database not in (None, "", ":memory:"):
        # SQLite no crea directorios: con la URL por defecto (./data/...) fallaba al arrancar
        Path(url.database).parent.mkdir(parents=True, exist_ok=True)
    connect_args = {"check_same_thread": False} if database_url.startswith("sqlite") else {}
    engine_kwargs: dict = {}
    if url.get_backend_name() == "sqlite" and url.database in (None, "", ":memory:"):
        # Una BD SQLite en memoria vive en su conexion y el pool por defecto
        # (SingletonThreadPool) abre una por hilo: el trabajo movido al threadpool
        # veria una BD vacia ("no such table"). Una unica conexion compartida.
        engine_kwargs["poolclass"] = StaticPool
    engine = create_engine(database_url, connect_args=connect_args, **engine_kwargs)
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)
