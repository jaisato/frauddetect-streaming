"""Persistencia de alertas y de su outbox (SQLAlchemy 2.0; SQLite dev / PostgreSQL prod)."""

from __future__ import annotations

import logging
import random
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Engine,
    Float,
    Index,
    Integer,
    String,
    create_engine,
    inspect,
    text,
)
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateIndex

logger = logging.getLogger(__name__)

# Ancho de un card_id: el de Transaction.card_id. La clave de los mensajes de alertas
# en Kafka es el card_id, asi que AlertOutbox.message_key tiene el mismo.
LONGITUD_CARD_ID = 40
# Ajustes del esquema al arrancar (ajustar_esquema): mientras un ALTER o un CREATE
# INDEX espera el bloqueo de alert_outbox, las escrituras en la tabla esperan detras.
# Cada intento lo espera como mucho ESPERA_DE_BLOQUEO; si no llega, se reintenta tras
# una pausa al azar, hasta INTENTOS_DE_BLOQUEO veces, y despues el arranque falla
# (Compose lo reintenta).
ESPERA_DE_BLOQUEO = "2s"
INTENTOS_DE_BLOQUEO = 10
PAUSA_ENTRE_INTENTOS_SEGUNDOS = (0.5, 2.0)
_LOCK_NOT_AVAILABLE = "55P03"  # SQLSTATE de PostgreSQL al vencer lock_timeout
# Indice de las filas publicadas del outbox, por fecha de publicacion: la purga
# (fraud.outbox.purgar_publicadas) encuentra las mas antiguas sin recorrer la tabla.
INDICE_DE_PURGA = "ix_alert_outbox_publicadas"


class Base(DeclarativeBase):
    pass


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Alert(Base):
    __tablename__ = "alerts"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    card_id: Mapped[str] = mapped_column(String(LONGITUD_CARD_ID), index=True)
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

    Se inserta en la misma transaccion que su `Alert`, con el mensaje exacto que se
    publicara y su clave; el relay (`fraud.outbox`) lo publica y solo marca
    `published_at` cuando Kafka confirma la entrega. `published_at` nulo = pendiente.
    Las filas publicadas se conservan como registro de lo enviado durante
    FRAUD_OUTBOX_RETENTION_HOURS; despues las purga el relay.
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
        # Las publicadas, por fecha de publicacion, para la purga. En una tabla de
        # antes de la purga lo crea ajustar_esquema.
        Index(
            INDICE_DE_PURGA,
            "published_at",
            postgresql_where=text("published_at IS NOT NULL"),
            sqlite_where=text("published_at IS NOT NULL"),
        ),
    )

    # Secuencia de la BD: da el orden de creacion en el que se publican. En SQLite
    # solo INTEGER PRIMARY KEY se autoincrementa.
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    # Estable por tx_id (uuid5): el mismo en cada reintento, para deduplicar.
    event_id: Mapped[str] = mapped_column(String(36), unique=True)
    tx_id: Mapped[str] = mapped_column(String(36), unique=True)
    topic: Mapped[str] = mapped_column(String(249))  # longitud maxima de un topico de Kafka
    # Clave del mensaje en Kafka, la que se le dio al escribir la fila: el card_id (las
    # filas de antes llevan el tx_id y lo conservan). En una tabla de cuando era el
    # tx_id, ajustar_esquema la amplia al arrancar.
    message_key: Mapped[str] = mapped_column(String(LONGITUD_CARD_ID))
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
    ajustar_esquema(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


def ajustar_esquema(engine: Engine) -> None:
    """Lleva al modelo actual las tablas que creo una version anterior, sin migraciones.

    `create_all` crea las tablas que faltan (con sus indices), pero nunca altera una
    que ya existe. Cada ajuste mira antes el catalogo, sin bloquear nada, y solo
    actua si hace falta: es idempotente, en un arranque normal no cambia nada y
    varias replicas pueden arrancar a la vez sobre tablas ya creadas (en una BD
    vacia, el propio create_all puede chocar con otro arranque simultaneo; Compose
    reinicia el que falla).
    """
    _ampliar_clave_del_outbox(engine)
    _crear_indice_de_purga(engine)


def _con_reintentos_de_bloqueo(engine: Engine, ajuste: Callable[[Connection], Any], que: str):
    """Ejecuta `ajuste(conn)` en una transaccion y devuelve lo que devuelva.

    En PostgreSQL, con lock_timeout = ESPERA_DE_BLOQUEO: las escrituras que se ponen en
    cola detras de un ALTER o un CREATE INDEX nunca esperan mas que eso, y entre un
    intento y el siguiente quedan libres. Si vence, se reintenta tras una pausa al
    azar (para no coincidir con otras replicas); agotados INTENTOS_DE_BLOQUEO, se
    relanza el error.
    """
    for intento in range(1, INTENTOS_DE_BLOQUEO + 1):
        try:
            with engine.begin() as conn:
                if engine.dialect.name == "postgresql":
                    conn.execute(text(f"SET LOCAL lock_timeout = '{ESPERA_DE_BLOQUEO}'"))
                return ajuste(conn)
        except sa_exc.OperationalError as exc:
            if (getattr(exc.orig, "sqlstate", None) != _LOCK_NOT_AVAILABLE
                    or intento == INTENTOS_DE_BLOQUEO):
                raise
            pausa = random.uniform(*PAUSA_ENTRE_INTENTOS_SEGUNDOS)
            logger.warning("Esquema: %s espera el bloqueo de alert_outbox, que retiene otra "
                           "transaccion; intento %d de %d, el siguiente en %.1f s",
                           que, intento, INTENTOS_DE_BLOQUEO, pausa)
            time.sleep(pausa)


def _crear_indice_de_purga(engine: Engine) -> None:
    """Crea el indice de la purga en una tabla alert_outbox de antes de la purga.

    Solo si el catalogo dice que falta, con CREATE INDEX IF NOT EXISTS (PostgreSQL y
    SQLite). En PostgreSQL, construirlo bloquea las escrituras en la tabla mientras
    dura: milisegundos con las filas de unos dias; con muchas mas, se puede crear
    antes a mano con CREATE INDEX CONCURRENTLY y el mismo nombre. El bloqueo se
    espera como el del ALTER (_con_reintentos_de_bloqueo). Si otra replica lo crea a
    la vez, la que pierde la carrera falla al registrarlo en el catalogo: si el
    indice ya existe, se sigue.
    """
    if inspect(engine).has_index("alert_outbox", INDICE_DE_PURGA):
        return
    try:
        creado = _con_reintentos_de_bloqueo(engine, _crear_indice,
                                            f"crear el indice {INDICE_DE_PURGA}")
    except sa_exc.DBAPIError:
        if not inspect(engine).has_index("alert_outbox", INDICE_DE_PURGA):
            raise
        return
    if creado:
        logger.info("Esquema: creado el indice %s de alert_outbox para la purga",
                    INDICE_DE_PURGA)


def _crear_indice(conn: Connection) -> bool:
    """Crea el indice de la purga si falta (lo mira otra vez: pudo crearlo otra replica)."""
    if inspect(conn).has_index("alert_outbox", INDICE_DE_PURGA):
        return False
    (indice,) = [i for i in AlertOutbox.__table__.indexes if i.name == INDICE_DE_PURGA]
    conn.execute(CreateIndex(indice, if_not_exists=True))
    return True


def _ampliar_clave_del_outbox(engine: Engine) -> None:
    """Amplia la clave de una tabla alert_outbox de cuando la clave era el tx_id.

    Esa tabla tiene `message_key VARCHAR(36)` y PostgreSQL rechazaria la fila de un
    card_id de 37 a 40 caracteres, y con ella la alerta (van en la misma
    transaccion). Ampliar un VARCHAR no reescribe la tabla ni sus indices, solo el
    catalogo, pero pide un bloqueo exclusivo de la tabla, que se espera con
    _con_reintentos_de_bloqueo. SQLite no aplica la longitud de VARCHAR: no hace
    falta nada.
    """
    if engine.dialect.name != "postgresql":
        return
    longitud = _con_reintentos_de_bloqueo(engine, _ampliar_clave,
                                          "ampliar alert_outbox.message_key")
    if longitud is not None:
        logger.info("Esquema: alert_outbox.message_key ampliada de VARCHAR(%d) a "
                    "VARCHAR(%d) para la clave card_id", longitud, LONGITUD_CARD_ID)


def _ampliar_clave(conn: Connection) -> int | None:
    """Amplia message_key si mide menos; devuelve la longitud de antes (None: nada)."""
    longitud = conn.scalar(
        text(
            "SELECT character_maximum_length FROM information_schema.columns"
            " WHERE table_schema = current_schema() AND table_name = 'alert_outbox'"
            " AND column_name = 'message_key'"
        )
    )
    if longitud is None or longitud >= LONGITUD_CARD_ID:
        return None
    conn.execute(
        text(f"ALTER TABLE alert_outbox ALTER COLUMN message_key TYPE VARCHAR({LONGITUD_CARD_ID})")
    )
    return longitud
