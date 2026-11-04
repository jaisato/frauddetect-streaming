"""Configuracion 12-factor. Prefijo de entorno: FRAUD_."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="FRAUD_", env_file=".env", extra="ignore")

    app_name: str = "frauddetect-streaming"
    environment: str = "dev"
    log_level: str = "INFO"
    # API key (cabecera X-API-Key) para todo salvo /health; obligatoria en produccion
    api_key: str | None = None

    # Bus de mensajes: "memory" (tests) | "kafka"
    bus_backend: str = "memory"
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_group_id: str = "fraud-detector"
    transactions_topic: str = "transactions"
    alerts_topic: str = "fraud-alerts"
    # Topico dead-letter: el detector publica ahi, con el motivo, cada mensaje que
    # descarta (invalido o con un fallo permanente). Vacio = solo se descarta.
    dlq_topic: str = ""
    # Outbox de alertas (README, «Publicación de alertas»): cada cuanto se barren las
    # pendientes cuando Kafka responde (tras un fallo, con backoff exponencial), cuantas
    # se publican como mucho por barrido y cuanto se espera, por alerta, a que Kafka
    # confirme la entrega. Ese tiempo es tambien el plazo de cada barrido, que bloquea
    # el consumo como mucho unas dos veces: el tope lo deja lejos de los 300 s de
    # max.poll.interval.ms.
    outbox_sweep_interval_seconds: float = Field(default=5.0, gt=0)
    outbox_batch_size: int = Field(default=100, ge=1)
    outbox_publish_timeout_seconds: float = Field(default=10.0, gt=0, le=60)
    # POST /score encola sus alertas en el outbox, en la misma transaccion que la
    # alerta, y las publica el relay del detector (la API no conecta con Kafka).
    # False: se guardan sin publicar, salvo que su transaccion llegue por Kafka.
    score_api_publica_alertas: bool = True
    # Horas que se conservan las filas ya publicadas del outbox como registro de lo
    # enviado; el relay borra las mas antiguas como mucho una vez por hora. 0 = siempre.
    # Hasta 100 anos: mas, la fecha de corte ya no cabria en un datetime.
    outbox_retention_hours: float = Field(default=168.0, ge=0, le=100 * 365 * 24)

    # Feature store online: "memory" | "redis"
    feature_store_backend: str = "memory"
    redis_url: str = "redis://redis:6379/0"

    # Persistencia de alertas
    database_url: str = "sqlite:///./data/fraud.db"
    # En PostgreSQL, cada proceso crea y ajusta el esquema al arrancar por turno (README,
    # «Publicación de alertas»): si otro lo tiene, se espera a que termine como mucho estos
    # segundos y, si no acaba, el arranque falla y Compose lo reintenta. 0 = se espera sin
    # limite. Hasta el maximo de lock_timeout de PostgreSQL (2^31-1 ms, unos 24 dias).
    schema_turn_timeout_seconds: float = Field(default=120.0, ge=0, le=(2**31 - 1) / 1000)

    # Modelo
    model_dir: str = "models"
    alert_threshold: float = 0.80

    # Simulador
    simulator_rate_tps: float = 5.0
    simulator_fraud_ratio: float = 0.03


@lru_cache
def get_settings() -> Settings:
    return Settings()
