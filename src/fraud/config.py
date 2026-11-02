"""Configuracion 12-factor. Prefijo de entorno: FRAUD_."""

from functools import lru_cache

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

    # Feature store online: "memory" | "redis"
    feature_store_backend: str = "memory"
    redis_url: str = "redis://redis:6379/0"

    # Persistencia de alertas
    database_url: str = "sqlite:///./data/fraud.db"

    # Modelo
    model_dir: str = "models"
    alert_threshold: float = 0.80

    # Simulador
    simulator_rate_tps: float = 5.0
    simulator_fraud_ratio: float = 0.03


@lru_cache
def get_settings() -> Settings:
    return Settings()
