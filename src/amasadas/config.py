"""Configuración tipada con pydantic-settings: lee variables AMASADAS_* y el fichero .env."""

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AMASADAS_", env_file=".env", extra="ignore")

    lake_path: Path = Path("data/lake")

    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "amasadas.raw"
    kafka_dlq_topic: str = "amasadas.dlq"
    kafka_group: str = "bronze-writer"

    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_topic: str = "planta/+/amasadas"

    api_url: str = "http://localhost:8000"
    llm_model: str = "azure_openai:gpt-4o-mini"

    # Tolerancia de dosificación de cemento (en %) para marcar una amasada como no conforme.
    tolerancia_cemento_pct: float = 2.0

    def table(self, layer: str, name: str) -> str:
        return str(self.lake_path / layer / name)


@lru_cache
def get_settings() -> Settings:
    return Settings()
