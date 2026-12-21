from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="ALI_",
        case_sensitive=False,
        extra="forbid",
        frozen=True,
    )

    app_name: str = "ai-log-intelligence"

    app_env: Literal[
        "development",
        "testing",
        "production",
    ] = "development"

    log_level: Literal[
        "DEBUG",
        "INFO",
        "WARNING",
        "ERROR",
        "CRITICAL",
    ] = "INFO"

    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        min_length=1,
    )

    kafka_raw_topic: str = Field(
        default="raw-logs",
        min_length=1,
    )

    kafka_consumer_group: str = Field(
        default="log-processor",
        min_length=1,
    )

    kafka_message_timeout_ms: int = Field(
        default=10000,
        gt=0,
    )

    kafka_broker_address_family: Literal[
        "any",
        "v4",
        "v6",
    ] = "any"

    max_log_payload_bytes: int = Field(
        default=65536,
        gt=0,
    )

    kafka_dead_letter_topic: str = Field(
        default="dead-letter-logs",
        min_length=1,
    )

    dlq_store_raw_payload: bool = False

    kafka_processed_topic: str = Field(
        default="processed-logs",
        min_length=1,
    )
    postgres_host: str = Field(
        default="127.0.0.1",
        min_length=1,
    )

    postgres_port: int = Field(
        default=5433,
        ge=1,
        le=65535,
    )

    postgres_db: str = "log_intelligence"
    postgres_user: str = "log_app"

    postgres_password: SecretStr | None = None

    kafka_storage_consumer_group: str = Field(
        default="log-storage",
        min_length=1,
    )

    ollama_model: str = Field(
        default="qwen3:1.7b",
        min_length=1,
    )

    ollama_port: int = Field(
        default=11434,
        ge=1,
        le=65535,
    )

    ollama_timeout_seconds: int = Field(
        default=120,
        gt=0,
    )
