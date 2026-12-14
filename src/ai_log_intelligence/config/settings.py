from typing import Literal

from pydantic import Field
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
