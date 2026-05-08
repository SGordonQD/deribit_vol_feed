from __future__ import annotations

import os
from dataclasses import dataclass


def _int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value else default


def _float_env(name: str, default: float) -> float:
    value = os.getenv(name)
    return float(value) if value else default


def _optional_upper_env(name: str) -> str | None:
    value = os.getenv(name)
    return value.upper() if value else None


def _vol_builder_group_id_env() -> str:
    value = os.getenv("VOL_BUILDER_GROUP_ID")
    if value:
        return value
    exchange = os.getenv("VOL_EXCHANGE", "deribit")
    ccy = os.getenv("VOL_CCY")
    if ccy:
        return f"vol_builder.{exchange}.{ccy.upper()}"
    return f"vol_builder.{exchange}"


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "35.177.187.66:9092")
    book_state_topic: str = os.getenv("BOOK_STATE_TOPIC", "quotes.book_state.deribit")
    reference_state_topic: str = os.getenv("REFERENCE_STATE_TOPIC", "quotes.reference_state.deribit")
    vol_state_topic: str = os.getenv("VOL_STATE_TOPIC", "quotes.vol_state.deribit")
    vol_delta_topic: str = os.getenv("VOL_DELTA_TOPIC", "quotes.vol_delta.deribit")
    vol_exchange: str = os.getenv("VOL_EXCHANGE", "deribit")
    vol_ccy: str | None = _optional_upper_env("VOL_CCY")
    vol_builder_group_id: str = _vol_builder_group_id_env()
    vol_depth: int = _int_env("VOL_DEPTH", 5)
    vol_fee_rate: float = _float_env("VOL_FEE_RATE", 0.03)
    vol_fee_cap: float = _float_env("VOL_FEE_CAP", 12.5)
    vol_topic_partitions: int = _int_env("VOL_TOPIC_PARTITIONS", 12)
    vol_publish_batch_size: int = _int_env("VOL_PUBLISH_BATCH_SIZE", 500)
    topic_replication_factor: int = _int_env("TOPIC_REPLICATION_FACTOR", 1)
    vol_delta_retention_ms: int = _int_env("VOL_DELTA_RETENTION_MS", 600_000)


def load_settings() -> Settings:
    return Settings()
