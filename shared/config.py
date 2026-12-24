"""Shared configuration settings for Cricket Live Hub services."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env")


def _is_vercel_env() -> bool:
    return bool(os.getenv("VERCEL") or os.getenv("VERCEL_ENV"))


def _default_runtime_mode() -> str:
    explicit = os.getenv("RUNTIME_MODE")
    if explicit:
        return explicit
    return "serverless" if _is_vercel_env() else "distributed"


def _default_local_db_path() -> Path:
    explicit = os.getenv("LOCAL_DB_PATH")
    if explicit:
        return Path(explicit)
    if _is_vercel_env():
        return Path("/tmp/cricket_local.db")
    return ROOT_DIR / "data" / "local_dev.db"


def _default_staging_dir() -> Path:
    explicit = os.getenv("STAGING_DIR")
    if explicit:
        return Path(explicit)
    if _is_vercel_env():
        return Path("/tmp/cricket_staging")
    return ROOT_DIR / "data" / "staging"


@dataclass(frozen=True)
class Settings:
    """Immutable application settings sourced from environment variables."""

    runtime_mode: str = _default_runtime_mode()
    database_url: str = os.getenv("DATABASE_URL", "")
    local_db_path: Path = _default_local_db_path()

    cricketdata_api_key: str = os.getenv("CRICKETDATA_API_KEY", "")
    cricketdata_api_url: str = os.getenv(
        "CRICKETDATA_API_URL", "https://api.cricapi.com/v1/currentMatches"
    )
    cricketdata_daily_limit: int = int(os.getenv("CRICKETDATA_DAILY_LIMIT", "100"))

    sportscore_api_url: str = os.getenv(
        "SPORTSCORE_API_URL", "https://sportscore.com/api/widget/matches/?sport=cricket&limit=25"
    )
    enable_live_external_apis: bool = (
        os.getenv("ENABLE_LIVE_EXTERNAL_APIS", "false").lower() == "true"
    )

    rabbitmq_url: str = os.getenv(
        "RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F"
    )
    rabbitmq_exchange: str = os.getenv("RABBITMQ_EXCHANGE", "cricket.events")
    rabbitmq_queue: str = os.getenv("RABBITMQ_QUEUE", "batches.raw")
    rabbitmq_dlx: str = os.getenv("RABBITMQ_DLX", "dlx.batches")
    rabbitmq_dlq: str = os.getenv("RABBITMQ_DLQ", "batches.dlq")
    max_batch_retries: int = int(os.getenv("MAX_BATCH_RETRIES", "3"))

    redis_url: str = os.getenv("REDIS_URL", "redis://redis:6379/0")
    redis_channel: str = os.getenv("REDIS_CHANNEL", "cricket:score_updates")

    staging_dir: Path = _default_staging_dir()
    inbox_dir: Path = Path(os.getenv("INBOX_DIR", str(ROOT_DIR / "data" / "inbox")))

    stale_match_seconds: int = int(os.getenv("STALE_MATCH_SECONDS", "300"))
    worker_metrics_port: int = int(os.getenv("WORKER_METRICS_PORT", "9101"))
    api_port: int = int(os.getenv("API_PORT", "8000"))
    worker_simulated_delay_ms: int = int(os.getenv("WORKER_SIMULATED_DELAY_MS", "0"))


def get_settings() -> Settings:
    """Return fresh settings reflecting current environment variables."""
    return Settings(
        runtime_mode=_default_runtime_mode(),
        database_url=os.getenv("DATABASE_URL", ""),
        local_db_path=_default_local_db_path(),
        cricketdata_api_key=os.getenv("CRICKETDATA_API_KEY", ""),
        cricketdata_api_url=os.getenv(
            "CRICKETDATA_API_URL", "https://api.cricapi.com/v1/currentMatches"
        ),
        cricketdata_daily_limit=int(os.getenv("CRICKETDATA_DAILY_LIMIT", "100")),
        sportscore_api_url=os.getenv(
            "SPORTSCORE_API_URL", "https://sportscore.com/api/widget/matches/?sport=cricket&limit=25"
        ),
        enable_live_external_apis=(
            os.getenv("ENABLE_LIVE_EXTERNAL_APIS", "false").lower() == "true"
        ),
        rabbitmq_url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F"),
        rabbitmq_exchange=os.getenv("RABBITMQ_EXCHANGE", "cricket.events"),
        rabbitmq_queue=os.getenv("RABBITMQ_QUEUE", "batches.raw"),
        rabbitmq_dlx=os.getenv("RABBITMQ_DLX", "dlx.batches"),
        rabbitmq_dlq=os.getenv("RABBITMQ_DLQ", "batches.dlq"),
        max_batch_retries=int(os.getenv("MAX_BATCH_RETRIES", "3")),
        redis_url=os.getenv("REDIS_URL", "redis://redis:6379/0"),
        redis_channel=os.getenv("REDIS_CHANNEL", "cricket:score_updates"),
        staging_dir=_default_staging_dir(),
        inbox_dir=Path(os.getenv("INBOX_DIR", str(ROOT_DIR / "data" / "inbox"))),
        stale_match_seconds=int(os.getenv("STALE_MATCH_SECONDS", "300")),
        worker_metrics_port=int(os.getenv("WORKER_METRICS_PORT", "9101")),
        api_port=int(os.getenv("API_PORT", "8000")),
        worker_simulated_delay_ms=int(os.getenv("WORKER_SIMULATED_DELAY_MS", "0")),
    )
