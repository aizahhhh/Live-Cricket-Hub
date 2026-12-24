"""RabbitMQ (with Dead-Letter Queue) and Redis Pub/Sub wrappers."""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import pika
import redis

from shared.config import Settings, get_settings

logger = logging.getLogger("cricket_hub.messaging")


def declare_rabbitmq_topology(channel: pika.adapters.blocking_connection.BlockingChannel, settings: Settings) -> None:
    """Declare durable exchange, dead-letter exchange, primary queue, and DLQ."""
    channel.exchange_declare(
        exchange=settings.rabbitmq_dlx,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(queue=settings.rabbitmq_dlq, durable=True)
    channel.queue_bind(
        queue=settings.rabbitmq_dlq,
        exchange=settings.rabbitmq_dlx,
        routing_key=settings.rabbitmq_queue,
    )

    channel.exchange_declare(
        exchange=settings.rabbitmq_exchange,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(
        queue=settings.rabbitmq_queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.rabbitmq_dlx,
            "x-dead-letter-routing-key": settings.rabbitmq_queue,
        },
    )
    channel.queue_bind(
        queue=settings.rabbitmq_queue,
        exchange=settings.rabbitmq_exchange,
        routing_key=settings.rabbitmq_queue,
    )


def connect_rabbitmq(settings: Settings, max_attempts: int = 20, delay_seconds: float = 2.0) -> pika.BlockingConnection:
    """Connect to RabbitMQ with exponential-friendly startup retries."""
    params = pika.URLParameters(settings.rabbitmq_url)
    params.heartbeat = 30
    params.blocked_connection_timeout = 30
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:  # pragma: no cover - network startup retry
            last_exc = exc
            logger.warning(
                "RabbitMQ not ready (attempt %s/%s): %s", attempt, max_attempts, exc
            )
            time.sleep(delay_seconds)
    raise RuntimeError(f"Could not connect to RabbitMQ after {max_attempts} attempts") from last_exc


def publish_batch_messages(
    payloads: list[dict[str, Any]],
    settings: Settings | None = None,
    retry_count: int = 0,
) -> None:
    """Publish multiple persistent batch messages over a single RabbitMQ connection."""
    if not payloads:
        return
    cfg = settings or get_settings()
    conn = connect_rabbitmq(cfg)
    try:
        ch = conn.channel()
        declare_rabbitmq_topology(ch, cfg)
        props = pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
            headers={"x-retry-count": retry_count},
        )
        for payload in payloads:
            ch.basic_publish(
                exchange=cfg.rabbitmq_exchange,
                routing_key=cfg.rabbitmq_queue,
                body=json.dumps(payload).encode("utf-8"),
                properties=props,
            )
    finally:
        conn.close()


def publish_batch_message(
    payload: dict[str, Any],
    settings: Settings | None = None,
    retry_count: int = 0,
) -> None:
    """Publish a persistent batch message to RabbitMQ `batches.raw`."""
    publish_batch_messages([payload], settings=settings, retry_count=retry_count)


def publish_redis_event(event: dict[str, Any], settings: Settings | None = None) -> None:
    """Publish a live update event to Redis pub/sub."""
    cfg = settings or get_settings()
    client = redis.Redis.from_url(cfg.redis_url, decode_responses=True)
    try:
        client.publish(cfg.redis_channel, json.dumps(event))
    finally:
        client.close()
