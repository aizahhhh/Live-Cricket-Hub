"""RabbitMQ transformation worker with manual ack, 3-retry DLQ, Redis pub/sub, and Prometheus metrics."""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pika
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from shared.config import Settings, get_settings
from shared.db import DatabaseClient
from shared.messaging import (
    connect_rabbitmq,
    declare_rabbitmq_topology,
    publish_redis_event,
)
from shared.transformations import transform_raw_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("pika").setLevel(logging.WARNING)
logger = logging.getLogger("cricket_hub.worker")

WORKER_ID = os.getenv("HOSTNAME", socket.gethostname())

WORKER_UP: Gauge | None = None
BATCHES_PROCESSED = Counter(
    "cricket_hub_batches_processed_total",
    "Total batches processed by workers",
    ["source", "status"],
)
BATCH_DURATION = Histogram(
    "cricket_hub_batch_processing_seconds",
    "Time spent transforming and storing one batch",
)
ROWS_INSERTED = Counter(
    "cricket_hub_rows_inserted_total",
    "Total new score_updates rows inserted",
)
ROWS_DEDUPLICATED = Counter(
    "cricket_hub_rows_deduplicated_total",
    "Total duplicate score_updates rows skipped via ON CONFLICT",
)
ROWS_REJECTED = Counter(
    "cricket_hub_rows_rejected_total",
    "Total invalid rows rejected during validation",
)
WICKET_EVENTS = Counter(
    "cricket_hub_wicket_events_total",
    "Total wicket fall events detected",
)
DEAD_LETTER_BATCHES = Counter(
    "cricket_hub_dead_letter_batches_total",
    "Total batches routed to dead-letter queue after max retries",
)


def process_batch_payload(
    db: DatabaseClient,
    settings: Settings,
    message: dict[str, Any],
    *,
    publish_event: bool = True,
) -> dict[str, Any]:
    """Process one batch message: read raw file, transform, upsert idempotently, return summary."""
    started = time.perf_counter()
    batch_id = str(message["batch_id"])
    source = str(message.get("source", "unknown"))
    file_path = Path(str(message["file_path"]))

    db.update_batch_status(batch_id, "processing")

    if settings.worker_simulated_delay_ms > 0:
        time.sleep(settings.worker_simulated_delay_ms / 1000.0)

    if not file_path.exists():
        raise FileNotFoundError(f"Staged raw file missing: {file_path}")

    raw_bytes = file_path.read_bytes()
    transformed = transform_raw_payload(source=source, raw_content=raw_bytes)
    db_outcome = db.upsert_matches_and_scores(
        transformed.matches, transformed.score_updates
    )

    rejected_count = len(transformed.rejected_rows)
    dedup_count = transformed.deduplicated_in_batch + db_outcome["deduplicated"]
    inserted_count = db_outcome["inserted"]
    total_records = len(transformed.matches) + len(transformed.score_updates) + rejected_count

    db.update_batch_status(
        batch_id,
        "completed",
        records_total=total_records,
        records_inserted=inserted_count,
        records_rejected=rejected_count,
    )

    BATCHES_PROCESSED.labels(source=source, status="completed").inc()
    ROWS_INSERTED.inc(inserted_count)
    ROWS_DEDUPLICATED.inc(dedup_count)
    ROWS_REJECTED.inc(rejected_count)
    WICKET_EVENTS.inc(len(db_outcome["wicket_events"]))
    BATCH_DURATION.observe(time.perf_counter() - started)

    event_payload = {
        "type": "score_update",
        "worker_id": WORKER_ID,
        "batch_id": batch_id,
        "source": source,
        "inserted": inserted_count,
        "deduplicated": dedup_count,
        "rejected": rejected_count,
        "wicket_events": db_outcome["wicket_events"],
        "match_ids": [m.match_id for m in transformed.matches],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    if publish_event and settings.runtime_mode != "local":
        try:
            publish_redis_event(event_payload, settings=settings)
        except Exception as exc:
            # DB write already succeeded; never retry or dead-letter solely on a Redis hiccup.
            logger.warning("[%s] Redis publish failed for batch=%s: %s", WORKER_ID, batch_id, exc)

    logger.info(
        "[%s] Processed batch=%s source=%s inserted=%s dedup=%s rejected=%s wickets=%s",
        WORKER_ID,
        batch_id,
        source,
        inserted_count,
        dedup_count,
        rejected_count,
        len(db_outcome["wicket_events"]),
    )
    return event_payload


def run_worker() -> None:
    """Run blocking RabbitMQ consumer loop with ack-after-write and 3-strike DLQ."""
    global WORKER_UP
    settings = get_settings()
    db = DatabaseClient(settings)
    db.ensure_schema()

    if WORKER_UP is None:
        WORKER_UP = Gauge(
            "cricket_hub_worker_up",
            "Whether this transformation worker is healthy and running",
        )
    start_http_server(settings.worker_metrics_port)
    WORKER_UP.set(1)
    logger.info(
        "Worker %s exposing Prometheus metrics on :%s",
        WORKER_ID,
        settings.worker_metrics_port,
    )

    shutting_down = False

    def _handle_sig(_signum: int, _frame: Any) -> None:
        nonlocal shutting_down
        shutting_down = True
        if WORKER_UP is not None:
            WORKER_UP.set(0)

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    while not shutting_down:
        conn: pika.BlockingConnection | None = None
        try:
            conn = connect_rabbitmq(settings)
            ch = conn.channel()
            declare_rabbitmq_topology(ch, settings)
            ch.basic_qos(prefetch_count=1)

            def _on_message(
                channel: pika.adapters.blocking_connection.BlockingChannel,
                method: pika.spec.Basic.Deliver,
                properties: pika.spec.BasicProperties,
                body: bytes,
            ) -> None:
                headers = dict(properties.headers or {})
                retry_count = int(headers.get("x-retry-count", 0))
                payload: dict[str, Any] = {}
                batch_id = "unknown"
                source = "unknown"

                try:
                    payload = json.loads(body.decode("utf-8"))
                    batch_id = str(payload.get("batch_id", "unknown"))
                    source = str(payload.get("source", "unknown"))

                    process_batch_payload(db, settings, payload, publish_event=True)
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    next_retry = retry_count + 1
                    logger.exception(
                        "[%s] Error processing batch=%s (attempt %s/%s): %s",
                        WORKER_ID,
                        batch_id,
                        next_retry,
                        settings.max_batch_retries,
                        exc,
                    )
                    if next_retry < settings.max_batch_retries:
                        db.update_batch_status(
                            batch_id,
                            "retrying",
                            retries=next_retry,
                            error_message=str(exc),
                        )
                        BATCHES_PROCESSED.labels(source=source, status="retrying").inc()
                        headers["x-retry-count"] = next_retry
                        channel.basic_publish(
                            exchange=settings.rabbitmq_exchange,
                            routing_key=settings.rabbitmq_queue,
                            body=body,
                            properties=pika.BasicProperties(
                                delivery_mode=2,
                                content_type="application/json",
                                headers=headers,
                            ),
                        )
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                    else:
                        db.update_batch_status(
                            batch_id,
                            "dead_letter",
                            retries=next_retry,
                            error_message=str(exc),
                        )
                        BATCHES_PROCESSED.labels(source=source, status="dead_letter").inc()
                        DEAD_LETTER_BATCHES.inc()
                        try:
                            publish_redis_event(
                                {
                                    "type": "batch_dead_letter",
                                    "worker_id": WORKER_ID,
                                    "batch_id": batch_id,
                                    "source": source,
                                    "retries": next_retry,
                                    "error": str(exc),
                                    "timestamp": datetime.now(timezone.utc).isoformat(),
                                },
                                settings=settings,
                            )
                        except Exception:
                            logger.warning("Failed to publish DLQ notification to Redis")
                        # Reject without requeue so RabbitMQ routes via DLX to batches.dlq
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            ch.basic_consume(
                queue=settings.rabbitmq_queue,
                on_message_callback=_on_message,
                auto_ack=False,
            )
            logger.info("Worker %s listening on queue=%s", WORKER_ID, settings.rabbitmq_queue)
            while not shutting_down and conn.is_open:
                conn.process_data_events(time_limit=1.0)
        except Exception as exc:  # pragma: no cover - reconnect loop
            logger.error("Worker connection loop error: %s", exc)
            time.sleep(2.0)
        finally:
            if conn and conn.is_open:
                conn.close()


if __name__ == "__main__":
    run_worker()
