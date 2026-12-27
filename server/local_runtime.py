"""In-process local runtime fallback (used ONLY when RUNTIME_MODE=local without Docker).

Mirrors RabbitMQ (batches.raw + 3-retry DLQ), 4 independent worker tasks, and Redis pub/sub
so the full pipeline, WebSocket streaming, and UI can be tested locally on Windows.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from shared.config import Settings
from shared.db import DatabaseClient
from worker.main import (
    BATCHES_PROCESSED,
    DEAD_LETTER_BATCHES,
    process_batch_payload,
)

logger = logging.getLogger("cricket_hub.local_runtime")


class LocalPipelineRuntime:
    """Simulates RabbitMQ queues, 4 worker consumers, and Redis pub/sub in-process."""

    def __init__(self, settings: Settings, db: DatabaseClient) -> None:
        self.settings = settings
        self.db = db
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.dlq: list[dict[str, Any]] = []
        self.subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self.worker_tasks: list[asyncio.Task[Any]] = []
        self.desired_workers: int = 4
        self.workers_paused: bool = False
        self.active_workers: dict[str, str] = {}
        self.recent_events: list[dict[str, Any]] = []

    async def start(self) -> None:
        await self.scale_workers(self.desired_workers)

    async def stop(self) -> None:
        for task in list(self.worker_tasks):
            task.cancel()
        if self.worker_tasks:
            await asyncio.gather(*self.worker_tasks, return_exceptions=True)
        self.worker_tasks.clear()
        self.active_workers.clear()

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        self.subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self.subscribers.discard(q)

    async def publish_event(self, event: dict[str, Any]) -> None:
        self.recent_events.insert(0, event)
        self.recent_events = self.recent_events[:40]
        for q in list(self.subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            await q.put(event)

    async def enqueue_batch(self, message: dict[str, Any], retry_count: int = 0) -> None:
        envelope = {**message, "x_retry_count": retry_count}
        self.db.update_batch_status(str(message["batch_id"]), "queued")
        await self.queue.put(envelope)
        await self.publish_event(
            {
                "type": "pipeline_stage",
                "stage": "rabbitmq",
                "batch_id": message["batch_id"],
                "source": message.get("source", "unknown"),
                "queue_depth": self.queue.qsize(),
                "dlq_depth": len(self.dlq),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )

    async def scale_workers(self, count: int) -> None:
        count = max(0, min(count, 8))
        self.desired_workers = count
        self.workers_paused = count == 0
        for task in list(self.worker_tasks):
            task.cancel()
        if self.worker_tasks:
            await asyncio.gather(*self.worker_tasks, return_exceptions=True)
        self.worker_tasks.clear()
        self.active_workers.clear()

        for idx in range(1, count + 1):
            wid = f"local-worker-{idx}"
            self.active_workers[wid] = "idle"
            self.worker_tasks.append(asyncio.create_task(self._worker_loop(wid)))

    async def _worker_loop(self, worker_id: str) -> None:
        logger.info("Local worker %s started", worker_id)
        try:
            while True:
                item = await self.queue.get()
                self.active_workers[worker_id] = f"processing:{item['batch_id']}"
                await self.publish_event(
                    {
                        "type": "worker_state",
                        "worker_id": worker_id,
                        "state": "processing",
                        "batch_id": item["batch_id"],
                        "queue_depth": self.queue.qsize(),
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                )
                try:
                    await asyncio.sleep(0.16)
                    outcome = await asyncio.to_thread(
                        process_batch_payload,
                        self.db,
                        self.settings,
                        item,
                        publish_event=False,
                    )
                    outcome["worker_id"] = worker_id
                    await self.publish_event(outcome)
                except Exception as exc:
                    retry_count = int(item.get("x_retry_count", 0)) + 1
                    batch_id = str(item.get("batch_id", "unknown"))
                    source = str(item.get("source", "unknown"))
                    if retry_count < self.settings.max_batch_retries:
                        self.db.update_batch_status(
                            batch_id,
                            "retrying",
                            retries=retry_count,
                            error_message=str(exc),
                        )
                        BATCHES_PROCESSED.labels(source=source, status="retrying").inc()
                        await asyncio.sleep(0.22)
                        await self.enqueue_batch(item, retry_count=retry_count)
                    else:
                        self.db.update_batch_status(
                            batch_id,
                            "dead_letter",
                            retries=retry_count,
                            error_message=str(exc),
                        )
                        BATCHES_PROCESSED.labels(source=source, status="dead_letter").inc()
                        DEAD_LETTER_BATCHES.inc()
                        self.dlq.append({**item, "retries": retry_count, "error": str(exc)})
                        await self.publish_event(
                            {
                                "type": "batch_dead_letter",
                                "worker_id": worker_id,
                                "batch_id": batch_id,
                                "source": source,
                                "retries": retry_count,
                                "error": str(exc),
                                "dlq_depth": len(self.dlq),
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            }
                        )
                finally:
                    self.active_workers[worker_id] = "idle"
                    self.queue.task_done()
        except asyncio.CancelledError:
            self.active_workers.pop(worker_id, None)

    def status_snapshot(self) -> dict[str, Any]:
        return {
            "mode": "local",
            "is_fallback": True,
            "uses_rabbitmq": False,
            "uses_redis": False,
            "staging_persistent": True,
            "workers_up": len(self.active_workers),
            "workers_target": self.desired_workers,
            "workers": [
                {"id": wid, "state": state}
                for wid, state in sorted(self.active_workers.items())
            ],
            "queue_depth": self.queue.qsize(),
            "dlq_depth": len(self.dlq),
            "recent_events": self.recent_events[:20],
        }
