"""FastAPI + WebSocket + Serverless gateway for Cricket Live Hub.

Supports three runtime modes:
- `distributed`: Docker Compose (RabbitMQ + 4 Workers + Redis Pub/Sub + Supabase PostgreSQL)
- `local`: Single-process local sandbox with async 4-worker pool and SQLite
- `serverless`: Vercel Python Serverless Function with Supabase PostgreSQL (or /tmp SQLite fallback)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pika
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from ingestor.run_once import _stage_raw_bytes, run_ingest_cycle, stage_demo_sequence
from server.local_runtime import LocalPipelineRuntime
from shared.config import ROOT_DIR, Settings, get_settings
from shared.db import DatabaseClient
from shared.messaging import publish_batch_message
from worker.main import BATCHES_PROCESSED, DEAD_LETTER_BATCHES, process_batch_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("pika").setLevel(logging.WARNING)
logger = logging.getLogger("cricket_hub.api")

API_REQUESTS = Counter(
    "cricket_hub_api_requests_total",
    "Total HTTP requests handled by FastAPI",
    ["method", "endpoint", "status"],
)
API_REQUEST_LATENCY = Histogram(
    "cricket_hub_api_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
API_BUDGET_USED = Gauge(
    "cricket_hub_api_budget_used", "Daily CricketData API calls consumed"
)
MATCHES_LIVE = Gauge("cricket_hub_matches_live", "Number of active live matches")
MATCHES_STALLED = Gauge(
    "cricket_hub_matches_stalled",
    "Number of matches flagged as stalled (status=stalled or stale live)",
)
WS_CONNECTIONS = Gauge(
    "cricket_hub_ws_connections", "Active browser WebSocket connections"
)
QUEUE_DEPTH_GAUGE = Gauge(
    "cricket_hub_queue_depth", "Messages waiting in batches.raw queue"
)
DLQ_DEPTH_GAUGE = Gauge(
    "cricket_hub_dlq_depth", "Messages currently in batches.dlq"
)
BATCHES_STATUS_GAUGE = Gauge(
    "cricket_hub_batches_by_status", "Batch count per pipeline status", ["status"]
)


class ConnectionManager:
    """Maintains one WebSocket per connected browser tab."""

    def __init__(self) -> None:
        self.active: set[WebSocket] = set()

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)
        WS_CONNECTIONS.set(len(self.active))

    async def broadcast(self, message: dict[str, Any]) -> None:
        dead: list[WebSocket] = []
        payload = json.dumps(message)
        for ws in list(self.active):
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


settings: Settings = get_settings()
db: DatabaseClient = DatabaseClient(settings)
ws_manager = ConnectionManager()
local_runtime: LocalPipelineRuntime | None = None
recent_events: list[dict[str, Any]] = []
demo_step_cursor: int = 0
_schema_ready: bool = False


def _ensure_ready_sync() -> None:
    global _schema_ready
    if not _schema_ready:
        db.ensure_schema()
        _schema_ready = True
    if settings.runtime_mode == "serverless" and not db.list_batches(limit=1):
        staged = run_ingest_cycle(
            settings,
            include_apis=True,
            include_inbox=True,
            archive_inbox=False,
            publish=False,
        )
        for item in staged:
            _process_batch_inline(item)


def _process_batch_inline(item: dict[str, Any]) -> dict[str, Any]:
    """Process a batch synchronously (used in serverless mode on Vercel)."""
    batch_id = str(item["batch_id"])
    source = str(item.get("source", "unknown"))
    last_exc: Exception | None = None

    for attempt in range(1, settings.max_batch_retries + 1):
        try:
            outcome = process_batch_payload(db, settings, item, publish_event=False)
            outcome["worker_id"] = "serverless-inline"
            outcome["is_fallback"] = True
            recent_events.insert(0, outcome)
            del recent_events[40:]
            return outcome
        except Exception as exc:
            last_exc = exc
            if attempt < settings.max_batch_retries:
                db.update_batch_status(
                    batch_id,
                    "retrying",
                    retries=attempt,
                    error_message=str(exc),
                )
                BATCHES_PROCESSED.labels(source=source, status="retrying").inc()
            else:
                db.update_batch_status(
                    batch_id,
                    "dead_letter",
                    retries=attempt,
                    error_message=str(exc),
                )
                BATCHES_PROCESSED.labels(source=source, status="dead_letter").inc()
                DEAD_LETTER_BATCHES.inc()
                dlq_ev = {
                    "type": "batch_dead_letter",
                    "worker_id": "serverless-inline",
                    "is_fallback": True,
                    "batch_id": batch_id,
                    "source": source,
                    "retries": attempt,
                    "error": str(exc),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
                recent_events.insert(0, dlq_ev)
                del recent_events[40:]
                return dlq_ev
    raise RuntimeError(str(last_exc))


_rmq_cache: dict[str, Any] = {"ts": 0.0, "data": None}
_snapshot_cache: dict[str, Any] = {"ts": 0.0, "data": None}
_snapshot_dirty: asyncio.Event | None = None


def _query_rabbitmq_metrics() -> dict[str, Any]:
    if settings.runtime_mode == "serverless":
        counts = db.get_pipeline_stats().get("batch_counts", {})
        return {
            "mode": "serverless",
            "is_fallback": True,
            "uses_rabbitmq": False,
            "uses_redis": False,
            "staging_persistent": False,
            "workers_up": 0,
            "workers_target": 0,
            "workers": [{"id": "serverless-inline (not RabbitMQ)", "state": "inline"}],
            "queue_depth": counts.get("queued", 0),
            "dlq_depth": counts.get("dead_letter", 0),
            "recent_events": recent_events[:20],
        }

    if settings.runtime_mode == "local":
        if local_runtime is not None:
            return local_runtime.status_snapshot()
        return {
            "mode": "local",
            "workers_up": 0,
            "workers_target": 4,
            "workers": [],
            "queue_depth": 0,
            "dlq_depth": 0,
            "recent_events": recent_events[:20],
        }

    now_mono = time.monotonic()
    cached = _rmq_cache.get("data")
    if cached is not None and (now_mono - float(_rmq_cache.get("ts", 0.0))) < 2.5:
        return {**cached, "recent_events": recent_events[:20]}

    queue_depth = 0
    dlq_depth = 0
    consumers = 0
    workers: list[dict[str, Any]] = []
    try:
        params = pika.URLParameters(settings.rabbitmq_url)
        params.socket_timeout = 2
        params.blocked_connection_timeout = 2
        params.connection_attempts = 1
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
        q_raw = ch.queue_declare(queue=settings.rabbitmq_queue, passive=True)
        queue_depth = int(q_raw.method.message_count)
        consumers = int(q_raw.method.consumer_count)
        q_dlq = ch.queue_declare(queue=settings.rabbitmq_dlq, passive=True)
        dlq_depth = int(q_dlq.method.message_count)
        conn.close()
    except Exception as exc:
        logger.warning("RabbitMQ status check failed: %s", exc)

    # Enrich with real worker replica instances from Prometheus when available.
    try:
        prom_url = os.getenv("PROMETHEUS_URL", "http://prometheus:9090").rstrip("/")
        resp = httpx.get(
            f"{prom_url}/api/v1/query",
            params={"query": 'up{job="cricket-workers"}'},
            timeout=1.5,
        )
        if resp.status_code == 200:
            res_items = resp.json().get("data", {}).get("result", [])
            for item in res_items:
                instance = str(item.get("metric", {}).get("instance", "worker"))
                val = item.get("value", [0, "0"])[1]
                workers.append(
                    {
                        "id": instance,
                        "state": "up" if str(val) == "1" else "down",
                    }
                )
            workers.sort(key=lambda w: w["id"])
    except Exception as exc:
        logger.warning("Prometheus worker status query failed: %s", exc)

    if not workers:
        workers = [
            {"id": f"worker-{i}", "state": "connected" if i <= consumers else "offline"}
            for i in range(1, max(4, consumers) + 1)
        ]

    payload = {
        "mode": "distributed",
        "is_fallback": False,
        "uses_rabbitmq": True,
        "uses_redis": True,
        "staging_persistent": True,
        "workers_up": consumers,
        "workers_target": 4,
        "workers": workers,
        "queue_depth": queue_depth,
        "dlq_depth": dlq_depth,
        "recent_events": recent_events[:20],
    }
    _rmq_cache["ts"] = now_mono
    _rmq_cache["data"] = payload
    return payload


def _refresh_prometheus_gauges(snapshot: dict[str, Any]) -> None:
    budget = snapshot["budget"]
    API_BUDGET_USED.set(budget["cricketdata_hits"])
    matches = snapshot["matches"]
    MATCHES_LIVE.set(sum(1 for m in matches if m["status"] == "live"))
    MATCHES_STALLED.set(sum(1 for m in matches if m.get("is_stalled")))
    pipeline = snapshot["pipeline"]
    QUEUE_DEPTH_GAUGE.set(pipeline.get("queue_depth", 0))
    DLQ_DEPTH_GAUGE.set(pipeline.get("dlq_depth", 0))
    counts = snapshot["stats"].get("batch_counts", {})
    for st in ("staged", "queued", "processing", "retrying", "completed", "dead_letter"):
        BATCHES_STATUS_GAUGE.labels(status=st).set(counts.get(st, 0))


def _invalidate_rmq_cache() -> None:
    _rmq_cache["ts"] = 0.0


def build_full_snapshot() -> dict[str, Any]:
    _ensure_ready_sync()
    bundle = db.get_snapshot_data(batch_limit=40)
    matches = bundle["matches"]
    batches = bundle["batches"]
    stats = bundle["stats"]
    pipeline = _query_rabbitmq_metrics()
    results = [
        {
            "match_id": m["match_id"],
            "date": str(m.get("last_updated", ""))[:10],
            "team_a": m["team_a"],
            "team_b": m["team_b"],
            "venue": m["venue"],
            "winner": m.get("winner") or m.get("status", ""),
            "source_attribution": m.get("source_attribution") or "",
        }
        for m in matches
        if m.get("status") == "completed"
    ]
    snapshot = {
        "type": "snapshot",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "runtime_mode": settings.runtime_mode,
        "database_backend": "sqlite" if db.is_sqlite else "supabase_postgres",
        "matches": matches,
        "results": results,
        "batches": batches,
        "budget": stats["api_budget"],
        "stats": stats,
        "pipeline": pipeline,
        "recent_events": pipeline.get("recent_events", recent_events[:20]),
        "attribution": "Powered by CricketData API, SportScore API (public feed), and historical CSV archive",
    }
    _refresh_prometheus_gauges(snapshot)
    _snapshot_cache["ts"] = time.monotonic()
    _snapshot_cache["data"] = snapshot
    return snapshot


async def _metrics_refresher_loop() -> None:
    """Keep Prometheus gauges fresh in the background so /metrics stays fast."""
    global _snapshot_dirty
    while True:
        try:
            await asyncio.to_thread(build_full_snapshot)
            if _snapshot_dirty is not None:
                try:
                    await asyncio.wait_for(_snapshot_dirty.wait(), timeout=15.0)
                    _snapshot_dirty.clear()
                    await asyncio.sleep(0.35)
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(15.0)
            if _snapshot_cache.get("data") is not None and ws_manager.active:
                await ws_manager.broadcast(
                    {
                        "type": "snapshot",
                        **_snapshot_cache["data"],
                    }
                )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Background snapshot/metrics refresh error: %s", exc)
            await asyncio.sleep(5.0)


async def _redis_listener_loop() -> None:
    """Subscribe to Redis pub/sub and push live updates over WebSockets without blocking."""
    while True:
        client = None
        pubsub = None
        try:
            client = aioredis.from_url(settings.redis_url, decode_responses=True)
            pubsub = client.pubsub()
            await pubsub.subscribe(settings.redis_channel)
            logger.info("Subscribed to Redis pub/sub channel %s", settings.redis_channel)
            async for msg in pubsub.listen():
                if msg.get("type") != "message":
                    continue
                try:
                    event = json.loads(msg["data"])
                except Exception as exc:
                    logger.warning("Ignoring malformed Redis pub/sub event: %s", exc)
                    continue
                recent_events.insert(0, event)
                del recent_events[40:]
                _invalidate_rmq_cache()
                cached_snap = _snapshot_cache.get("data")
                if cached_snap is not None:
                    enriched_snap = {**cached_snap, "recent_events": recent_events[:20]}
                    await ws_manager.broadcast(
                        {"type": "event", "event": event, "snapshot": enriched_snap}
                    )
                else:
                    await ws_manager.broadcast({"type": "event", "event": event})
                if _snapshot_dirty is not None:
                    _snapshot_dirty.set()
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Redis pub/sub listener error: %s; reconnecting...", exc)
            await asyncio.sleep(2.0)
        finally:
            if pubsub is not None:
                await pubsub.close()
            if client is not None:
                await client.close()


async def _local_event_listener_loop() -> None:
    """Bridge local in-process runtime events to browser WebSockets."""
    assert local_runtime is not None
    q = local_runtime.subscribe()
    try:
        while True:
            event = await q.get()
            snapshot = await asyncio.to_thread(build_full_snapshot)
            await ws_manager.broadcast({"type": "event", "event": event, "snapshot": snapshot})
    except asyncio.CancelledError:
        pass
    finally:
        local_runtime.unsubscribe(q)


async def _stalled_monitor_loop() -> None:
    """Detect newly stalled matches server-side and push alerts over WebSocket."""
    known_stalled: set[str] = set()
    while True:
        try:
            await asyncio.sleep(15.0)
            snapshot = await asyncio.to_thread(build_full_snapshot)
            current_stalled = {
                m["match_id"] for m in snapshot["matches"] if m.get("is_stalled")
            }
            if current_stalled != known_stalled:
                newly_stalled = sorted(current_stalled - known_stalled)
                known_stalled = current_stalled
                if newly_stalled and ws_manager.active:
                    await ws_manager.broadcast(
                        {
                            "type": "event",
                            "event": {
                                "type": "stalled_alert",
                                "match_ids": newly_stalled,
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            },
                            "snapshot": snapshot,
                        }
                    )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Stalled monitor tick error: %s", exc)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global local_runtime, _schema_ready, _snapshot_dirty
    db.ensure_schema()
    _schema_ready = True
    _snapshot_dirty = asyncio.Event()

    if settings.runtime_mode == "serverless":
        await asyncio.to_thread(_ensure_ready_sync)
        yield
        return

    bg_tasks: list[asyncio.Task[Any]] = []
    if settings.runtime_mode == "local":
        local_runtime = LocalPipelineRuntime(settings, db)
        await local_runtime.start()
        bg_tasks.append(asyncio.create_task(_local_event_listener_loop()))
        if not db.list_batches(limit=1):
            staged = await asyncio.to_thread(
                run_ingest_cycle,
                settings,
                include_apis=True,
                include_inbox=True,
                archive_inbox=False,
                publish=False,
            )
            for item in staged:
                await local_runtime.enqueue_batch(item)
    else:
        bg_tasks.append(asyncio.create_task(_redis_listener_loop()))

    bg_tasks.append(asyncio.create_task(_metrics_refresher_loop()))
    bg_tasks.append(asyncio.create_task(_stalled_monitor_loop()))
    try:
        yield
    finally:
        for task in bg_tasks:
            task.cancel()
        await asyncio.gather(*bg_tasks, return_exceptions=True)
        if local_runtime is not None:
            await local_runtime.stop()
            local_runtime = None


app = FastAPI(
    title="Cricket Live Hub API",
    version="1.1.0",
    description="Live Data Pipeline, WebSocket Broadcast & Observability API",
    lifespan=lifespan,
)

def _parse_cors_origins() -> list[str]:
    raw = os.getenv("CORS_ORIGINS", "").strip()
    if not raw or raw == "*":
        return ["*"]
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_cors_origins(),
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


@app.middleware("http")
async def record_http_metrics(request: Request, call_next):
    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        endpoint = getattr(route, "path", None) or "unmatched"
        duration = time.perf_counter() - started
        API_REQUESTS.labels(
            method=request.method,
            endpoint=endpoint,
            status=str(status_code),
        ).inc()
        API_REQUEST_LATENCY.labels(
            method=request.method,
            endpoint=endpoint,
        ).observe(duration)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "runtime_mode": settings.runtime_mode,
        "database_backend": "sqlite" if db.is_sqlite else "supabase_postgres",
        "ws_clients": len(ws_manager.active),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/config")
async def get_runtime_config() -> dict[str, Any]:
    return {
        "runtime_mode": settings.runtime_mode,
        "supports_websocket": settings.runtime_mode != "serverless",
        "uses_rabbitmq": settings.runtime_mode == "distributed",
        "uses_redis": settings.runtime_mode == "distributed",
        "staging_persistent": settings.runtime_mode != "serverless",
        "is_fallback": settings.runtime_mode != "distributed",
        "database_backend": "sqlite" if db.is_sqlite else "supabase_postgres",
        "backend_url": os.getenv("BACKEND_API_URL", "").strip().rstrip("/"),
        "is_vercel": bool(os.getenv("VERCEL") or os.getenv("VERCEL_ENV")),
    }


@app.get("/metrics")
async def prometheus_metrics() -> PlainTextResponse:
    if settings.runtime_mode == "serverless" or _snapshot_cache.get("data") is None:
        await asyncio.to_thread(build_full_snapshot)
    WS_CONNECTIONS.set(len(ws_manager.active))
    return PlainTextResponse(
        content=generate_latest().decode("utf-8"),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.get("/api/snapshot")
async def get_snapshot() -> dict[str, Any]:
    return await asyncio.to_thread(build_full_snapshot)


@app.get("/api/matches")
async def get_matches() -> list[dict[str, Any]]:
    await asyncio.to_thread(_ensure_ready_sync)
    return await asyncio.to_thread(db.list_matches_with_latest_scores)


@app.get("/api/matches/{match_id}/history")
async def get_match_history(match_id: str) -> list[dict[str, Any]]:
    await asyncio.to_thread(_ensure_ready_sync)
    return await asyncio.to_thread(db.get_match_history, match_id)


@app.get("/api/batches")
async def get_batches() -> list[dict[str, Any]]:
    await asyncio.to_thread(_ensure_ready_sync)
    return await asyncio.to_thread(db.list_batches, 60)


@app.get("/api/budget")
async def get_budget() -> dict[str, Any]:
    await asyncio.to_thread(_ensure_ready_sync)
    return await asyncio.to_thread(db.get_api_budget)


async def _dispatch_staged(staged_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if settings.runtime_mode == "serverless":
        outcomes: list[dict[str, Any]] = []
        for item in staged_items:
            outcomes.append(await asyncio.to_thread(_process_batch_inline, item))
        return outcomes
    if local_runtime is not None:
        for item in staged_items:
            await local_runtime.enqueue_batch(item)
    return []


def _resolve_replay_file(batch: dict[str, Any], *, allow_fallback: bool = True) -> Path | None:
    raw_path = str(batch["file_path"])
    candidate = Path(raw_path)
    if candidate.exists():
        return candidate
    # Cross-OS fallback: batches staged on Windows store backslashes (e.g. data\staging\file.json).
    normalized_name = Path(raw_path.replace("\\", "/")).name
    if normalized_name:
        in_staging = settings.staging_dir / normalized_name
        if in_staging.exists():
            return in_staging
    if not allow_fallback:
        return None
    source = str(batch.get("source", ""))
    if source.startswith("csv"):
        p = settings.inbox_dir / "past_results.csv"
        return p if p.exists() else None
    if source.startswith("sportscore"):
        p = settings.inbox_dir / "recorded" / "sportscore_live_sample.json"
        return p if p.exists() else None
    p = settings.inbox_dir / "recorded" / "cricketdata_live_sample.json"
    return p if p.exists() else None


@app.post("/api/demo/ingest")
async def trigger_ingest() -> dict[str, Any]:
    publish_rmq = settings.runtime_mode == "distributed"
    staged = await asyncio.to_thread(
        run_ingest_cycle,
        settings,
        include_apis=True,
        include_inbox=True,
        archive_inbox=False,
        publish=publish_rmq,
    )
    outcomes = await _dispatch_staged(staged)
    _invalidate_rmq_cache()
    snapshot = await asyncio.to_thread(build_full_snapshot)
    return {
        "staged_count": len(staged),
        "batches": staged,
        "outcomes": outcomes,
        "snapshot": snapshot,
    }


@app.post("/api/demo/next-ball")
async def trigger_next_ball() -> dict[str, Any]:
    global demo_step_cursor
    seq_dir = settings.inbox_dir / "demo_sequence"
    files = sorted(p for p in seq_dir.iterdir() if p.is_file() and p.suffix == ".json")
    if not files:
        raise HTTPException(status_code=404, detail="No demo_sequence files available")

    target = files[demo_step_cursor % len(files)]
    demo_step_cursor += 1
    raw_bytes = target.read_bytes()
    item = await asyncio.to_thread(
        _stage_raw_bytes,
        db,
        settings,
        source="cricketdata_demo",
        raw_bytes=raw_bytes,
        extension="json",
        publish=(settings.runtime_mode == "distributed"),
    )
    outcomes = await _dispatch_staged([item])
    snapshot = await asyncio.to_thread(build_full_snapshot)
    return {
        "step": demo_step_cursor,
        "file": target.name,
        "batch": item,
        "outcomes": outcomes,
        "snapshot": snapshot,
    }


@app.post("/api/demo/burst")
async def trigger_burst(count: int = 8) -> dict[str, Any]:
    count = max(1, min(count, 16))
    staged = await asyncio.to_thread(
        stage_demo_sequence,
        settings,
        limit=count,
        publish=(settings.runtime_mode == "distributed"),
    )
    outcomes = await _dispatch_staged(staged)
    _invalidate_rmq_cache()
    snapshot = await asyncio.to_thread(build_full_snapshot)
    return {
        "burst_count": len(staged),
        "batches": staged,
        "outcomes": outcomes,
        "snapshot": snapshot,
    }


@app.post("/api/demo/replay/{batch_id}")
async def replay_batch(batch_id: str) -> dict[str, Any]:
    batch = await asyncio.to_thread(db.get_batch, batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail=f"Batch {batch_id} not found")

    allow_fallback = settings.runtime_mode == "serverless"
    resolved_path = _resolve_replay_file(batch, allow_fallback=allow_fallback)
    if resolved_path is None:
        raise HTTPException(
            status_code=404,
            detail=f"Persistent staged raw file missing for batch {batch_id}.",
        )
    file_path_str = str(resolved_path)
    msg = {
        "batch_id": batch["batch_id"],
        "source": batch["source"],
        "file_path": file_path_str,
        "replayed_at": datetime.now(timezone.utc).isoformat(),
    }
    if settings.runtime_mode == "serverless":
        outcomes = await _dispatch_staged([msg])
        snapshot = await asyncio.to_thread(build_full_snapshot)
        return {
            "replayed": batch_id,
            "status": "completed",
            "outcomes": outcomes,
            "snapshot": snapshot,
        }
    if local_runtime is not None:
        await local_runtime.enqueue_batch(msg)
    else:
        prev_status = str(batch.get("status", "staged"))
        await asyncio.to_thread(db.update_batch_status, batch_id, "queued")
        try:
            await asyncio.to_thread(publish_batch_message, msg, settings)
        except Exception:
            await asyncio.to_thread(db.update_batch_status, batch_id, prev_status)
            raise
    snapshot = await asyncio.to_thread(build_full_snapshot)
    return {"replayed": batch_id, "status": "queued", "snapshot": snapshot}


@app.post("/api/demo/poison")
async def inject_poison_batch() -> dict[str, Any]:
    poison_payload = json.dumps(
        {
            "force_fail": True,
            "reason": "Simulated schema corruption to demonstrate 3-retry DLQ routing",
        }
    ).encode("utf-8")
    item = await asyncio.to_thread(
        _stage_raw_bytes,
        db,
        settings,
        source="cricketdata",
        raw_bytes=poison_payload,
        extension="json",
        publish=(settings.runtime_mode == "distributed"),
    )
    outcomes = await _dispatch_staged([item])
    _invalidate_rmq_cache()
    snapshot = await asyncio.to_thread(build_full_snapshot)
    return {"poison_batch": item, "outcomes": outcomes, "snapshot": snapshot}


@app.post("/api/demo/workers/scale")
async def scale_local_workers(count: int = 4) -> dict[str, Any]:
    if settings.runtime_mode == "serverless":
        snapshot = await asyncio.to_thread(build_full_snapshot)
        return {
            "mode": "serverless",
            "workers_up": 1,
            "message": "Running on Vercel Serverless Functions; worker scaling applies to Docker Compose (`docker compose up -d --scale worker=4`) or local_preview.py.",
            "snapshot": snapshot,
        }
    if local_runtime is None:
        return {
            "mode": "distributed",
            "message": f"Run `docker compose up -d --scale worker={count}` to scale Compose replicas.",
        }
    await local_runtime.scale_workers(count)
    snapshot = await asyncio.to_thread(build_full_snapshot)
    await ws_manager.broadcast(
        {
            "type": "event",
            "event": {
                "type": "worker_scale",
                "workers_up": count,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
            "snapshot": snapshot,
        }
    )
    return {"mode": "local", "workers_up": count, "snapshot": snapshot}


@app.websocket("/ws/scores")
async def websocket_scores(websocket: WebSocket) -> None:
    await websocket.accept()
    try:
        initial = await asyncio.to_thread(build_full_snapshot)
        await websocket.send_text(json.dumps(initial))
        ws_manager.active.add(websocket)
        WS_CONNECTIONS.set(len(ws_manager.active))
        while True:
            msg = await websocket.receive_text()
            if msg == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
            elif msg == "refresh":
                snap = await asyncio.to_thread(build_full_snapshot)
                await websocket.send_text(json.dumps(snap))
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)


FRONTEND_DIR = ROOT_DIR / "frontend"
if FRONTEND_DIR.exists() and not os.getenv("VERCEL"):
    @app.get("/{full_path:path}", include_in_schema=False)
    async def serve_spa(full_path: str) -> FileResponse:
        target = (FRONTEND_DIR / full_path).resolve()
        if full_path and target.is_relative_to(FRONTEND_DIR.resolve()) and target.is_file():
            return FileResponse(str(target))
        return FileResponse(str(FRONTEND_DIR / "index.html"))
