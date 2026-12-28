"""Cron ingestor for Cricket Live Hub.

Responsibilities (Proposal Section 3 & 5):
1. Check `api_budget` daily counter; stop calling CricketData API at 100 hits/day.
2. Call CricketData API & SportScore API (or replay recorded inbox files when configured/offline).
3. Scan CSV inbox folder for past match results and replayable files.
4. Preserve provider match data in `staging` and record it in `batches`; never persist echoed API credentials.
5. Publish one message per batch to RabbitMQ (`batches.raw`) and exit.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from shared.config import Settings, get_settings
from shared.db import DatabaseClient
from shared.messaging import publish_batch_message, publish_batch_messages

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("pika").setLevel(logging.WARNING)
logger = logging.getLogger("cricket_hub.ingestor")


def _stage_raw_bytes(
    db: DatabaseClient,
    settings: Settings,
    *,
    source: str,
    raw_bytes: bytes,
    extension: str,
    batch_id: str | None = None,
    publish: bool = True,
) -> dict[str, Any]:
    """Save verbatim raw bytes into staging and enqueue one message per batch."""
    settings.staging_dir.mkdir(parents=True, exist_ok=True)
    bid = (
        batch_id
        or f"{source}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    )
    staged_file = settings.staging_dir / f"{bid}.{extension}"
    staged_file.write_bytes(raw_bytes)

    db.record_batch_staged(batch_id=bid, source=source, file_path=str(staged_file))
    should_publish_rmq = publish and settings.runtime_mode == "distributed"
    if should_publish_rmq:
        # Mark queued before publishing so a fast worker cannot have 'completed' overwritten.
        db.update_batch_status(bid, "queued")
        try:
            publish_batch_message(
                {
                    "batch_id": bid,
                    "source": source,
                    "file_path": str(staged_file),
                    "staged_at": datetime.now(timezone.utc).isoformat(),
                },
                settings=settings,
            )
        except Exception:
            db.update_batch_status(bid, "staged")
            raise

    logger.info("Staged batch %s from source=%s -> %s", bid, source, staged_file)
    return {
        "batch_id": bid,
        "source": source,
        "file_path": str(staged_file),
        "status": "queued" if should_publish_rmq else "staged",
    }


def _external_api_failure_reason(exc: Exception) -> str:
    """Return a useful provider error category without logging URLs or response bodies."""
    response = getattr(exc, "response", None)
    status_code = getattr(response, "status_code", None)
    if status_code in (401, 403):
        return "provider rejected credentials"
    if status_code == 429:
        return "provider rate limit or quota exhausted"
    if isinstance(exc, httpx.TimeoutException):
        return "request timed out"
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {status_code}"
    if isinstance(exc, httpx.HTTPError):
        return "network request failed"
    if isinstance(exc, json.JSONDecodeError):
        return "malformed JSON response"
    if isinstance(exc, RuntimeError):
        return str(exc)
    if isinstance(exc, ValueError):
        return "malformed response"
    return type(exc).__name__


def collect_cricketdata(
    db: DatabaseClient, settings: Settings, *, publish: bool = True
) -> list[dict[str, Any]]:
    """Call CricketData within its configured daily budget, otherwise replay a recorded sample."""
    staged: list[dict[str, Any]] = []
    raw_content: bytes | None = None
    if settings.enable_live_external_apis and settings.cricketdata_api_key:
        allowed, hits = db.try_consume_api_budget()
        if not allowed:
            logger.warning(
                "CricketData daily budget exhausted (%s/%s hits). Using recorded fallback.",
                hits,
                settings.cricketdata_daily_limit,
            )
        else:
            try:
                resp = httpx.get(
                    settings.cricketdata_api_url,
                    params={"apikey": settings.cricketdata_api_key, "offset": 0},
                    timeout=12.0,
                )
                resp.raise_for_status()
                payload = resp.json()
                if not isinstance(payload, dict):
                    raise ValueError("CricketData response must be an object")
                if isinstance(payload.get("info"), dict):
                    provider_hits = payload["info"].get("hitsToday")
                    if type(provider_hits) is int and provider_hits > hits:
                        hits = db.sync_api_budget(provider_hits)
                if str(payload.get("status", "")).lower() == "failure":
                    provider_reason = str(payload.get("reason") or "").lower()
                    if any(
                        term in provider_reason
                        for term in ("key", "auth", "credential", "unauthor")
                    ):
                        raise RuntimeError("provider rejected credentials")
                    if any(
                        term in provider_reason
                        for term in ("quota", "limit", "hit", "block")
                    ):
                        raise RuntimeError("provider rate limit or quota exhausted")
                    raise RuntimeError("provider reported an API failure")
                if not isinstance(payload.get("data"), list):
                    raise ValueError("CricketData response must contain a data list")
                # CricketData echoes the query credential in its response envelope.
                payload.pop("apikey", None)
                raw_content = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            except (
                httpx.HTTPError,
                json.JSONDecodeError,
                RuntimeError,
                ValueError,
            ) as exc:
                logger.warning(
                    "CricketData request failed (%s). Using recorded fallback if available.",
                    _external_api_failure_reason(exc),
                )
            else:
                logger.info(
                    "CricketData API call succeeded (%s/%s daily hits)",
                    hits,
                    settings.cricketdata_daily_limit,
                )
        if raw_content is not None:
            staged.append(
                _stage_raw_bytes(
                    db,
                    settings,
                    source="cricketdata",
                    raw_bytes=raw_content,
                    extension="json",
                    publish=publish,
                )
            )
            return staged
    elif settings.enable_live_external_apis:
        logger.warning(
            "CricketData API key is not configured. Using recorded fallback."
        )

    recorded = settings.inbox_dir / "recorded" / "cricketdata_live_sample.json"
    if recorded.exists():
        # A recorded replay does not spend API budget.
        staged.append(
            _stage_raw_bytes(
                db,
                settings,
                source="cricketdata_recorded",
                raw_bytes=recorded.read_bytes(),
                extension="json",
                publish=publish,
            )
        )
    return staged


def collect_sportscore(
    db: DatabaseClient, settings: Settings, *, publish: bool = True
) -> list[dict[str, Any]]:
    """Fetch public SportScore API (no key required) or replay recorded sample."""
    staged: list[dict[str, Any]] = []
    if settings.enable_live_external_apis:
        try:
            resp = httpx.get(settings.sportscore_api_url, timeout=12.0)
            resp.raise_for_status()
            payload = resp.json()
            if (
                not isinstance(payload, dict)
                or not isinstance(payload.get("matches"), list)
                or (
                    payload["matches"]
                    and not any(isinstance(row, dict) for row in payload["matches"])
                )
            ):
                raise ValueError("SportScore response must contain a matches list")
        except (httpx.HTTPError, json.JSONDecodeError, ValueError) as exc:
            logger.warning(
                "SportScore request failed (%s). Using recorded fallback if available.",
                _external_api_failure_reason(exc),
            )
        else:
            staged.append(
                _stage_raw_bytes(
                    db,
                    settings,
                    source="sportscore",
                    raw_bytes=resp.content,
                    extension="json",
                    publish=publish,
                )
            )
            return staged

    recorded = settings.inbox_dir / "recorded" / "sportscore_live_sample.json"
    if recorded.exists():
        staged.append(
            _stage_raw_bytes(
                db,
                settings,
                source="sportscore_recorded",
                raw_bytes=recorded.read_bytes(),
                extension="json",
                publish=publish,
            )
        )
    return staged


def scan_inbox_folder(
    db: DatabaseClient,
    settings: Settings,
    *,
    publish: bool = True,
    archive_processed: bool = True,
) -> list[dict[str, Any]]:
    """Scan CSV inbox folder for new CSV or JSON files and stage them verbatim."""
    staged: list[dict[str, Any]] = []
    if not settings.inbox_dir.exists():
        settings.inbox_dir.mkdir(parents=True, exist_ok=True)
    processed_dir = settings.inbox_dir / "processed"
    if archive_processed:
        processed_dir.mkdir(parents=True, exist_ok=True)

    for file_path in sorted(settings.inbox_dir.iterdir()):
        if not file_path.is_file():
            continue
        ext = file_path.suffix.lower().lstrip(".")
        if ext not in {"csv", "json"}:
            continue

        raw_bytes = file_path.read_bytes()
        content_hash = hashlib.sha1(raw_bytes).hexdigest()[:8]
        source = "csv_inbox" if ext == "csv" else _detect_json_source(raw_bytes)
        batch_id = f"{source}-{file_path.stem}-{content_hash}"

        existing = db.get_batch(batch_id)
        if existing:
            if archive_processed:
                shutil.move(str(file_path), str(processed_dir / file_path.name))
            continue

        staged.append(
            _stage_raw_bytes(
                db,
                settings,
                source=source,
                raw_bytes=raw_bytes,
                extension=ext,
                batch_id=batch_id,
                publish=publish,
            )
        )
        if archive_processed:
            shutil.move(str(file_path), str(processed_dir / file_path.name))

    return staged


def _detect_json_source(raw_bytes: bytes) -> str:
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(parsed, dict) and "data" in parsed:
            return "cricketdata"
        if isinstance(parsed, dict) and ("matches" in parsed or "home" in parsed):
            return "sportscore"
    except Exception as exc:
        logger.debug(
            "Could not auto-detect JSON source; falling back to recorded_json: %s", exc
        )
    return "recorded_json"


def run_ingest_cycle(
    settings: Settings | None = None,
    *,
    include_apis: bool = True,
    include_inbox: bool = True,
    archive_inbox: bool = False,
    publish: bool = True,
) -> list[dict[str, Any]]:
    """Run one collect-stage-publish cycle and return staged batch descriptors."""
    cfg = settings or get_settings()
    db = DatabaseClient(cfg)
    db.ensure_schema()

    results: list[dict[str, Any]] = []
    if include_apis:
        results.extend(collect_cricketdata(db, cfg, publish=publish))
        results.extend(collect_sportscore(db, cfg, publish=publish))
    if include_inbox:
        results.extend(
            scan_inbox_folder(db, cfg, publish=publish, archive_processed=archive_inbox)
        )
    logger.info("Ingest cycle finished. Batches staged: %s", len(results))
    return results


def stage_demo_sequence(
    settings: Settings | None = None,
    *,
    limit: int = 8,
    publish: bool = True,
) -> list[dict[str, Any]]:
    """Stage up to `limit` recorded batches from `data/inbox/demo_sequence` for scaling demos."""
    cfg = settings or get_settings()
    db = DatabaseClient(cfg)
    db.ensure_schema()
    seq_dir = cfg.inbox_dir / "demo_sequence"
    if not seq_dir.exists():
        return []

    staged: list[dict[str, Any]] = []
    messages: list[dict[str, Any]] = []
    files = sorted(
        p for p in seq_dir.iterdir() if p.is_file() and p.suffix.lower() == ".json"
    )
    should_publish_rmq = publish and cfg.runtime_mode == "distributed"
    cfg.staging_dir.mkdir(parents=True, exist_ok=True)
    for idx in range(limit):
        file_path = files[idx % len(files)]
        raw_bytes = file_path.read_bytes()
        base_source = _detect_json_source(raw_bytes)
        source = base_source if base_source.endswith("_demo") else f"{base_source}_demo"
        bid = f"{source}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
        staged_file = cfg.staging_dir / f"{bid}.json"
        staged_file.write_bytes(raw_bytes)
        db.record_batch_staged(batch_id=bid, source=source, file_path=str(staged_file))
        msg = {
            "batch_id": bid,
            "source": source,
            "file_path": str(staged_file),
            "staged_at": datetime.now(timezone.utc).isoformat(),
        }
        messages.append(msg)
        staged.append(
            {
                "batch_id": bid,
                "source": source,
                "file_path": str(staged_file),
                "status": "queued" if should_publish_rmq else "staged",
            }
        )
    if should_publish_rmq and messages:
        for item in staged:
            db.update_batch_status(item["batch_id"], "queued")
        try:
            publish_batch_messages(messages, settings=cfg)
        except Exception:
            for item in staged:
                db.update_batch_status(item["batch_id"], "staged")
            raise
    return staged


def main() -> int:
    parser = argparse.ArgumentParser(description="Cricket Live Hub Cron Ingestor")
    parser.add_argument(
        "--mode",
        choices=["all", "inbox", "demo-burst", "replay-file"],
        default="all",
        help="Ingestion mode to execute",
    )
    parser.add_argument(
        "--count", type=int, default=8, help="Number of batches for demo-burst"
    )
    parser.add_argument(
        "--file", type=str, default="", help="Path to raw file for replay-file"
    )
    parser.add_argument(
        "--archive-inbox",
        action="store_true",
        help="Move processed inbox files to inbox/processed",
    )
    args = parser.parse_args()

    cfg = get_settings()
    if args.mode == "all":
        run_ingest_cycle(
            cfg, include_apis=True, include_inbox=True, archive_inbox=args.archive_inbox
        )
    elif args.mode == "inbox":
        run_ingest_cycle(
            cfg,
            include_apis=False,
            include_inbox=True,
            archive_inbox=args.archive_inbox,
        )
    elif args.mode == "demo-burst":
        stage_demo_sequence(cfg, limit=args.count)
    elif args.mode == "replay-file":
        if not args.file:
            logger.error("--file is required when --mode=replay-file")
            return 1
        p = Path(args.file)
        db = DatabaseClient(cfg)
        db.ensure_schema()
        raw = p.read_bytes()
        ext = p.suffix.lstrip(".") or "json"
        source = "csv_inbox" if ext == "csv" else _detect_json_source(raw)
        _stage_raw_bytes(
            db, cfg, source=source, raw_bytes=raw, extension=ext, publish=True
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
