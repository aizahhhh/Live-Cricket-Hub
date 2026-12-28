"""Viva Demonstration Helper for Cricket Live Hub (Proposal Section 8).

Demonstrates the 5 required qualities against either Docker Compose (`--url http://localhost:8000`)
or local preview mode:
1. Scaling: Burst 8 batches and measure throughput across 1 vs 4 workers.
2. Fault Tolerance: Crash a worker (`docker exec livecrickethub-worker-4 python -c "import os, signal; os.kill(1, signal.SIGTERM)"`) or inject a poison batch; verify RabbitMQ requeues, restart recovers, and 3 failures route to `batches.dlq`.
3. Idempotency: Replay the exact same batch twice; verify DB `total_score_rows` stays identical.
4. Decoupling: Pause/stop workers while ingestor queues batches; resume workers to drain backlog.
5. Observability: Inspect live Prometheus metrics & Grafana alerts.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import httpx


def _get(url: str) -> dict:
    r = httpx.get(url, timeout=20.0)
    r.raise_for_status()
    return r.json()


def _post(url: str) -> dict:
    r = httpx.post(url, timeout=30.0)
    r.raise_for_status()
    return r.json()


def demo_idempotency(base_url: str) -> None:
    snap_before = _get(f"{base_url}/api/snapshot")
    batches = snap_before["batches"]
    if not batches:
        print("No batches yet; triggering initial ingest...")
        _post(f"{base_url}/api/demo/ingest")
        time.sleep(1.5)
        snap_before = _get(f"{base_url}/api/snapshot")
        batches = snap_before["batches"]

    target_batch = next(
        (
            b["batch_id"]
            for b in batches
            if str(b.get("source", "")).startswith("cricketdata") and b.get("records_inserted", 0) > 0
        ),
        batches[0]["batch_id"],
    )
    rows_before = snap_before["stats"]["total_score_rows"]
    print(f"[Idempotency] Replaying batch {target_batch} twice... initial score_updates rows = {rows_before}")
    _post(f"{base_url}/api/demo/replay/{target_batch}")
    time.sleep(1.0)
    _post(f"{base_url}/api/demo/replay/{target_batch}")
    time.sleep(1.5)
    snap_after = _get(f"{base_url}/api/snapshot")
    rows_after = snap_after["stats"]["total_score_rows"]
    print(f"[Idempotency] score_updates rows after 2 replays = {rows_after} (unchanged: {rows_before == rows_after})")


def demo_scaling(base_url: str, count: int = 8) -> None:
    print(f"[Scaling] Sending burst of {count} batches...")
    t0 = time.perf_counter()
    res = _post(f"{base_url}/api/demo/burst?count={count}")
    batch_ids = {b["batch_id"] for b in res["batches"]}
    while True:
        snap = _get(f"{base_url}/api/snapshot")
        done = {
            b["batch_id"]
            for b in snap["batches"]
            if b["batch_id"] in batch_ids and b["status"] == "completed"
        }
        if len(done) == len(batch_ids):
            break
        time.sleep(0.25)
    elapsed = time.perf_counter() - t0
    print(f"[Scaling] All {count} batches completed in {elapsed:.2f}s (workers_up={snap['pipeline']['workers_up']})")


def demo_decoupling(base_url: str) -> None:
    cfg = _get(f"{base_url}/api/config")
    if cfg.get("runtime_mode") == "distributed":
        print("[Decoupling] Distributed mode detected.")
        print("Pause Docker workers with `docker compose stop worker`, send a burst, then run `docker compose start worker`:")
        print(f"  Invoke-RestMethod -Method Post \"{base_url}/api/demo/burst?count=4\"")
        return
    print("[Decoupling] Scaling workers to 0 (pausing consumers)...")
    print(json.dumps(_post(f"{base_url}/api/demo/workers/scale?count=0"), indent=2))
    print("[Decoupling] Running ingestor while workers are down...")
    _post(f"{base_url}/api/demo/burst?count=4")
    time.sleep(0.8)
    snap = _get(f"{base_url}/api/snapshot")
    print(f"[Decoupling] Queue depth waiting in RabbitMQ/queue = {snap['pipeline']['queue_depth']}")
    print("[Decoupling] Restoring 4 workers to drain queued batches...")
    _post(f"{base_url}/api/demo/workers/scale?count=4")
    time.sleep(2.0)
    snap_after = _get(f"{base_url}/api/snapshot")
    print(f"[Decoupling] Queue depth after recovery = {snap_after['pipeline']['queue_depth']}")


def demo_dlq(base_url: str) -> None:
    print("[Fault Tolerance / DLQ] Injecting poison batch (fails 3x -> moves to batches.dlq)...")
    res = _post(f"{base_url}/api/demo/poison")
    bid = res["poison_batch"]["batch_id"]
    for _ in range(20):
        snap = _get(f"{base_url}/api/snapshot")
        match = next((b for b in snap["batches"] if b["batch_id"] == bid), None)
        if match and match["status"] == "dead_letter":
            print(f"[DLQ] Batch {bid} routed to batches.dlq after {match['retries']} retries!")
            return
        time.sleep(0.4)
    print("[DLQ] Poison batch still processing; inspect /api/batches")


def main() -> int:
    parser = argparse.ArgumentParser(description="Cricket Live Hub Viva Demo Runner")
    parser.add_argument("--url", default="http://localhost:8000", help="API base URL")
    parser.add_argument(
        "action",
        choices=["idempotency", "scaling", "decoupling", "dlq", "all"],
        help="Quality demonstration to run",
    )
    args = parser.parse_args()

    if args.action in ("idempotency", "all"):
        demo_idempotency(args.url)
    if args.action in ("scaling", "all"):
        demo_scaling(args.url)
    if args.action in ("decoupling", "all"):
        demo_decoupling(args.url)
    if args.action in ("dlq", "all"):
        demo_dlq(args.url)
    return 0


if __name__ == "__main__":
    sys.exit(main())
