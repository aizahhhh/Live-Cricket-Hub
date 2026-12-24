"""Comprehensive tests for transformations, idempotency, API budget, DLQ, WebSocket, and Vercel serverless mode."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from ingestor.run_once import _stage_raw_bytes, run_ingest_cycle
from shared.config import Settings
from shared.db import DatabaseClient
from shared.transformations import (
    compute_required_run_rate,
    compute_run_rate,
    normalize_team_name,
    overs_to_legal_balls,
    transform_raw_payload,
)
from worker.main import process_batch_payload


def _make_local_settings(tmp_path: Path, runtime_mode: str = "local") -> Settings:
    inbox = tmp_path / "inbox"
    recorded = inbox / "recorded"
    seq = inbox / "demo_sequence"
    staging = tmp_path / "staging"
    recorded.mkdir(parents=True, exist_ok=True)
    seq.mkdir(parents=True, exist_ok=True)
    staging.mkdir(parents=True, exist_ok=True)

    (inbox / "past_results.csv").write_text(
        "date,team_a,team_b,venue,winner\n2026-10-20,Pakistan,England,Lahore,Pakistan\n",
        encoding="utf-8",
    )
    (recorded / "cricketdata_live_sample.json").write_text(
        json.dumps(
            {
                "data": [
                    {
                        "id": "m-1",
                        "name": "Pakistan vs England",
                        "matchType": "T20",
                        "status": "Pakistan need 34 runs in 22 balls",
                        "venue": "Gaddafi Stadium, Lahore",
                        "dateTimeGMT": "2026-12-20T09:15:00Z",
                        "teams": [" PAK ", "eng"],
                        "targetRuns": 176,
                        "score": [
                            {"r": 175, "w": 6, "o": 20.0, "inning": "England Inning 1"},
                            {"r": 142, "w": 4, "o": 16.2, "inning": "Pakistan Inning 2"},
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    (recorded / "sportscore_live_sample.json").write_text(
        json.dumps(
            {
                "attribution": "Powered by SportScore API",
                "matches": [
                    {
                        "id": "m-2",
                        "home": "IND",
                        "away": "AUS",
                        "status": "live",
                        "venue": "MCG",
                        "runs": 110,
                        "wickets": 2,
                        "overs": 15.3,
                        "innings": 1,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (seq / "batch_01.json").write_text(
        json.dumps(
            {
                "data": [
                    {
                        "id": "m-1",
                        "name": "Pakistan vs England",
                        "matchType": "T20",
                        "status": "Pakistan need 25 runs in 18 balls",
                        "venue": "Gaddafi Stadium, Lahore",
                        "dateTimeGMT": "2026-12-20T09:17:00Z",
                        "teams": ["PAK", "ENG"],
                        "targetRuns": 176,
                        "score": [
                            {"r": 151, "w": 5, "o": 17.0, "inning": "Pakistan Inning 2", "wicket_flag": True}
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    return Settings(
        runtime_mode=runtime_mode,
        database_url="",
        local_db_path=tmp_path / f"{runtime_mode}.db",
        staging_dir=staging,
        inbox_dir=inbox,
        cricketdata_daily_limit=100,
    )


def test_overs_conversion_and_validation() -> None:
    assert overs_to_legal_balls(16.2) == 98
    assert overs_to_legal_balls("20.0") == 120
    assert overs_to_legal_balls(0.6) == 6
    with pytest.raises(ValueError):
        overs_to_legal_balls(16.7)
    with pytest.raises(ValueError):
        overs_to_legal_balls(-1.2)
    with pytest.raises(ValueError):
        overs_to_legal_balls("16.25")


def test_team_normalization_and_derived_rates() -> None:
    assert normalize_team_name("  pak  ") == "Pakistan"
    assert normalize_team_name("ENG") == "England"
    assert normalize_team_name("sa") == "South Africa"

    assert compute_run_rate(142, 98) == 8.69
    assert compute_required_run_rate(142, 98, 176, "T20", 2) == 9.27


def test_invalid_rows_rejected_and_duplicates_removed() -> None:
    payload = {
        "data": [
            {
                "id": "m-bad",
                "teams": ["PAK", "ENG"],
                "status": "live",
                "targetRuns": 180,
                "score": [
                    {"r": 142, "w": 4, "o": 16.2, "inning": "Inning 2"},
                    {"r": 142, "w": 4, "o": 16.2, "inning": "Inning 2"},
                    {"r": 150, "w": 11, "o": 17.0, "inning": "Inning 2"},
                    {"r": 155, "w": 5, "o": 17.8, "inning": "Inning 2"},
                ],
            }
        ]
    }
    res = transform_raw_payload("cricketdata", json.dumps(payload))
    assert len(res.score_updates) == 1
    assert res.score_updates[0].legal_balls == 98
    assert res.deduplicated_in_batch == 1
    assert len(res.rejected_rows) == 2


def test_csv_transformation() -> None:
    csv_raw = "date,team_a,team_b,venue,winner\n2026-10-20,PAK,eng,Lahore,Pakistan\n"
    res = transform_raw_payload("csv_inbox", csv_raw)
    assert len(res.matches) == 1
    m = res.matches[0]
    assert m.team_a == "Pakistan"
    assert m.team_b == "England"
    assert m.winner == "Pakistan"
    assert m.status == "completed"


def test_idempotency_and_api_budget(tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path)
    db = DatabaseClient(cfg)
    db.ensure_schema()

    for i in range(100):
        allowed, hits = db.try_consume_api_budget(limit=100)
        assert allowed is True
        assert hits == i + 1
    allowed_over, hits_over = db.try_consume_api_budget(limit=100)
    assert allowed_over is False
    assert hits_over == 100

    staged = run_ingest_cycle(cfg, include_apis=True, include_inbox=True, publish=False)
    assert len(staged) == 3

    for item in staged:
        process_batch_payload(db, cfg, item, publish_event=False)

    stats_1 = db.get_pipeline_stats()
    assert stats_1["total_score_rows"] == 3

    for item in staged:
        outcome = process_batch_payload(db, cfg, item, publish_event=False)
        assert outcome["inserted"] == 0
    stats_2 = db.get_pipeline_stats()
    assert stats_2["total_score_rows"] == stats_1["total_score_rows"]


def test_wicket_flag_detected_on_wicket_increase(tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path)
    db = DatabaseClient(cfg)
    db.ensure_schema()

    b1 = _stage_raw_bytes(
        db,
        cfg,
        source="cricketdata",
        raw_bytes=json.dumps(
            {
                "data": [
                    {
                        "id": "m-wk",
                        "teams": ["PAK", "ENG"],
                        "status": "live",
                        "score": [{"r": 100, "w": 2, "o": 12.0, "inning": "Inning 1"}],
                    }
                ]
            }
        ).encode(),
        extension="json",
        publish=False,
    )
    process_batch_payload(db, cfg, b1, publish_event=False)

    b2 = _stage_raw_bytes(
        db,
        cfg,
        source="cricketdata",
        raw_bytes=json.dumps(
            {
                "data": [
                    {
                        "id": "m-wk",
                        "teams": ["PAK", "ENG"],
                        "status": "live",
                        "score": [{"r": 101, "w": 3, "o": 12.1, "inning": "Inning 1"}],
                    }
                ]
            }
        ).encode(),
        extension="json",
        publish=False,
    )
    out2 = process_batch_payload(db, cfg, b2, publish_event=False)
    assert len(out2["wicket_events"]) == 1
    assert out2["wicket_events"][0]["wickets"] == 3


def test_fastapi_websocket_and_snapshot(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path, runtime_mode="local")
    monkeypatch.setenv("RUNTIME_MODE", "local")
    monkeypatch.setenv("LOCAL_DB_PATH", str(cfg.local_db_path))
    monkeypatch.setenv("STAGING_DIR", str(cfg.staging_dir))
    monkeypatch.setenv("INBOX_DIR", str(cfg.inbox_dir))

    import server.main as server_main

    server_main.settings = cfg
    server_main.db = DatabaseClient(cfg)
    server_main._schema_ready = False

    with TestClient(server_main.app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

        cfg_res = client.get("/api/config")
        assert cfg_res.status_code == 200
        assert cfg_res.json()["supports_websocket"] is True

        snap = client.get("/api/snapshot")
        assert snap.status_code == 200
        assert "matches" in snap.json()

        metrics_res = client.get("/metrics")
        assert metrics_res.status_code == 200
        assert "cricket_hub_api_budget_used" in metrics_res.text

        with client.websocket_connect("/ws/scores") as ws:
            first_msg = json.loads(ws.receive_text())
            assert first_msg["type"] == "snapshot"
            ws.send_text("ping")
            pong = json.loads(ws.receive_text())
            assert pong["type"] == "pong"


def test_vercel_serverless_mode_inline_pipeline(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path, runtime_mode="serverless")
    monkeypatch.setenv("RUNTIME_MODE", "serverless")
    monkeypatch.setenv("LOCAL_DB_PATH", str(cfg.local_db_path))
    monkeypatch.setenv("STAGING_DIR", str(cfg.staging_dir))
    monkeypatch.setenv("INBOX_DIR", str(cfg.inbox_dir))

    import api.index as vercel_entry
    import server.main as server_main

    assert vercel_entry.app is server_main.app
    server_main.settings = cfg
    server_main.db = DatabaseClient(cfg)
    server_main._schema_ready = False

    with TestClient(vercel_entry.app) as client:
        cfg_res = client.get("/api/config")
        assert cfg_res.status_code == 200
        assert cfg_res.json()["supports_websocket"] is False
        assert cfg_res.json()["runtime_mode"] == "serverless"

        snap = client.get("/api/snapshot")
        assert snap.status_code == 200
        data = snap.json()
        assert len(data["matches"]) >= 3
        initial_rows = data["stats"]["total_score_rows"]

        next_ball = client.post("/api/demo/next-ball")
        assert next_ball.status_code == 200
        nb_json = next_ball.json()
        assert nb_json["snapshot"]["stats"]["total_score_rows"] == initial_rows + 1
        assert len(nb_json["outcomes"][0]["wicket_events"]) == 1

        # Replay latest batch -> row count must stay identical (idempotency)
        bid = nb_json["batch"]["batch_id"]
        replay = client.post(f"/api/demo/replay/{bid}")
        assert replay.status_code == 200
        assert replay.json()["snapshot"]["stats"]["total_score_rows"] == initial_rows + 1

        # Poison batch -> retries 3 times then moves to dead_letter
        poison = client.post("/api/demo/poison")
        assert poison.status_code == 200
        p_json = poison.json()
        assert p_json["outcomes"][0]["type"] == "batch_dead_letter"
        assert p_json["snapshot"]["pipeline"]["dlq_depth"] >= 1
