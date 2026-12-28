"""Comprehensive tests for transformations, idempotency, API budget, DLQ, WebSocket, and Vercel serverless mode."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from ingestor.run_once import (
    _stage_raw_bytes,
    collect_cricketdata,
    collect_sportscore,
    run_ingest_cycle,
)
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
                            {
                                "r": 142,
                                "w": 4,
                                "o": 16.2,
                                "inning": "Pakistan Inning 2",
                            },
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
                            {
                                "r": 151,
                                "w": 5,
                                "o": 17.0,
                                "inning": "Pakistan Inning 2",
                                "wicket_flag": True,
                            }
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
        cricketdata_api_key="",
        enable_live_external_apis=False,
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


def test_fastapi_websocket_and_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path, runtime_mode="local")
    monkeypatch.setenv("RUNTIME_MODE", "local")
    monkeypatch.setenv("LOCAL_DB_PATH", str(cfg.local_db_path))
    monkeypatch.setenv("STAGING_DIR", str(cfg.staging_dir))
    monkeypatch.setenv("INBOX_DIR", str(cfg.inbox_dir))

    import server.main as server_main

    server_main.settings = cfg
    server_main.db = DatabaseClient(cfg)
    server_main._schema_ready = False
    server_main._snapshot_cache["ts"] = 0.0
    server_main._snapshot_cache["data"] = None
    server_main.recent_events.clear()
    # Prevent local lifespan auto-ingest from broadcasting background events mid-test.
    monkeypatch.setattr(server_main, "run_ingest_cycle", lambda *_args, **_kwargs: [])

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


def test_vercel_serverless_mode_inline_pipeline(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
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
    server_main._snapshot_cache["ts"] = 0.0
    server_main._snapshot_cache["data"] = None
    server_main.recent_events.clear()

    with TestClient(vercel_entry.app) as client:
        cfg_res = client.get("/api/config")
        assert cfg_res.status_code == 200
        cfg_json = cfg_res.json()
        assert cfg_json["supports_websocket"] is False
        assert cfg_json["runtime_mode"] == "serverless"
        assert cfg_json["is_fallback"] is True
        assert cfg_json["uses_rabbitmq"] is False
        assert cfg_json["uses_redis"] is False
        assert cfg_json["staging_persistent"] is False
        assert "backend_url" in cfg_json

        snap = client.get("/api/snapshot")
        assert snap.status_code == 200
        data = snap.json()
        assert len(data["matches"]) >= 3
        assert data["pipeline"]["is_fallback"] is True
        assert data["pipeline"]["workers_up"] == 0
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
        assert (
            replay.json()["snapshot"]["stats"]["total_score_rows"] == initial_rows + 1
        )

        # Poison batch -> retries 3 times then moves to dead_letter
        poison = client.post("/api/demo/poison")
        assert poison.status_code == 200
        p_json = poison.json()
        assert p_json["outcomes"][0]["type"] == "batch_dead_letter"
        assert p_json["snapshot"]["pipeline"]["dlq_depth"] >= 1


def test_real_cricketdata_same_inning_label_and_comma_batting() -> None:
    """Regression test for real CricAPI payloads where both teams say 'Inning 1' and join names."""
    payload = {
        "data": [
            {
                "id": "real-odi-baroda",
                "name": "Uttarakhand vs Baroda",
                "matchType": "odi",
                "status": "Baroda won by 101 runs",
                "venue": "Rajkot",
                "dateTimeGMT": "2026-12-21T03:30:00",
                "teams": ["Uttarakhand", "Baroda"],
                "score": [
                    {"r": 367, "w": 6, "o": 50, "inning": "baroda Inning 1"},
                    {
                        "r": 266,
                        "w": 8,
                        "o": 50,
                        "inning": "Uttarakhand,Baroda Inning 1",
                    },
                ],
            },
            {
                "id": "real-odi-chase",
                "name": "Services vs Jharkhand",
                "matchType": "odi",
                "status": "Jharkhand need 40 runs",
                "venue": "Alur",
                "dateTimeGMT": "2026-12-21T03:30:00",
                "teams": ["Services", "Jharkhand"],
                "score": [
                    {"r": 319, "w": 8, "o": 50, "inning": "Services Inning 1"},
                    {"r": 280, "w": 3, "o": 45, "inning": "Jharkhand Inning 1"},
                ],
            },
        ]
    }
    res = transform_raw_payload("cricketdata", json.dumps(payload))
    assert len(res.score_updates) == 4
    by_match: dict[str, list] = {}
    for s in res.score_updates:
        by_match.setdefault(s.match_id, []).append(s)

    # Baroda & Uttarakhand both played 50.0 overs (300 legal balls) — neither may be dropped!
    baroda_scores = by_match["real-odi-baroda"]
    assert [(s.innings, s.batting, s.legal_balls) for s in baroda_scores] == [
        (1, "Baroda", 300),
        (2, "Uttarakhand", 300),
    ]

    # Live chase gets innings=2 and a real required_run_rate (40 needed off 30 balls = 8.0)
    chase_scores = by_match["real-odi-chase"]
    assert [(s.innings, s.batting) for s in chase_scores] == [
        (1, "Services"),
        (2, "Jharkhand"),
    ]
    assert chase_scores[1].required_run_rate == 8.0


def test_unchanged_csv_inbox_not_restaged_and_live_timestamp_behavior(
    tmp_path: Path,
) -> None:
    cfg = _make_local_settings(tmp_path)
    db = DatabaseClient(cfg)
    db.ensure_schema()

    first_run = run_ingest_cycle(
        cfg, include_apis=False, include_inbox=True, archive_inbox=False, publish=False
    )
    second_run = run_ingest_cycle(
        cfg, include_apis=False, include_inbox=True, archive_inbox=False, publish=False
    )
    assert len(first_run) == 1
    assert len(second_run) == 0

    # Live CricketData match with old dateTimeGMT gets fresh timestamp on first insert,
    # and does NOT bump last_updated on an identical re-poll (so real stalls still trigger).
    raw_live = json.dumps(
        {
            "data": [
                {
                    "id": "live-stall-check",
                    "teams": ["PAK", "ENG"],
                    "status": "Pakistan need 30 runs",
                    "dateTimeGMT": "2026-12-20T03:30:00Z",
                    "targetRuns": 180,
                    "score": [
                        {"r": 179, "w": 6, "o": 20.0, "inning": "England Inning 1"},
                        {"r": 150, "w": 4, "o": 17.0, "inning": "Pakistan Inning 2"},
                    ],
                }
            ]
        }
    ).encode()
    b1 = _stage_raw_bytes(
        db,
        cfg,
        source="cricketdata",
        raw_bytes=raw_live,
        extension="json",
        publish=False,
    )
    process_batch_payload(db, cfg, b1, publish_event=False)
    m1 = next(
        m
        for m in db.list_matches_with_latest_scores(stale_seconds=300)
        if m["match_id"] == "live-stall-check"
    )
    assert m1["is_stalled"] is False

    # Backdate last_updated to simulate 10 minutes without a new score, then re-poll identical score.
    with db.connection() as conn:
        conn.execute(
            "UPDATE matches SET last_updated = '2026-12-20T03:30:00+00:00' WHERE match_id = 'live-stall-check'"
        )
    b2 = _stage_raw_bytes(
        db,
        cfg,
        source="cricketdata",
        raw_bytes=raw_live,
        extension="json",
        publish=False,
    )
    process_batch_payload(db, cfg, b2, publish_event=False)
    m2 = next(
        m
        for m in db.list_matches_with_latest_scores(stale_seconds=300)
        if m["match_id"] == "live-stall-check"
    )
    assert m2["is_stalled"] is True


def test_cricketdata_json_failure_falls_back_to_recorded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path)
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        cricketdata_api_key="fake-key",
        enable_live_external_apis=True,
        cricketdata_daily_limit=100,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()

    class FakeResp:
        content = b'{"status":"failure","reason":"Blocked for 15 minutes"}'

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {"status": "failure", "reason": "Blocked for 15 minutes"}

    monkeypatch.setattr("ingestor.run_once.httpx.get", lambda *a, **k: FakeResp())
    staged = run_ingest_cycle(
        cfg, include_apis=True, include_inbox=False, publish=False
    )
    # Falls back to recorded CricketData sample + recorded SportScore sample (not failure JSON).
    cd_batch = next(b for b in staged if b["source"] == "cricketdata_recorded")
    body = json.loads(Path(cd_batch["file_path"]).read_text(encoding="utf-8"))
    assert "data" in body


def test_cricketdata_request_shape_and_credential_redaction(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path)
    key = "test-api-key"
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        cricketdata_api_key=key,
        enable_live_external_apis=True,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()
    response_body = {
        "apikey": key,
        "status": "success",
        "info": {"hitsToday": 12},
        "data": [{"id": "external-1", "teams": ["PAK", "ENG"], "score": []}],
    }

    class FakeResponse:
        content = json.dumps(response_body).encode()

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return response_body

    calls: list[tuple[str, dict, float]] = []

    def fake_get(url: str, *, params: dict, timeout: float) -> FakeResponse:
        calls.append((url, params, timeout))
        return FakeResponse()

    monkeypatch.setattr("ingestor.run_once.httpx.get", fake_get)
    staged = collect_cricketdata(db, cfg, publish=False)

    assert calls == [
        (
            cfg.cricketdata_api_url,
            {"apikey": key, "offset": 0},
            12.0,
        )
    ]
    assert staged[0]["source"] == "cricketdata"
    saved = json.loads(Path(staged[0]["file_path"]).read_text(encoding="utf-8"))
    assert saved["data"] == response_body["data"]
    assert "apikey" not in saved
    assert db.get_api_budget()["cricketdata_hits"] == 12


@pytest.mark.parametrize(
    "failure", ["unauthorized", "rate_limit", "timeout", "malformed"]
)
def test_cricketdata_api_failures_fall_back_without_logging_credentials(
    failure: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = _make_local_settings(tmp_path)
    key = "secret-test-key"
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        cricketdata_api_key=key,
        enable_live_external_apis=True,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()
    request = httpx.Request("GET", f"https://example.test/currentMatches?apikey={key}")

    class FakeResponse:
        content = b'{"status":"failure","reason":"Invalid API key"}'

        def raise_for_status(self) -> None:
            if failure == "unauthorized":
                response = httpx.Response(401, request=request)
                raise httpx.HTTPStatusError(
                    "credential rejected", request=request, response=response
                )
            if failure == "rate_limit":
                response = httpx.Response(429, request=request)
                raise httpx.HTTPStatusError(
                    "quota exceeded", request=request, response=response
                )

        def json(self) -> dict:
            if failure == "malformed":
                return {"status": "success", "data": "not-a-list"}
            return {"status": "failure", "reason": "Invalid API key"}

    def fake_get(*_args: object, **_kwargs: object) -> FakeResponse:
        if failure == "timeout":
            raise httpx.TimeoutException(
                f"timed out for {request.url}", request=request
            )
        return FakeResponse()

    monkeypatch.setattr("ingestor.run_once.httpx.get", fake_get)
    staged = collect_cricketdata(db, cfg, publish=False)

    assert staged[0]["source"] == "cricketdata_recorded"
    assert key not in caplog.text


def test_cricketdata_quota_exhaustion_uses_recorded_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path)
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        cricketdata_api_key="test-api-key",
        enable_live_external_apis=True,
        cricketdata_daily_limit=1,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()
    assert db.try_consume_api_budget(limit=1) == (True, 1)

    def unexpected_request(*_args: object, **_kwargs: object) -> None:
        pytest.fail(
            "CricketData must not be called after the configured quota is exhausted"
        )

    monkeypatch.setattr("ingestor.run_once.httpx.get", unexpected_request)
    staged = collect_cricketdata(db, cfg, publish=False)

    assert staged[0]["source"] == "cricketdata_recorded"


def test_sportscore_widget_response_is_normalized(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path)
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        enable_live_external_apis=True,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()
    response_body = {
        "matches": [
            {
                "url": "/cricket/match/real-match",
                "home": "Pakistan",
                "away": "England",
                "status": "live",
                "status_text": "In progress",
            }
        ]
    }

    class FakeResponse:
        content = json.dumps(response_body).encode()

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return response_body

    monkeypatch.setattr(
        "ingestor.run_once.httpx.get", lambda *_args, **_kwargs: FakeResponse()
    )
    staged = collect_sportscore(db, cfg, publish=False)

    assert staged[0]["source"] == "sportscore"
    body = Path(staged[0]["file_path"]).read_text(encoding="utf-8")
    normalized = transform_raw_payload("sportscore", body)
    assert normalized.matches[0].match_id == "sportscore-real-match"
    assert normalized.matches[0].team_a == "Pakistan"
    assert normalized.matches[0].team_b == "England"


def test_malformed_sportscore_response_uses_recorded_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path)
    cfg = Settings(
        runtime_mode="local",
        database_url="",
        local_db_path=cfg.local_db_path,
        staging_dir=cfg.staging_dir,
        inbox_dir=cfg.inbox_dir,
        enable_live_external_apis=True,
    )
    db = DatabaseClient(cfg)
    db.ensure_schema()

    class FakeResponse:
        content = b'{"error":"invalid response"}'

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {"error": "invalid response"}

    monkeypatch.setattr(
        "ingestor.run_once.httpx.get", lambda *_args, **_kwargs: FakeResponse()
    )
    staged = collect_sportscore(db, cfg, publish=False)

    assert staged[0]["source"] == "sportscore_recorded"


def test_distributed_mode_requires_postgresql_url() -> None:
    cfg = Settings(runtime_mode="distributed", database_url="")
    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        DatabaseClient(cfg)
    with pytest.raises(ValueError, match="postgres"):
        DatabaseClient(
            Settings(runtime_mode="distributed", database_url="sqlite:///tmp/nope.db")
        )


def test_source_attribution_labels_live_recorded_demo_and_historical() -> None:
    cd_payload = json.dumps(
        {"data": [{"id": "m1", "teams": ["PAK", "ENG"], "status": "live", "score": []}]}
    )
    assert (
        transform_raw_payload("cricketdata", cd_payload).matches[0].source_attribution
        == "CricketData API"
    )
    assert (
        "recorded"
        in transform_raw_payload("cricketdata_recorded", cd_payload)
        .matches[0]
        .source_attribution.lower()
    )
    assert (
        "demo"
        in transform_raw_payload("cricketdata_demo", cd_payload)
        .matches[0]
        .source_attribution.lower()
    )

    ss_payload = json.dumps(
        {
            "attribution": "Powered by SportScore API",
            "matches": [{"id": "m2", "home": "PAK", "away": "ENG", "status": "live"}],
        }
    )
    assert (
        transform_raw_payload("sportscore_recorded", ss_payload)
        .matches[0]
        .source_attribution
        == "Powered by SportScore API (recorded sample)"
    )

    csv_raw = "date,team_a,team_b,venue,winner\n2026-10-20,PAK,eng,Lahore,Pakistan\n"
    assert (
        "historical"
        in transform_raw_payload("csv_inbox", csv_raw)
        .matches[0]
        .source_attribution.lower()
    )


def test_worker_manual_ack_three_retries_and_dlq(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import worker.main as worker_main

    cfg = _make_local_settings(tmp_path, runtime_mode="local")
    db = DatabaseClient(cfg)
    db.ensure_schema()
    db.record_batch_staged(
        "poison-1", "cricketdata_demo", str(tmp_path / "missing.json")
    )

    acked: list[int] = []
    nacked: list[tuple[int, bool]] = []
    republished: list[dict] = []

    class FakeMethod:
        def __init__(self, tag: int) -> None:
            self.delivery_tag = tag

    class FakeProps:
        def __init__(self, headers: dict | None = None) -> None:
            self.headers = headers or {}

    class FakeChannel:
        def basic_qos(self, prefetch_count: int) -> None:
            assert prefetch_count == 1

        def basic_publish(
            self, exchange: str, routing_key: str, body: bytes, properties
        ) -> None:
            republished.append(
                {"body": body, "headers": dict(properties.headers or {})}
            )

        def basic_ack(self, delivery_tag: int) -> None:
            acked.append(delivery_tag)

        def basic_nack(self, delivery_tag: int, requeue: bool) -> None:
            nacked.append((delivery_tag, requeue))

        def basic_consume(
            self, queue: str, on_message_callback, auto_ack: bool
        ) -> None:
            assert auto_ack is False
            body = json.dumps(
                {
                    "batch_id": "poison-1",
                    "source": "cricketdata_demo",
                    "file_path": str(tmp_path / "missing.json"),
                }
            ).encode()
            # Attempt 1 -> republish with x-retry-count=1 + ack original
            on_message_callback(
                self, FakeMethod(1), FakeProps({"x-retry-count": 0}), body
            )
            # Attempt 2 -> republish with x-retry-count=2 + ack original
            on_message_callback(
                self, FakeMethod(2), FakeProps(republished[-1]["headers"]), body
            )
            # Attempt 3 -> basic_nack(requeue=False) to DLX -> batches.dlq
            on_message_callback(
                self, FakeMethod(3), FakeProps(republished[-1]["headers"]), body
            )

    class FakeConn:
        is_open = False

        def channel(self) -> FakeChannel:
            return FakeChannel()

        def close(self) -> None:
            pass

    def fake_signal(_sig, _handler) -> None:
        return None

    monkeypatch.setattr(worker_main, "get_settings", lambda: cfg)
    monkeypatch.setattr(worker_main, "start_http_server", lambda _port: None)
    monkeypatch.setattr(
        worker_main, "declare_rabbitmq_topology", lambda _ch, _cfg: None
    )
    monkeypatch.setattr(
        worker_main, "publish_redis_event", lambda _ev, settings=None: None
    )
    monkeypatch.setattr(worker_main, "connect_rabbitmq", lambda _cfg: FakeConn())
    monkeypatch.setattr(worker_main.signal, "signal", fake_signal)

    orig_consume = FakeChannel.basic_consume

    def consume_and_stop(self, queue: str, on_message_callback, auto_ack: bool) -> None:
        orig_consume(self, queue, on_message_callback, auto_ack)
        raise RuntimeError("stop test loop")

    monkeypatch.setattr(FakeChannel, "basic_consume", consume_and_stop)
    monkeypatch.setattr(
        worker_main.time, "sleep", lambda _s: (_ for _ in ()).throw(SystemExit(0))
    )

    from prometheus_client import REGISTRY

    try:
        with pytest.raises(SystemExit):
            worker_main.run_worker()
    finally:
        if worker_main.WORKER_UP is not None:
            REGISTRY.unregister(worker_main.WORKER_UP)
            worker_main.WORKER_UP = None

    assert [m["headers"]["x-retry-count"] for m in republished] == [1, 2]
    assert acked == [1, 2]
    assert nacked == [(3, False)]
    batch = db.get_batch("poison-1")
    assert batch is not None
    assert batch["status"] == "dead_letter"
    assert batch["retries"] == 3


def test_super_over_status_test_format_and_target_inference() -> None:
    payload = {
        "data": [
            {
                "id": "super-over-1",
                "name": "Hyderabad vs Jharkhand",
                "matchType": "odi",
                "status": "Match tied  -  Super over in progress...",
                "teams": ["Hyderabad", "Jharkhand"],
                "score": [
                    {"r": 250, "w": 8, "o": 50.0, "inning": "Hyderabad Inning 1"},
                    {"r": 250, "w": 9, "o": 50.0, "inning": "Jharkhand Inning 2"},
                ],
            },
            {
                "id": "test-fmt-1",
                "name": "South Africa vs England, 2nd Test",
                "status": "Day 3: Stumps",
                "teams": ["South Africa", "England"],
                "score": [
                    {"r": 320, "w": 10, "o": 95.2, "inning": "South Africa Inning 1"},
                    {"r": 210, "w": 4, "o": 62.0, "inning": "England Inning 2"},
                ],
            },
        ]
    }
    res = transform_raw_payload("cricketdata", json.dumps(payload))
    by_id = {m.match_id: m for m in res.matches}
    assert by_id["super-over-1"].status == "live"
    assert by_id["test-fmt-1"].match_format == "TEST"
    assert by_id["test-fmt-1"].target_runs is None


def test_api_budget_sync_and_intrabatch_wicket_detection(tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path)
    db = DatabaseClient(cfg)
    db.ensure_schema()

    assert db.try_consume_api_budget(limit=100) == (True, 1)
    assert db.sync_api_budget(86) == 86
    assert db.sync_api_budget(10) == 86  # never lowers counter
    assert db.get_api_budget()["cricketdata_hits"] == 86

    raw = json.dumps(
        {
            "data": [
                {
                    "id": "m-seq-wk",
                    "teams": ["PAK", "ENG"],
                    "status": "live",
                    "score": [
                        {"r": 80, "w": 1, "o": 10.0, "inning": "Pakistan Inning 1"},
                        {"r": 84, "w": 2, "o": 11.0, "inning": "Pakistan Inning 1"},
                    ],
                }
            ]
        }
    ).encode()
    b = _stage_raw_bytes(
        db, cfg, source="cricketdata", raw_bytes=raw, extension="json", publish=False
    )
    out = process_batch_payload(db, cfg, b, publish_event=False)
    assert out["inserted"] == 2
    assert len(out["wicket_events"]) == 1
    assert out["wicket_events"][0]["wickets"] == 2


def test_api_metrics_middleware_and_route_template_labels(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = _make_local_settings(tmp_path, runtime_mode="local")
    import server.main as server_main

    server_main.settings = cfg
    server_main.db = DatabaseClient(cfg)
    server_main._schema_ready = False
    server_main._snapshot_cache["ts"] = 0.0
    server_main._snapshot_cache["data"] = None
    server_main.recent_events.clear()
    # Prevent local lifespan auto-ingest from broadcasting background events mid-test.
    monkeypatch.setattr(server_main, "run_ingest_cycle", lambda *_args, **_kwargs: [])

    with TestClient(server_main.app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/api/matches/some-match-123/history").status_code == 200
        metrics_text = client.get("/metrics").text
        assert "cricket_hub_api_requests_total" in metrics_text
        assert "cricket_hub_api_request_duration_seconds" in metrics_text
        assert 'endpoint="/api/matches/{match_id}/history"' in metrics_text
        assert "some-match-123" not in metrics_text
        assert "cricket_hub_worker_up" not in metrics_text


def test_grafana_dashboard_json_and_valid_rabbitmq_metric_names() -> None:
    dashboard_path = (
        Path(__file__).resolve().parent.parent
        / "grafana"
        / "provisioning"
        / "dashboards"
        / "cricket_hub_health.json"
    )
    text = dashboard_path.read_text(encoding="utf-8")
    assert "rabbitmq_queue_messages_unacknowledged" not in text
    assert "rabbitmq_queue_messages_published_total" not in text
    data = json.loads(text)
    assert len(data["panels"]) >= 14
    for panel in data["panels"]:
        assert "id" in panel and "gridPos" in panel
        if panel["type"] != "alertlist":
            assert panel.get("targets"), f"Panel {panel['id']} has no targets"
        if panel["id"] == 10:
            assert "or sum by (instance)" in panel["targets"][0]["expr"]


def test_api_endpoints_and_error_handling(tmp_path: Path) -> None:
    cfg = _make_local_settings(tmp_path, runtime_mode="local")
    import server.main as server_main

    server_main.settings = cfg
    server_main.db = DatabaseClient(cfg)
    server_main._schema_ready = False
    server_main._snapshot_cache["ts"] = 0.0
    server_main._snapshot_cache["data"] = None
    server_main.recent_events.clear()

    with TestClient(server_main.app) as client:
        assert client.get("/api/matches").status_code == 200
        assert client.get("/api/batches").status_code == 200
        budget = client.get("/api/budget")
        assert budget.status_code == 200
        assert budget.json()["daily_limit"] == 100
        assert client.post("/api/demo/replay/nonexistent-batch").status_code == 404
        ingest = client.post("/api/demo/ingest")
        assert ingest.status_code == 200
        assert "staged_count" in ingest.json()
