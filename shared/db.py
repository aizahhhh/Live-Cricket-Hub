"""Database access layer for Supabase PostgreSQL (and local SQLite sandbox mode)."""

from __future__ import annotations

import logging
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from shared.config import Settings, get_settings
from shared.transformations import (
    FORMAT_MAX_OVERS,
    CleanMatchRecord,
    CleanScoreRecord,
    legal_balls_to_overs,
)

logger = logging.getLogger("cricket_hub.db")

SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    file_path TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'staged',
    retries INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    records_total INTEGER NOT NULL DEFAULT 0,
    records_inserted INTEGER NOT NULL DEFAULT 0,
    records_rejected INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_batches_status_created
    ON batches (status, created_at DESC);

CREATE TABLE IF NOT EXISTS api_budget (
    day TEXT PRIMARY KEY,
    cricketdata_hits INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS matches (
    match_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    team_a TEXT NOT NULL,
    team_b TEXT NOT NULL,
    venue TEXT NOT NULL DEFAULT 'TBA',
    status TEXT NOT NULL DEFAULT 'upcoming',
    match_format TEXT NOT NULL DEFAULT 'T20',
    target_runs INTEGER,
    winner TEXT,
    source_attribution TEXT,
    last_updated TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_matches_status_updated
    ON matches (status, last_updated DESC);

CREATE TABLE IF NOT EXISTS score_updates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    match_id TEXT NOT NULL REFERENCES matches(match_id) ON DELETE CASCADE,
    innings INTEGER NOT NULL DEFAULT 1,
    batting TEXT,
    legal_balls INTEGER NOT NULL,
    runs INTEGER NOT NULL,
    wickets INTEGER NOT NULL,
    run_rate REAL NOT NULL,
    required_run_rate REAL,
    wicket_flag INTEGER NOT NULL DEFAULT 0,
    observed_at TEXT NOT NULL,
    UNIQUE (match_id, innings, legal_balls)
);

CREATE INDEX IF NOT EXISTS idx_score_updates_match_observed
    ON score_updates (match_id, innings, legal_balls DESC);
"""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


_POOL_LOCK = threading.Lock()
_PG_POOLS: dict[str, Any] = {}


def _get_pg_pool(dsn: str, max_size: int = 4) -> Any:
    """Return a shared psycopg ConnectionPool per DSN (prepare_threshold=None for PgBouncer)."""
    pool = _PG_POOLS.get(dsn)
    if pool is not None:
        return pool
    with _POOL_LOCK:
        pool = _PG_POOLS.get(dsn)
        if pool is None:
            from psycopg_pool import ConnectionPool

            pool = ConnectionPool(
                conninfo=dsn,
                min_size=1,
                max_size=max_size,
                open=True,
                kwargs={
                    "autocommit": False,
                    "prepare_threshold": None,
                    "connect_timeout": 15,
                    "keepalives": 1,
                    "keepalives_idle": 30,
                    "keepalives_interval": 10,
                    "keepalives_count": 3,
                },
                check=ConnectionPool.check_connection,
                max_idle=60.0,
                timeout=30.0,
            )
            _PG_POOLS[dsn] = pool
        return pool


class DatabaseClient:
    """Unified repository supporting Supabase PostgreSQL and local SQLite."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        db_url = self.settings.database_url.strip()
        if not db_url:
            if self.settings.runtime_mode == "distributed":
                raise RuntimeError(
                    "DATABASE_URL must be set to a PostgreSQL URI when RUNTIME_MODE=distributed. "
                    "SQLite fallback is only allowed in explicit local/serverless sandbox mode."
                )
            self.is_sqlite = True
        elif not db_url.startswith(("postgres://", "postgresql://")):
            raise ValueError(
                "DATABASE_URL must use a postgres:// or postgresql:// URI "
                f"(got scheme {db_url.split(':', 1)[0]!r})."
            )
        else:
            self.is_sqlite = False
        self._use_pool = (not self.is_sqlite) and self.settings.runtime_mode != "serverless"
        if not self.is_sqlite:
            import psycopg  # noqa: F401
            self._psycopg = psycopg
        else:
            self._psycopg = None

    @contextmanager
    def connection(self) -> Iterator[Any]:
        if self.is_sqlite:
            self.settings.local_db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(self.settings.local_db_path),
                timeout=30.0,
                check_same_thread=False,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        elif self._use_pool:
            pool = _get_pg_pool(self.settings.database_url)
            with pool.connection() as conn:
                yield conn
        else:
            # prepare_threshold=None disables prepared statements, which Supabase's
            # transaction pooler (port 6543) does not support.
            with self._psycopg.connect(
                self.settings.database_url,
                autocommit=False,
                prepare_threshold=None,
                connect_timeout=15,
                keepalives=1,
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=3,
            ) as conn:
                yield conn

    def ensure_schema(self) -> None:
        """Create database tables idempotently if they do not exist."""
        if self.is_sqlite:
            with self.connection() as conn:
                conn.executescript(SQLITE_SCHEMA)
            return

        schema_path = Path(__file__).resolve().parent.parent / "db" / "schema.sql"
        sql = schema_path.read_text(encoding="utf-8")
        with self.connection() as conn:
            with conn.cursor() as cur:
                # Serialize schema creation so parallel Docker workers do not race.
                cur.execute("SELECT pg_advisory_xact_lock(918273645)")
                cur.execute(sql)
            conn.commit()

    def try_consume_api_budget(self, limit: int | None = None) -> tuple[bool, int]:
        """Atomically check and increment today's CricketData hit count.

        Returns `(allowed, updated_or_current_hits)`. Stops calling CricketData
        once `cricketdata_hits >= limit` (100/day by default).
        """
        daily_limit = limit if limit is not None else self.settings.cricketdata_daily_limit
        today = _utc_now().date().isoformat()
        with self.connection() as conn:
            if self.is_sqlite:
                conn.execute(
                    "INSERT INTO api_budget (day, cricketdata_hits) VALUES (?, 0) ON CONFLICT(day) DO NOTHING",
                    (today,),
                )
                cur = conn.execute(
                    """
                    UPDATE api_budget
                    SET cricketdata_hits = cricketdata_hits + 1
                    WHERE day = ? AND cricketdata_hits < ?
                    """,
                    (today, daily_limit),
                )
                row = conn.execute(
                    "SELECT cricketdata_hits FROM api_budget WHERE day = ?", (today,)
                ).fetchone()
                hits = int(row["cricketdata_hits"]) if row else 0
                return (cur.rowcount == 1), hits

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO api_budget (day, cricketdata_hits)
                    VALUES (%s, 0)
                    ON CONFLICT (day) DO NOTHING
                    """,
                    (today,),
                )
                cur.execute(
                    """
                    UPDATE api_budget
                    SET cricketdata_hits = cricketdata_hits + 1
                    WHERE day = %s AND cricketdata_hits < %s
                    RETURNING cricketdata_hits
                    """,
                    (today, daily_limit),
                )
                updated = cur.fetchone()
                if updated:
                    conn.commit()
                    return True, int(updated[0])
                cur.execute("SELECT cricketdata_hits FROM api_budget WHERE day = %s", (today,))
                row = cur.fetchone()
                conn.commit()
                return False, int(row[0]) if row else daily_limit

    def sync_api_budget(self, hits_today: int) -> int:
        """Raise today's DB hit counter if the external API reports a higher count."""
        today = _utc_now().date().isoformat()
        hits = max(0, int(hits_today))
        with self.connection() as conn:
            if self.is_sqlite:
                conn.execute(
                    """
                    INSERT INTO api_budget (day, cricketdata_hits) VALUES (?, ?)
                    ON CONFLICT(day) DO UPDATE SET
                        cricketdata_hits = MAX(api_budget.cricketdata_hits, excluded.cricketdata_hits)
                    """,
                    (today, hits),
                )
                row = conn.execute(
                    "SELECT cricketdata_hits FROM api_budget WHERE day = ?", (today,)
                ).fetchone()
                return int(row["cricketdata_hits"]) if row else hits
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO api_budget (day, cricketdata_hits) VALUES (%s, %s)
                    ON CONFLICT (day) DO UPDATE SET
                        cricketdata_hits = GREATEST(api_budget.cricketdata_hits, EXCLUDED.cricketdata_hits)
                    RETURNING cricketdata_hits
                    """,
                    (today, hits),
                )
                updated = cur.fetchone()
                conn.commit()
                return int(updated[0]) if updated else hits

    def get_api_budget(self) -> dict[str, Any]:
        today = _utc_now().date().isoformat()
        with self.connection() as conn:
            if self.is_sqlite:
                row = conn.execute(
                    "SELECT day, cricketdata_hits FROM api_budget WHERE day = ?", (today,)
                ).fetchone()
                hits = int(row["cricketdata_hits"]) if row else 0
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT day, cricketdata_hits FROM api_budget WHERE day = %s", (today,)
                    )
                    row = cur.fetchone()
                    hits = int(row[1]) if row else 0
        limit = self.settings.cricketdata_daily_limit
        return {
            "day": today,
            "cricketdata_hits": hits,
            "daily_limit": limit,
            "remaining": max(limit - hits, 0),
            "exhausted": hits >= limit,
        }

    def record_batch_staged(self, batch_id: str, source: str, file_path: str) -> None:
        now = _utc_now()
        with self.connection() as conn:
            if self.is_sqlite:
                conn.execute(
                    """
                    INSERT INTO batches (batch_id, source, file_path, status, retries, created_at, updated_at)
                    VALUES (?, ?, ?, 'staged', 0, ?, ?)
                    ON CONFLICT(batch_id) DO UPDATE SET
                        status = 'staged',
                        updated_at = excluded.updated_at
                    """,
                    (batch_id, source, file_path, _iso(now), _iso(now)),
                )
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO batches (batch_id, source, file_path, status, retries, created_at, updated_at)
                        VALUES (%s, %s, %s, 'staged', 0, %s, %s)
                        ON CONFLICT (batch_id) DO UPDATE SET
                            status = 'staged',
                            updated_at = EXCLUDED.updated_at
                        """,
                        (batch_id, source, file_path, now, now),
                    )
                conn.commit()

    def update_batch_status(
        self,
        batch_id: str,
        status: str,
        *,
        retries: int | None = None,
        error_message: str | None = None,
        records_total: int | None = None,
        records_inserted: int | None = None,
        records_rejected: int | None = None,
    ) -> None:
        now = _utc_now()
        with self.connection() as conn:
            if self.is_sqlite:
                conn.execute(
                    """
                    UPDATE batches
                    SET status = ?,
                        retries = COALESCE(?, retries),
                        error_message = COALESCE(?, error_message),
                        records_total = COALESCE(?, records_total),
                        records_inserted = COALESCE(?, records_inserted),
                        records_rejected = COALESCE(?, records_rejected),
                        updated_at = ?
                    WHERE batch_id = ?
                    """,
                    (
                        status,
                        retries,
                        error_message,
                        records_total,
                        records_inserted,
                        records_rejected,
                        _iso(now),
                        batch_id,
                    ),
                )
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE batches
                        SET status = %s,
                            retries = COALESCE(%s, retries),
                            error_message = COALESCE(%s, error_message),
                            records_total = COALESCE(%s, records_total),
                            records_inserted = COALESCE(%s, records_inserted),
                            records_rejected = COALESCE(%s, records_rejected),
                            updated_at = %s
                        WHERE batch_id = %s
                        """,
                        (
                            status,
                            retries,
                            error_message,
                            records_total,
                            records_inserted,
                            records_rejected,
                            now,
                            batch_id,
                        ),
                    )
                conn.commit()

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        with self.connection() as conn:
            if self.is_sqlite:
                row = conn.execute(
                    "SELECT * FROM batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                return dict(row) if row else None
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT batch_id, source, file_path, status, retries, error_message,
                           records_total, records_inserted, records_rejected, created_at, updated_at
                    FROM batches WHERE batch_id = %s
                    """,
                    (batch_id,),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return self._pg_batch_row(row)

    def list_batches(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.connection() as conn:
            if self.is_sqlite:
                rows = conn.execute(
                    "SELECT * FROM batches ORDER BY created_at DESC LIMIT ?", (limit,)
                ).fetchall()
                return [dict(r) for r in rows]
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT batch_id, source, file_path, status, retries, error_message,
                           records_total, records_inserted, records_rejected, created_at, updated_at
                    FROM batches ORDER BY created_at DESC LIMIT %s
                    """,
                    (limit,),
                )
                return [self._pg_batch_row(r) for r in cur.fetchall()]

    def upsert_matches_and_scores(
        self,
        matches: list[CleanMatchRecord],
        score_updates: list[CleanScoreRecord],
    ) -> dict[str, Any]:
        """Persist normalized matches and idempotent score updates in one transaction.

        Returns counts (`inserted`, `deduplicated`) and any newly detected wicket events.
        """
        inserted_count = 0
        deduplicated_count = 0
        wicket_events: list[dict[str, Any]] = []
        scores_by_match_in_batch: set[str] = {sc.match_id for sc in score_updates}
        new_score_ts_by_match: dict[str, datetime] = {}

        with self.connection() as conn:
            if self.is_sqlite:
                for match in matches:
                    conn.execute(
                        """
                        INSERT INTO matches (
                            match_id, name, team_a, team_b, venue, status,
                            match_format, target_runs, winner, source_attribution, last_updated
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(match_id) DO UPDATE SET
                            name = excluded.name,
                            team_a = excluded.team_a,
                            team_b = excluded.team_b,
                            venue = CASE WHEN excluded.venue != 'TBA' THEN excluded.venue ELSE matches.venue END,
                            status = excluded.status,
                            match_format = excluded.match_format,
                            target_runs = COALESCE(excluded.target_runs, matches.target_runs),
                            winner = COALESCE(excluded.winner, matches.winner),
                            source_attribution = COALESCE(excluded.source_attribution, matches.source_attribution),
                            last_updated = CASE
                                WHEN ? = 1 AND matches.status = 'live' AND excluded.status = 'live'
                                    THEN matches.last_updated
                                WHEN excluded.last_updated > matches.last_updated
                                    THEN excluded.last_updated
                                ELSE matches.last_updated
                            END
                        """,
                        (
                            match.match_id,
                            match.name,
                            match.team_a,
                            match.team_b,
                            match.venue,
                            match.status,
                            match.match_format,
                            match.target_runs,
                            match.winner,
                            match.source_attribution,
                            _iso(match.last_updated),
                            1 if match.match_id in scores_by_match_in_batch else 0,
                        ),
                    )
            elif matches:
                # Single multi-row upsert minimizes round-trips to remote Supabase PostgreSQL.
                deduped_matches = list({m.match_id: m for m in matches}.values())
                placeholders = ", ".join(
                    ["(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"] * len(deduped_matches)
                )
                params: list[Any] = []
                for match in deduped_matches:
                    params.extend(
                        [
                            match.match_id,
                            match.name,
                            match.team_a,
                            match.team_b,
                            match.venue,
                            match.status,
                            match.match_format,
                            match.target_runs,
                            match.winner,
                            match.source_attribution,
                            match.last_updated,
                            match.match_id in scores_by_match_in_batch,
                        ]
                    )
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        WITH incoming(
                            match_id, name, team_a, team_b, venue, status,
                            match_format, target_runs, winner, source_attribution, last_updated, has_scores
                        ) AS (VALUES {placeholders})
                        INSERT INTO matches (
                            match_id, name, team_a, team_b, venue, status,
                            match_format, target_runs, winner, source_attribution, last_updated
                        )
                        SELECT
                            match_id, name, team_a, team_b, venue, status,
                            match_format, target_runs::INTEGER, winner, source_attribution, last_updated::TIMESTAMPTZ
                        FROM incoming
                        ON CONFLICT (match_id) DO UPDATE SET
                            name = EXCLUDED.name,
                            team_a = EXCLUDED.team_a,
                            team_b = EXCLUDED.team_b,
                            venue = CASE WHEN EXCLUDED.venue <> 'TBA' THEN EXCLUDED.venue ELSE matches.venue END,
                            status = EXCLUDED.status,
                            match_format = EXCLUDED.match_format,
                            target_runs = COALESCE(EXCLUDED.target_runs, matches.target_runs),
                            winner = COALESCE(EXCLUDED.winner, matches.winner),
                            source_attribution = COALESCE(EXCLUDED.source_attribution, matches.source_attribution),
                            last_updated = CASE
                                WHEN (SELECT i.has_scores::BOOLEAN FROM incoming i WHERE i.match_id = EXCLUDED.match_id)
                                     AND matches.status = 'live' AND EXCLUDED.status = 'live'
                                    THEN matches.last_updated
                                ELSE GREATEST(matches.last_updated, EXCLUDED.last_updated)
                            END
                        """,
                        params,
                    )

            if score_updates:
                ordered_scores = sorted(
                    score_updates, key=lambda s: (s.match_id, s.innings, s.legal_balls)
                )
                existing_history = self._get_existing_wickets_map(
                    conn, sorted(scores_by_match_in_batch)
                )
                prepared_rows: list[tuple[CleanScoreRecord, bool]] = []
                in_batch_history: dict[tuple[str, int], list[tuple[int, int]]] = {}
                for sc in ordered_scores:
                    key = (sc.match_id, sc.innings)
                    prior = [
                        w
                        for b, w in existing_history.get(key, []) + in_batch_history.get(key, [])
                        if b < sc.legal_balls
                    ]
                    prev_wickets = max(prior) if prior else None
                    is_wicket = sc.wicket_flag or (prev_wickets is not None and sc.wickets > prev_wickets)
                    prepared_rows.append((sc, is_wicket))
                    in_batch_history.setdefault(key, []).append((sc.legal_balls, sc.wickets))

                if self.is_sqlite:
                    for sc, is_wicket in prepared_rows:
                        cur = conn.execute(
                            """
                            INSERT INTO score_updates (
                                match_id, innings, batting, legal_balls, runs, wickets,
                                run_rate, required_run_rate, wicket_flag, observed_at
                            )
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(match_id, innings, legal_balls) DO NOTHING
                            """,
                            (
                                sc.match_id,
                                sc.innings,
                                sc.batting,
                                sc.legal_balls,
                                sc.runs,
                                sc.wickets,
                                sc.run_rate,
                                sc.required_run_rate,
                                1 if is_wicket else 0,
                                _iso(sc.observed_at),
                            ),
                        )
                        if cur.rowcount == 1:
                            inserted_count += 1
                            prev_ts = new_score_ts_by_match.get(sc.match_id)
                            if prev_ts is None or sc.observed_at > prev_ts:
                                new_score_ts_by_match[sc.match_id] = sc.observed_at
                            if is_wicket:
                                wicket_events.append(
                                    {
                                        "match_id": sc.match_id,
                                        "innings": sc.innings,
                                        "legal_balls": sc.legal_balls,
                                        "overs": legal_balls_to_overs(sc.legal_balls),
                                        "runs": sc.runs,
                                        "wickets": sc.wickets,
                                        "observed_at": _iso(sc.observed_at),
                                    }
                                )
                        else:
                            deduplicated_count += 1
                else:
                    row_map: dict[tuple[str, int, int], tuple[CleanScoreRecord, bool]] = {}
                    unique_prepared: list[tuple[CleanScoreRecord, bool]] = []
                    for sc, is_wicket in prepared_rows:
                        ukey = (sc.match_id, sc.innings, sc.legal_balls)
                        if ukey in row_map:
                            deduplicated_count += 1
                            continue
                        row_map[ukey] = (sc, is_wicket)
                        unique_prepared.append((sc, is_wicket))

                    s_placeholders = ", ".join(
                        ["(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"] * len(unique_prepared)
                    )
                    s_params: list[Any] = []
                    for sc, is_wicket in unique_prepared:
                        s_params.extend(
                            [
                                sc.match_id,
                                sc.innings,
                                sc.batting,
                                sc.legal_balls,
                                sc.runs,
                                sc.wickets,
                                sc.run_rate,
                                sc.required_run_rate,
                                is_wicket,
                                sc.observed_at,
                            ]
                        )
                    with conn.cursor() as cur:
                        cur.execute(
                            f"""
                            INSERT INTO score_updates (
                                match_id, innings, batting, legal_balls, runs, wickets,
                                run_rate, required_run_rate, wicket_flag, observed_at
                            )
                            VALUES {s_placeholders}
                            ON CONFLICT (match_id, innings, legal_balls) DO NOTHING
                            RETURNING match_id, innings, legal_balls
                            """,
                            s_params,
                        )
                        inserted_keys = {(r[0], int(r[1]), int(r[2])) for r in cur.fetchall()}

                    for sc, is_wicket in unique_prepared:
                        ukey = (sc.match_id, sc.innings, sc.legal_balls)
                        if ukey in inserted_keys:
                            inserted_count += 1
                            prev_ts = new_score_ts_by_match.get(sc.match_id)
                            if prev_ts is None or sc.observed_at > prev_ts:
                                new_score_ts_by_match[sc.match_id] = sc.observed_at
                            if is_wicket:
                                wicket_events.append(
                                    {
                                        "match_id": sc.match_id,
                                        "innings": sc.innings,
                                        "legal_balls": sc.legal_balls,
                                        "overs": legal_balls_to_overs(sc.legal_balls),
                                        "runs": sc.runs,
                                        "wickets": sc.wickets,
                                        "observed_at": _iso(sc.observed_at),
                                    }
                                )
                        else:
                            deduplicated_count += 1

            # Only advance last_updated on live score-bearing matches when a NEW score row landed.
            if new_score_ts_by_match:
                if self.is_sqlite:
                    for m_id, fresh_ts in new_score_ts_by_match.items():
                        conn.execute(
                            "UPDATE matches SET last_updated = ? WHERE match_id = ? AND ? > last_updated",
                            (_iso(fresh_ts), m_id, _iso(fresh_ts)),
                        )
                else:
                    u_placeholders = ", ".join(["(%s, %s)"] * len(new_score_ts_by_match))
                    u_params: list[Any] = []
                    for m_id, fresh_ts in new_score_ts_by_match.items():
                        u_params.extend([m_id, fresh_ts])
                    with conn.cursor() as cur:
                        cur.execute(
                            f"""
                            UPDATE matches AS m
                            SET last_updated = GREATEST(m.last_updated, v.fresh_ts::TIMESTAMPTZ)
                            FROM (VALUES {u_placeholders}) AS v(match_id, fresh_ts)
                            WHERE m.match_id = v.match_id
                            """,
                            u_params,
                        )

            if not self.is_sqlite:
                conn.commit()

        return {
            "inserted": inserted_count,
            "deduplicated": deduplicated_count,
            "wicket_events": wicket_events,
        }

    def _get_existing_wickets_map(
        self, conn: Any, match_ids: list[str]
    ) -> dict[tuple[str, int], list[tuple[int, int]]]:
        """Fetch existing (legal_balls, wickets) per (match_id, innings) in one query."""
        result: dict[tuple[str, int], list[tuple[int, int]]] = {}
        if not match_ids:
            return result
        if self.is_sqlite:
            placeholders = ", ".join(["?"] * len(match_ids))
            rows = conn.execute(
                f"""
                SELECT match_id, innings, legal_balls, wickets
                FROM score_updates
                WHERE match_id IN ({placeholders})
                """,
                match_ids,
            ).fetchall()
            for r in rows:
                result.setdefault((str(r["match_id"]), int(r["innings"])), []).append(
                    (int(r["legal_balls"]), int(r["wickets"]))
                )
            return result

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT match_id, innings, legal_balls, wickets
                FROM score_updates
                WHERE match_id = ANY(%s)
                """,
                (match_ids,),
            )
            for r in cur.fetchall():
                result.setdefault((str(r[0]), int(r[1])), []).append((int(r[2]), int(r[3])))
        return result

    def list_matches_with_latest_scores(self, stale_seconds: int | None = None) -> list[dict[str, Any]]:
        """Fetch all matches enriched with latest score per innings and staleness flags."""
        threshold = stale_seconds if stale_seconds is not None else self.settings.stale_match_seconds
        now = _utc_now()

        with self.connection() as conn:
            if self.is_sqlite:
                match_rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM matches ORDER BY last_updated DESC"
                    ).fetchall()
                ]
                score_rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM score_updates ORDER BY innings ASC, legal_balls ASC"
                    ).fetchall()
                ]
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT match_id, name, team_a, team_b, venue, status,
                               match_format, target_runs, winner, source_attribution, last_updated
                        FROM matches
                        ORDER BY last_updated DESC
                        """
                    )
                    match_rows = [
                        {
                            "match_id": r[0],
                            "name": r[1],
                            "team_a": r[2],
                            "team_b": r[3],
                            "venue": r[4],
                            "status": r[5],
                            "match_format": r[6],
                            "target_runs": r[7],
                            "winner": r[8],
                            "source_attribution": r[9],
                            "last_updated": _iso(r[10]) if isinstance(r[10], datetime) else str(r[10]),
                        }
                        for r in cur.fetchall()
                    ]
                    cur.execute(
                        """
                        SELECT id, match_id, innings, batting, legal_balls, runs, wickets,
                               run_rate, required_run_rate, wicket_flag, observed_at
                        FROM score_updates
                        ORDER BY innings ASC, legal_balls ASC
                        """
                    )
                    score_rows = [
                        {
                            "id": int(r[0]),
                            "match_id": r[1],
                            "innings": int(r[2]),
                            "batting": r[3],
                            "legal_balls": int(r[4]),
                            "runs": int(r[5]),
                            "wickets": int(r[6]),
                            "run_rate": float(r[7]),
                            "required_run_rate": float(r[8]) if r[8] is not None else None,
                            "wicket_flag": bool(r[9]),
                            "observed_at": _iso(r[10]) if isinstance(r[10], datetime) else str(r[10]),
                        }
                        for r in cur.fetchall()
                    ]

        scores_by_match: dict[str, list[dict[str, Any]]] = {}
        for row in score_rows:
            row["overs"] = legal_balls_to_overs(int(row["legal_balls"]))
            row["wicket_flag"] = bool(row["wicket_flag"])
            scores_by_match.setdefault(row["match_id"], []).append(row)

        enriched: list[dict[str, Any]] = []
        for match in match_rows:
            m_scores = scores_by_match.get(match["match_id"], [])
            for s in m_scores:
                if not s.get("batting"):
                    s["batting"] = (
                        match["team_b"]
                        if (int(s["innings"]) == 1 and match.get("target_runs"))
                        else match["team_a"]
                    )
            latest_by_innings: dict[int, dict[str, Any]] = {}
            for s in m_scores:
                latest_by_innings[int(s["innings"])] = s
            innings_list = [latest_by_innings[k] for k in sorted(latest_by_innings)]
            current_score = innings_list[-1] if innings_list else None

            last_dt = datetime.fromisoformat(match["last_updated"].replace("Z", "+00:00"))
            age_seconds = max(0, int((now - last_dt).total_seconds()))
            is_stalled = match["status"] == "stalled" or (
                match["status"] == "live" and age_seconds > threshold
            )

            max_overs = FORMAT_MAX_OVERS.get(
                str(match.get("match_format", "T20")).upper(), 20
            )
            enriched.append(
                {
                    **match,
                    "max_overs": max_overs,
                    "target": match.get("target_runs"),
                    "is_stalled": is_stalled,
                    "seconds_since_update": age_seconds,
                    "innings_scores": innings_list,
                    "current_score": current_score,
                    "score_updates": m_scores,
                    "history": m_scores[-24:],
                }
            )
        return enriched

    def get_match_history(self, match_id: str) -> list[dict[str, Any]]:
        with self.connection() as conn:
            if self.is_sqlite:
                rows = conn.execute(
                    """
                    SELECT * FROM score_updates
                    WHERE match_id = ?
                    ORDER BY innings ASC, legal_balls ASC
                    """,
                    (match_id,),
                ).fetchall()
                out = []
                for r in rows:
                    item = dict(r)
                    item["overs"] = legal_balls_to_overs(int(item["legal_balls"]))
                    item["wicket_flag"] = bool(item["wicket_flag"])
                    out.append(item)
                return out

            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, match_id, innings, batting, legal_balls, runs, wickets,
                           run_rate, required_run_rate, wicket_flag, observed_at
                    FROM score_updates
                    WHERE match_id = %s
                    ORDER BY innings ASC, legal_balls ASC
                    """,
                    (match_id,),
                )
                return [
                    {
                        "id": int(r[0]),
                        "match_id": r[1],
                        "innings": int(r[2]),
                        "batting": r[3],
                        "legal_balls": int(r[4]),
                        "overs": legal_balls_to_overs(int(r[4])),
                        "runs": int(r[5]),
                        "wickets": int(r[6]),
                        "run_rate": float(r[7]),
                        "required_run_rate": float(r[8]) if r[8] is not None else None,
                        "wicket_flag": bool(r[9]),
                        "observed_at": _iso(r[10]) if isinstance(r[10], datetime) else str(r[10]),
                    }
                    for r in cur.fetchall()
                ]

    def get_snapshot_data(self, stale_seconds: int | None = None, batch_limit: int = 40) -> dict[str, Any]:
        """Fetch matches, scores, batches, and stats over a single DB connection."""
        threshold = stale_seconds if stale_seconds is not None else self.settings.stale_match_seconds
        now = _utc_now()
        today = now.date().isoformat()
        limit = self.settings.cricketdata_daily_limit

        with self.connection() as conn:
            if self.is_sqlite:
                match_rows = [
                    dict(r)
                    for r in conn.execute("SELECT * FROM matches ORDER BY last_updated DESC").fetchall()
                ]
                score_rows = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM score_updates ORDER BY innings ASC, legal_balls ASC"
                    ).fetchall()
                ]
                batches = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM batches ORDER BY created_at DESC LIMIT ?", (batch_limit,)
                    ).fetchall()
                ]
                batch_counts = {
                    r["status"]: int(r["cnt"])
                    for r in conn.execute(
                        "SELECT status, COUNT(*) AS cnt FROM batches GROUP BY status"
                    ).fetchall()
                }
                row_b = conn.execute(
                    "SELECT cricketdata_hits FROM api_budget WHERE day = ?", (today,)
                ).fetchone()
                hits = int(row_b["cricketdata_hits"]) if row_b else 0
            else:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT match_id, name, team_a, team_b, venue, status,
                               match_format, target_runs, winner, source_attribution, last_updated
                        FROM matches
                        ORDER BY last_updated DESC
                        """
                    )
                    match_rows = [
                        {
                            "match_id": r[0],
                            "name": r[1],
                            "team_a": r[2],
                            "team_b": r[3],
                            "venue": r[4],
                            "status": r[5],
                            "match_format": r[6],
                            "target_runs": r[7],
                            "winner": r[8],
                            "source_attribution": r[9],
                            "last_updated": _iso(r[10]) if isinstance(r[10], datetime) else str(r[10]),
                        }
                        for r in cur.fetchall()
                    ]
                    cur.execute(
                        """
                        SELECT id, match_id, innings, batting, legal_balls, runs, wickets,
                               run_rate, required_run_rate, wicket_flag, observed_at
                        FROM score_updates
                        ORDER BY innings ASC, legal_balls ASC
                        """
                    )
                    score_rows = [
                        {
                            "id": int(r[0]),
                            "match_id": r[1],
                            "innings": int(r[2]),
                            "batting": r[3],
                            "legal_balls": int(r[4]),
                            "runs": int(r[5]),
                            "wickets": int(r[6]),
                            "run_rate": float(r[7]),
                            "required_run_rate": float(r[8]) if r[8] is not None else None,
                            "wicket_flag": bool(r[9]),
                            "observed_at": _iso(r[10]) if isinstance(r[10], datetime) else str(r[10]),
                        }
                        for r in cur.fetchall()
                    ]
                    cur.execute(
                        """
                        SELECT batch_id, source, file_path, status, retries, error_message,
                               records_total, records_inserted, records_rejected, created_at, updated_at
                        FROM batches ORDER BY created_at DESC LIMIT %s
                        """,
                        (batch_limit,),
                    )
                    batches = [self._pg_batch_row(r) for r in cur.fetchall()]
                    cur.execute("SELECT status, COUNT(*) FROM batches GROUP BY status")
                    batch_counts = {r[0]: int(r[1]) for r in cur.fetchall()}
                    cur.execute(
                        "SELECT cricketdata_hits FROM api_budget WHERE day = %s", (today,)
                    )
                    row_b = cur.fetchone()
                    hits = int(row_b[0]) if row_b else 0

        scores_by_match: dict[str, list[dict[str, Any]]] = {}
        for row in score_rows:
            row["overs"] = legal_balls_to_overs(int(row["legal_balls"]))
            row["wicket_flag"] = bool(row["wicket_flag"])
            scores_by_match.setdefault(row["match_id"], []).append(row)

        enriched: list[dict[str, Any]] = []
        for match in match_rows:
            m_scores = scores_by_match.get(match["match_id"], [])
            for s in m_scores:
                if not s.get("batting"):
                    s["batting"] = (
                        match["team_b"]
                        if (int(s["innings"]) == 1 and match.get("target_runs"))
                        else match["team_a"]
                    )
            latest_by_innings: dict[int, dict[str, Any]] = {}
            for s in m_scores:
                latest_by_innings[int(s["innings"])] = s
            innings_list = [latest_by_innings[k] for k in sorted(latest_by_innings)]
            current_score = innings_list[-1] if innings_list else None

            last_dt = datetime.fromisoformat(match["last_updated"].replace("Z", "+00:00"))
            age_seconds = max(0, int((now - last_dt).total_seconds()))
            is_stalled = match["status"] == "stalled" or (
                match["status"] == "live" and age_seconds > threshold
            )

            max_overs = FORMAT_MAX_OVERS.get(
                str(match.get("match_format", "T20")).upper(), 20
            )
            enriched.append(
                {
                    **match,
                    "max_overs": max_overs,
                    "target": match.get("target_runs"),
                    "is_stalled": is_stalled,
                    "seconds_since_update": age_seconds,
                    "innings_scores": innings_list,
                    "current_score": current_score,
                    "score_updates": m_scores,
                    "history": m_scores[-24:],
                }
            )

        api_budget = {
            "day": today,
            "cricketdata_hits": hits,
            "daily_limit": limit,
            "remaining": max(limit - hits, 0),
            "exhausted": hits >= limit,
        }
        return {
            "matches": enriched,
            "batches": batches,
            "stats": {
                "batch_counts": batch_counts,
                "total_score_rows": len(score_rows),
                "total_matches": len(match_rows),
                "api_budget": api_budget,
            },
        }

    def get_pipeline_stats(self) -> dict[str, Any]:
        with self.connection() as conn:
            if self.is_sqlite:
                batch_counts = {
                    r["status"]: int(r["cnt"])
                    for r in conn.execute(
                        "SELECT status, COUNT(*) AS cnt FROM batches GROUP BY status"
                    ).fetchall()
                }
                score_count = int(
                    conn.execute("SELECT COUNT(*) AS cnt FROM score_updates").fetchone()["cnt"]
                )
                match_count = int(
                    conn.execute("SELECT COUNT(*) AS cnt FROM matches").fetchone()["cnt"]
                )
            else:
                with conn.cursor() as cur:
                    cur.execute("SELECT status, COUNT(*) FROM batches GROUP BY status")
                    batch_counts = {r[0]: int(r[1]) for r in cur.fetchall()}
                    cur.execute("SELECT COUNT(*) FROM score_updates")
                    score_count = int(cur.fetchone()[0])
                    cur.execute("SELECT COUNT(*) FROM matches")
                    match_count = int(cur.fetchone()[0])

        return {
            "batch_counts": batch_counts,
            "total_score_rows": score_count,
            "total_matches": match_count,
            "api_budget": self.get_api_budget(),
        }

    @staticmethod
    def _pg_batch_row(row: tuple[Any, ...]) -> dict[str, Any]:
        return {
            "batch_id": row[0],
            "source": row[1],
            "file_path": row[2],
            "status": row[3],
            "retries": int(row[4]),
            "error_message": row[5],
            "records_total": int(row[6]),
            "records_inserted": int(row[7]),
            "records_rejected": int(row[8]),
            "created_at": _iso(row[9]) if isinstance(row[9], datetime) else str(row[9]),
            "updated_at": _iso(row[10]) if isinstance(row[10], datetime) else str(row[10]),
        }
