-- Cricket Live Hub - Supabase PostgreSQL Schema
-- Matches Proposal Section 6: batches, api_budget, matches, score_updates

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
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_batches_status_created
    ON batches (status, created_at DESC);

CREATE TABLE IF NOT EXISTS api_budget (
    day DATE PRIMARY KEY,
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
    last_updated TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_matches_status_updated
    ON matches (status, last_updated DESC);

CREATE TABLE IF NOT EXISTS score_updates (
    id BIGSERIAL PRIMARY KEY,
    match_id TEXT NOT NULL REFERENCES matches(match_id) ON DELETE CASCADE,
    innings INTEGER NOT NULL DEFAULT 1,
    batting TEXT,
    legal_balls INTEGER NOT NULL,
    runs INTEGER NOT NULL,
    wickets INTEGER NOT NULL,
    run_rate DOUBLE PRECISION NOT NULL,
    required_run_rate DOUBLE PRECISION,
    wicket_flag BOOLEAN NOT NULL DEFAULT FALSE,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_score_updates_match_innings_balls UNIQUE (match_id, innings, legal_balls)
);

ALTER TABLE score_updates ADD COLUMN IF NOT EXISTS batting TEXT;

CREATE INDEX IF NOT EXISTS idx_score_updates_match_observed
    ON score_updates (match_id, innings, legal_balls DESC);
