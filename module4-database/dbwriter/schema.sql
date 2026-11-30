-- Module 4: PostgreSQL tables for Module 3 metrics
-- Does not modify the existing kol.social_events table.

SET ROLE kol_app;

-- 1. Latest KOL score snapshot
CREATE TABLE IF NOT EXISTS kol.kol_scores (
    kol_id              TEXT PRIMARY KEY,
    platform            TEXT NOT NULL CHECK (platform IN ('bluesky', 'youtube')),
    handle              TEXT,
    followers           BIGINT CHECK (followers IS NULL OR followers >= 0),

    total_events        BIGINT NOT NULL CHECK (total_events >= 0),
    window_events       BIGINT NOT NULL CHECK (window_events >= 0),
    window_minutes      INTEGER NOT NULL CHECK (window_minutes >= 1),

    event_breakdown     JSONB NOT NULL DEFAULT '{}'::jsonb,
    metrics_total       JSONB NOT NULL,
    metrics_window      JSONB NOT NULL,

    engagement_score    DOUBLE PRECISION NOT NULL CHECK (engagement_score >= 0),
    window_score        DOUBLE PRECISION NOT NULL CHECK (window_score >= 0),
    velocity_per_min    DOUBLE PRECISION NOT NULL CHECK (velocity_per_min >= 0),

    top_hashtags        TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    last_event_at       TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kol_scores_updated_at
    ON kol.kol_scores (updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_kol_scores_engagement
    ON kol.kol_scores (engagement_score DESC);


-- 2. Latest keyword / hashtag metric snapshot
CREATE TABLE IF NOT EXISTS kol.keyword_metrics (
    keyword             TEXT PRIMARY KEY,
    is_hashtag          BOOLEAN NOT NULL,

    count               BIGINT NOT NULL CHECK (count >= 0),
    total_count         BIGINT NOT NULL CHECK (total_count >= 0),
    window_minutes      INTEGER NOT NULL CHECK (window_minutes >= 1),
    velocity_per_min    DOUBLE PRECISION CHECK (
        velocity_per_min IS NULL OR velocity_per_min >= 0
    ),

    platforms           JSONB NOT NULL DEFAULT '{}'::jsonb,
    unique_kols         BIGINT NOT NULL CHECK (unique_kols >= 0),
    updated_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_keyword_metrics_count
    ON kol.keyword_metrics (count DESC);

CREATE INDEX IF NOT EXISTS idx_keyword_metrics_updated_at
    ON kol.keyword_metrics (updated_at DESC);

RESET ROLE;
