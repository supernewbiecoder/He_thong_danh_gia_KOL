-- Apply on the PostgreSQL primary in database kol as kol_admin or kol_app.
BEGIN READ WRITE;
SET LOCAL ROLE kol_app;

-- Counts for dashboard time filters. The 'all' topic includes every matching event once.
CREATE TABLE IF NOT EXISTS kol.keyword_hourly_counts (
    bucket_start  timestamptz NOT NULL CHECK (bucket_start = date_trunc('hour', bucket_start, 'UTC')),
    topic         text        NOT NULL,
    platform      text        NOT NULL,
    keyword       text        NOT NULL,
    is_hashtag    boolean     NOT NULL,
    kol_id        text        NOT NULL,
    event_count   bigint      NOT NULL CHECK (event_count > 0),
    PRIMARY KEY (bucket_start, topic, platform, keyword, is_hashtag, kol_id)
);

GRANT SELECT ON kol.keyword_hourly_counts TO kol_readonly;

COMMIT;
