-- Apply on the PostgreSQL primary in database kol as kol_admin or kol_app.
BEGIN READ WRITE;
SET LOCAL ROLE kol_app;

-- Marks completed buckets, including buckets with no keyword occurrences.
CREATE TABLE IF NOT EXISTS kol.keyword_hourly_refreshes (
    bucket_start timestamptz PRIMARY KEY CHECK (bucket_start = date_trunc('hour', bucket_start, 'UTC')),
    refreshed_at timestamptz NOT NULL
);

GRANT SELECT ON kol.keyword_hourly_refreshes TO kol_readonly;

COMMIT;
