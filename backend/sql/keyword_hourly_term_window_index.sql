-- Run on the PostgreSQL primary in autocommit mode.
-- Look up KOLs for the shortlisted terms without scanning the whole hourly window again.
CREATE INDEX CONCURRENTLY IF NOT EXISTS keyword_hourly_counts_term_window_idx
    ON kol.keyword_hourly_counts (topic, keyword, is_hashtag, bucket_start)
    INCLUDE (platform, kol_id);
