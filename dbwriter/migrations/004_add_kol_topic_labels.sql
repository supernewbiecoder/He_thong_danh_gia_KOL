-- Apply on the PostgreSQL primary in database kol as kol_admin or kol_app.
BEGIN READ WRITE;
SET LOCAL ROLE kol_app;
SET LOCAL lock_timeout = '10s';

ALTER TABLE kol.kol_scores
    ADD COLUMN IF NOT EXISTS topic_labels text[] NOT NULL DEFAULT '{}';

COMMIT;
