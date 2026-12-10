CREATE INDEX CONCURRENTLY IF NOT EXISTS social_events_keyword_text_idx
    ON kol.social_events USING gin (to_tsvector('simple'::regconfig, text))
    WHERE event_type IN ('post', 'comment', 'reply');
