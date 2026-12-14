CREATE INDEX CONCURRENTLY IF NOT EXISTS social_events_created_idx
    ON kol.social_events (created_at DESC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS social_events_post_topic_labels_idx
    ON kol.social_events USING gin (topic_labels)
    WHERE event_type = 'post';
