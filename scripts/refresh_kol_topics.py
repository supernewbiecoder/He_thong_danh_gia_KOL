"""Refresh KOL topic labels from authored posts on the PostgreSQL primary."""

import os

import psycopg

REFRESH_TOPICS = """
WITH posts AS (
    SELECT DISTINCT ON (platform, content_id) platform, kol_id, topic_labels
    FROM kol.social_events
    WHERE event_type = 'post'
      AND created_at BETWEEN statement_timestamp() - interval '90 days' AND statement_timestamp()
      AND kol_id = CASE
          WHEN starts_with(author_id, platform || ':') THEN author_id
          ELSE platform || ':' || author_id
      END
    ORDER BY platform, content_id, ingested_at DESC, stored_at DESC, event_id
), totals AS (
    SELECT platform, kol_id, count(*) AS post_count,
           count(*) FILTER (WHERE topic_labels @> ARRAY['football']) AS football_count,
           count(*) FILTER (WHERE topic_labels @> ARRAY['entertainment']) AS entertainment_count
    FROM posts
    GROUP BY platform, kol_id
    HAVING count(*) >= 3
), labels AS (
    SELECT platform, kol_id, array_remove(ARRAY[
        CASE WHEN football_count >= 3 AND football_count * 10 >= post_count * 3 THEN 'football' END,
        CASE WHEN entertainment_count >= 3 AND entertainment_count * 10 >= post_count * 3 THEN 'entertainment' END
    ], NULL) AS topic_labels
    FROM totals
)
UPDATE kol.kol_scores AS scores
SET topic_labels = labels.topic_labels
FROM labels
WHERE scores.platform = labels.platform AND scores.kol_id = labels.kol_id
  AND scores.topic_labels IS DISTINCT FROM labels.topic_labels
"""


def refresh_topics(conn: psycopg.Connection) -> int:
    with conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '10s'")
        conn.execute("SET LOCAL statement_timeout = '3min'")
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('kol.kol_scores.topic_labels'), 0)")
        # KOLs with too few recent authored posts keep their previous labels.
        return conn.execute(REFRESH_TOPICS).rowcount


def main() -> None:
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise SystemExit("Set DATABASE_URL to the PostgreSQL primary using kol_app.")
    with psycopg.connect(
        dsn, autocommit=True, target_session_attrs="read-write", application_name="kol-topic-refresh",
    ) as conn:
        updated = refresh_topics(conn)
    print(f"Refreshed KOL topic labels: {updated} changed")


if __name__ == "__main__":
    main()
