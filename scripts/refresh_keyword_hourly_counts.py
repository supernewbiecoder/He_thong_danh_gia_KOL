"""Refresh completed UTC hours in the dashboard's keyword rollup on the primary."""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone

import psycopg
from psycopg import sql

from backend.app.repositories.dashboard import ROOT_POST_CONTENT_ID, keyword_occurrences, scoped_events
from processor.tokenizer import STOPWORDS

HOUR = timedelta(hours=1)
EVENTS_IN_HOUR = sql.SQL("events.created_at >= %(start)s AND events.created_at < %(end)s")
REFRESH_COUNTS = sql.SQL("""
    WITH hourly_events AS MATERIALIZED ({hourly_events}),
    occurrences AS MATERIALIZED ({occurrences}),
    event_topics AS MATERIALIZED (
        SELECT events.event_id, CASE
            WHEN events.event_type = 'post' THEN events.topic_labels
            ELSE ARRAY(
                SELECT DISTINCT label
                FROM kol.social_events AS post
                CROSS JOIN LATERAL unnest(post.topic_labels) AS labels(label)
                WHERE post.platform = events.platform
                  AND post.content_id = {root_post_content_id}
                  AND post.event_type = 'post'
            )
        END AS topics
        FROM hourly_events AS events
    ),
    scoped_terms AS (
        SELECT 'all' AS topic, platform, keyword, is_hashtag, kol_id FROM occurrences
        UNION ALL
        SELECT topic, platform, keyword, is_hashtag, kol_id
        FROM occurrences JOIN event_topics USING (event_id)
        CROSS JOIN LATERAL unnest(event_topics.topics) AS labels(topic)
        WHERE topic IN ('football', 'entertainment')
    )
    INSERT INTO kol.keyword_hourly_counts (
        bucket_start, topic, platform, keyword, is_hashtag, kol_id, event_count
    )
    SELECT %(start)s, topic, platform, keyword, is_hashtag, kol_id, count(*)
    FROM scoped_terms
    GROUP BY topic, platform, keyword, is_hashtag, kol_id
""").format(
    hourly_events=scoped_events(None, text_only=True, time_filter=EVENTS_IN_HOUR),
    occurrences=keyword_occurrences(sql.SQL("SELECT * FROM hourly_events")),
    root_post_content_id=ROOT_POST_CONTENT_ID,
)


def refresh_hour(conn: psycopg.Connection, start: datetime, *, missing_only: bool) -> int | None:
    with conn.transaction():
        conn.execute("SET LOCAL statement_timeout = '90s'")
        # Serialize updates to this bucket, including the first refresh of an empty bucket.
        hour_number = int(start.timestamp()) // 3600
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('kol.keyword_hourly_counts'), %s)", (hour_number,))
        if missing_only and conn.execute(
            "SELECT 1 FROM kol.keyword_hourly_refreshes WHERE bucket_start = %s", (start,),
        ).fetchone():
            return None

        conn.execute("DELETE FROM kol.keyword_hourly_counts WHERE bucket_start = %s", (start,))
        cursor = conn.execute(REFRESH_COUNTS, {
            "start": start, "end": start + HOUR, "platform": None, "kind": "all",
            "pattern": None, "stopwords": sorted(STOPWORDS),
        })
        rows = cursor.rowcount
        conn.execute("""
            INSERT INTO kol.keyword_hourly_refreshes (bucket_start, refreshed_at)
            VALUES (%s, statement_timestamp())
            ON CONFLICT (bucket_start) DO UPDATE SET refreshed_at = EXCLUDED.refreshed_at
        """, (start,))
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hours", type=int, default=3, help="Number of most recent completed hours to refresh")
    parser.add_argument("--missing-only", action="store_true", help="Skip hours with a completed refresh")
    parser.add_argument(
        "--refresh-recent-hours", type=int, default=0,
        help="With --missing-only, rebuild this many recent completed hours even if they were already refreshed",
    )
    parser.add_argument("--host", help="Override the host in DATABASE_URL")
    args = parser.parse_args()
    if args.hours <= 0:
        parser.error("--hours must be positive")
    if not 0 <= args.refresh_recent_hours <= args.hours:
        parser.error("--refresh-recent-hours must be between 0 and --hours")
    if args.refresh_recent_hours and not args.missing_only:
        parser.error("--refresh-recent-hours requires --missing-only")
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("set DATABASE_URL to a writable connection to the PostgreSQL primary")

    refreshed = rows = 0
    with psycopg.connect(
        dsn, host=args.host, autocommit=True, target_session_attrs="read-write",
        application_name="kol-keyword-hourly-refresh",
    ) as conn:
        current_hour, = conn.execute("SELECT date_trunc('hour', statement_timestamp(), 'UTC')").fetchone()
        current_hour = current_hour.astimezone(timezone.utc)
        for offset in range(1, args.hours + 1):
            start = current_hour - offset * HOUR
            missing_only = args.missing_only and offset > args.refresh_recent_hours
            try:
                inserted = refresh_hour(conn, start, missing_only=missing_only)
            except psycopg.Error as exc:
                parser.exit(1, f"Refresh failed at {start.isoformat()}: {exc.diag.message_primary or type(exc).__name__}\n")
            if inserted is not None:
                refreshed += 1
                rows += inserted
            if offset % 12 == 0 or offset == args.hours:
                print(f"Checked {offset}/{args.hours} hours; refreshed {refreshed}, wrote {rows} rows", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
