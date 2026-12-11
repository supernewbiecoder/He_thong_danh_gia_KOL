from __future__ import annotations

from typing import Any

import psycopg
from psycopg import sql

from processor.tokenizer import STOPWORDS


def topic_filter(topic: str | None) -> sql.SQL:
    if topic is None:
        return sql.SQL("")
    return sql.SQL("""
        AND (
            events.topic_labels @> ARRAY[%(topic)s]::text[]
            OR (
                events.event_type IN ('comment', 'reply', 'like', 'repost')
                AND EXISTS (
                    SELECT 1
                    FROM kol.social_events AS post
                    WHERE post.platform = events.platform
                      AND post.event_type = 'post'
                      AND post.content_id = COALESCE(events.root_id, CASE
                          WHEN events.platform = 'youtube' AND events.event_type = 'reply' THEN (
                              SELECT parent.parent_id
                              FROM kol.social_events AS parent
                              WHERE parent.platform = events.platform
                                AND parent.content_id = events.parent_id
                                AND parent.event_type = 'comment'
                              LIMIT 1
                          )
                          ELSE events.parent_id
                      END)
                      AND post.topic_labels @> ARRAY[%(topic)s]::text[]
                )
            )
        )
    """)


class DashboardRepository:
    """Read-only SQL queries for the dashboard's existing tables."""

    def __init__(self, connection: psycopg.Connection[Any]) -> None:
        self.connection = connection

    def summary(self, platform: str | None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        rows = self.connection.execute(
            """
            SELECT platform, COUNT(*) AS kols, COALESCE(SUM(total_events), 0) AS events,
                   COALESCE(SUM(engagement_score), 0) AS engagement_score,
                   COALESCE(SUM(window_events), 0) AS window_events,
                   COALESCE(SUM(velocity_per_min), 0) AS velocity_per_min
            FROM kol.kol_scores
            WHERE (%s::text IS NULL OR platform = %s::text)
            GROUP BY GROUPING SETS ((platform), ())
            ORDER BY GROUPING(platform) DESC, platform
            """, (platform, platform),
        ).fetchall()
        score, *platform_rows = rows
        platforms = [{key: row[key] for key in ("platform", "kols", "events")} for row in platform_rows]
        return score, platforms

    def list_kols(
        self, period: int, platform: str | None, search: str, order: str, limit: int, offset: int,
        *, topic: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        search = search.strip()
        rows = self.connection.execute(
            sql.SQL("""
            WITH activity AS (
                SELECT platform, kol_id, COUNT(*) AS period_events
                FROM kol.social_events AS events
                WHERE created_at >= statement_timestamp() - make_interval(mins => %(period)s)
                  AND created_at <= statement_timestamp()
                  AND (%(platform)s::text IS NULL OR platform = %(platform)s)
                  {topic_filter}
                GROUP BY platform, kol_id
            ), matching AS (
                SELECT scores.kol_id, activity.period_events, scores.{order} AS ranking_value
                FROM kol.kol_scores AS scores
                JOIN activity USING (platform, kol_id)
                WHERE (%(search)s::text = '' OR scores.kol_id ILIKE %(pattern)s
                       OR COALESCE(scores.handle, '') ILIKE %(pattern)s)
            ), page AS (
                SELECT kol_id, period_events, ranking_value
                FROM matching
                ORDER BY ranking_value DESC NULLS LAST, kol_id
                LIMIT %(limit)s OFFSET %(offset)s
            ), totals AS (
                SELECT COUNT(*) AS matching_count FROM matching
            )
            SELECT scores.kol_id, scores.platform, scores.handle, scores.followers,
                   scores.total_events, scores.window_events, scores.window_minutes,
                   scores.event_breakdown, scores.metrics_total, scores.metrics_window,
                   scores.engagement_score, scores.window_score, scores.velocity_per_min,
                   scores.top_hashtags, scores.last_event_at, scores.updated_at,
                   page.period_events, totals.matching_count
            FROM totals
            LEFT JOIN page ON TRUE
            LEFT JOIN kol.kol_scores AS scores ON scores.kol_id = page.kol_id
            ORDER BY page.ranking_value DESC NULLS LAST, page.kol_id
            """).format(order=sql.Identifier(order), topic_filter=topic_filter(topic)),
            {"period": period, "platform": platform, "search": search,
             "pattern": f"%{search}%", "limit": limit, "offset": offset, "topic": topic},
        ).fetchall()
        total = rows[0]["matching_count"]
        items = [row for row in rows if row["kol_id"] is not None]
        for row in items:
            del row["matching_count"]
        return items, total

    def get_kol(self, kol_id: str) -> dict[str, Any] | None:
        return self.connection.execute(
            "SELECT * FROM kol.kol_scores WHERE kol_id = %s", (kol_id,)
        ).fetchone()

    def history(self, kol_id: str, days: int) -> list[dict[str, Any]]:
        return self.connection.execute(
            """
            SELECT bucket, engagement_score, window_score, velocity_per_min, total_events
            FROM kol.kol_score_history
            WHERE kol_id = %s AND bucket >= now() - (%s * interval '1 day')
            ORDER BY bucket
            """, (kol_id, days),
        ).fetchall()

    def keywords(
        self, search: str, limit: int, period: int, platform: str | None, kind: str,
        *, topic: str | None = None,
    ) -> list[dict[str, Any]]:
        return self.connection.execute(
            sql.SQL("""
            WITH occurrences AS MATERIALIZED (
                SELECT events.kol_id, events.platform, terms.keyword, terms.is_hashtag
                FROM kol.social_events AS events
                CROSS JOIN LATERAL (
                    SELECT DISTINCT lower(ltrim(btrim(tag), '#')) AS keyword, true AS is_hashtag
                    FROM unnest(events.hashtags || events.tags) AS tags(tag)
                    WHERE %(kind)s <> 'keyword'
                    UNION ALL
                    SELECT word, false
                    FROM unnest(tsvector_to_array(to_tsvector('simple', regexp_replace(
                        events.text, '(https?://|www[.])[^[:space:]]+|[@#][[:alnum:]_.-]+', ' ', 'gi'
                    )))) AS words(word)
                    WHERE %(kind)s <> 'hashtag' AND char_length(word) BETWEEN 3 AND 32
                      AND word ~ '[[:alpha:]]' AND word <> ALL (%(stopwords)s::text[])
                ) AS terms
                WHERE events.created_at BETWEEN statement_timestamp() - make_interval(mins => %(period)s)
                                            AND statement_timestamp()
                  AND (%(platform)s::text IS NULL OR events.platform = %(platform)s)
                  AND events.event_type IN ('post', 'comment', 'reply')
                  {topic_filter}
                  AND char_length(terms.keyword) >= 2 AND terms.keyword !~ '^[0-9]+$'
                  AND (%(pattern)s::text IS NULL OR terms.keyword ILIKE %(pattern)s)
            ), popular AS (
                SELECT keyword, is_hashtag, COUNT(*) AS count
                FROM occurrences GROUP BY keyword, is_hashtag
                ORDER BY count DESC, keyword, is_hashtag DESC LIMIT %(limit)s
            )
            SELECT popular.keyword, popular.is_hashtag, popular.count, saved.total_count,
                   %(period)s AS window_minutes,
                   round(popular.count::numeric / %(period)s, 4) AS velocity_per_min,
                   jsonb_build_object(
                       'bluesky', COUNT(*) FILTER (WHERE occurrences.platform = 'bluesky'),
                       'youtube', COUNT(*) FILTER (WHERE occurrences.platform = 'youtube')
                   ) AS platforms,
                   COUNT(DISTINCT occurrences.kol_id) AS unique_kols, statement_timestamp() AS updated_at
            FROM popular
            JOIN occurrences USING (keyword, is_hashtag)
            LEFT JOIN kol.keyword_metrics AS saved ON saved.keyword = popular.keyword
                                                  AND saved.is_hashtag = popular.is_hashtag
                                                  AND %(topic)s::text IS NULL
            GROUP BY popular.keyword, popular.is_hashtag, popular.count, saved.total_count
            ORDER BY popular.count DESC, popular.keyword, popular.is_hashtag DESC
            """).format(topic_filter=topic_filter(topic)),
            {"period": period, "platform": platform, "limit": limit, "kind": kind, "topic": topic,
             "pattern": f"%{search.strip()}%" if search.strip() else None, "stopwords": sorted(STOPWORDS)},
        ).fetchall()

    def keyword_kols(
        self, keyword: str, is_hashtag: bool, period: int, platform: str | None, *, topic: str | None = None,
    ) -> list[dict[str, Any]]:
        if is_hashtag:
            match = sql.SQL("""(events.hashtags @> ARRAY[%(keyword)s]::text[]
                OR events.tags @> ARRAY[%(keyword)s]::text[]
                OR (events.platform = 'youtube' AND EXISTS (
                    SELECT 1 FROM unnest(events.tags) AS tag(value)
                    WHERE lower(ltrim(btrim(tag.value), '#')) = %(keyword)s
                )))""")
        else:
            match = sql.SQL("to_tsvector('simple', events.text) @@ phraseto_tsquery('simple', %(keyword)s)")
        return self.connection.execute(
            sql.SQL("""
            WITH matches AS (
                SELECT events.platform, events.kol_id, COUNT(*) AS matching_events
                FROM kol.social_events AS events
                WHERE events.created_at BETWEEN statement_timestamp() - make_interval(mins => %(period)s)
                                            AND statement_timestamp()
                  AND (%(platform)s::text IS NULL OR events.platform = %(platform)s)
                  AND events.event_type IN ('post', 'comment', 'reply')
                  {topic_filter}
                  AND {match}
                GROUP BY events.platform, events.kol_id
            )
            SELECT scores.kol_id, scores.platform, scores.handle, matches.matching_events, scores.engagement_score
            FROM matches
            JOIN kol.kol_scores AS scores USING (platform, kol_id)
            ORDER BY matches.matching_events DESC, scores.engagement_score DESC, scores.kol_id
            LIMIT 10
            """).format(match=match, topic_filter=topic_filter(topic)),
            {"keyword": keyword, "period": period, "platform": platform, "topic": topic},
        ).fetchall()

    def platform_breakdown(self) -> list[dict[str, Any]]:
        return self.connection.execute(
            """
            SELECT platform, COUNT(*) AS kols, COALESCE(SUM(total_events), 0) AS events,
                   COALESCE(SUM(engagement_score), 0) AS engagement_score
            FROM kol.kol_scores GROUP BY platform ORDER BY platform
            """
        ).fetchall()
