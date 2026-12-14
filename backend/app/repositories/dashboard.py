from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from psycopg import sql


RECENT_EVENTS = sql.SQL("""
    events.created_at BETWEEN statement_timestamp() - make_interval(mins => %(period)s)
                          AND statement_timestamp()
""")
ROOT_POST_CONTENT_ID = sql.SQL("""
    COALESCE(events.root_id, CASE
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
""")


def scoped_events(
    topic: str | None, *, text_only: bool = False, time_filter: sql.Composable = RECENT_EVENTS,
) -> sql.Composed:
    scope = sql.SQL("""
        SELECT events.*
        FROM kol.social_events AS events
        WHERE {time_filter}
          AND (%(platform)s::text IS NULL OR events.platform = %(platform)s)
        {text_filter}
    """).format(
        time_filter=time_filter,
        text_filter=sql.SQL("AND events.event_type IN ('post', 'comment', 'reply')" if text_only else ""),
    )
    if topic is None:
        return scope

    # A disjoint UNION lets PostgreSQL use the post label index and plan the inherited
    # matches as a semi-join. The latter counts each event once even if a post has duplicates.
    return sql.SQL("""
        {scope}
          AND events.event_type = 'post'
          AND events.topic_labels @> ARRAY[%(topic)s]::text[]
        UNION ALL
        {scope}
          AND events.event_type IN ('comment', 'reply', 'like', 'repost')
          AND EXISTS (
              SELECT 1
              FROM kol.social_events AS post
              WHERE post.platform = events.platform
                AND post.event_type = 'post'
                AND post.topic_labels @> ARRAY[%(topic)s]::text[]
                AND post.content_id = {root_post_content_id}
          )
    """).format(scope=scope, root_post_content_id=ROOT_POST_CONTENT_ID)


def keyword_occurrences(events_scope: sql.Composable) -> sql.Composed:
    return sql.SQL("""
        SELECT events.event_id, events.kol_id, events.platform, terms.keyword, terms.is_hashtag
        FROM ({events_scope}) AS events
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
        WHERE char_length(terms.keyword) >= 2 AND terms.keyword !~ '^[0-9]+$'
          AND (%(pattern)s::text IS NULL OR terms.keyword ILIKE %(pattern)s)
    """).format(events_scope=events_scope)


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
        *, topic: str = "all", include_summary: bool = False,
    ) -> tuple[list[dict[str, Any]], int, dict[str, Any] | None]:
        search = search.strip()
        filters = sql.SQL("""
            WHERE (%(platform)s::text IS NULL OR scores.platform = %(platform)s)
              AND (%(topic)s = 'all' OR scores.topic_labels @> ARRAY[%(topic)s]::text[])
              AND (%(period)s = 0 OR scores.last_event_at BETWEEN
                   statement_timestamp() - make_interval(mins => %(period)s) AND statement_timestamp())
              AND (%(search)s = '' OR scores.kol_id ILIKE %(pattern)s OR scores.handle ILIKE %(pattern)s)
        """)
        baseline = sql.SQL("")
        history = sql.SQL("")
        score_change = sql.SQL("scores.engagement_score")
        event_change = sql.SQL("scores.total_events::bigint")
        missing_baseline = sql.SQL("FALSE")
        needs_baseline = period > 0 and (order == "score_growth" or include_summary)
        if needs_baseline and period == 30:
            history = sql.SQL("""
                LEFT JOIN LATERAL (
                    SELECT point.kol_id,
                           ARRAY[extract(epoch FROM point.bucket)::double precision,
                                 point.engagement_score, point.total_events] AS snapshot
                    FROM kol.kol_score_history AS point
                    WHERE point.kol_id = scores.kol_id
                      AND point.bucket <= statement_timestamp() - make_interval(mins => %(period)s)
                    ORDER BY point.bucket DESC
                    LIMIT 1
                ) AS baseline ON TRUE
            """)
        elif needs_baseline:
            baseline = sql.SQL("""
                baseline AS (
                    SELECT kol_id,
                           -- The first element selects the latest snapshot. The rest carry its counters.
                           max(ARRAY[extract(epoch FROM bucket)::double precision, engagement_score, total_events])
                               AS snapshot
                    FROM kol.kol_score_history
                    JOIN (
                        SELECT scores.kol_id
                        FROM kol.kol_scores AS scores
                        {filters}
                    ) AS eligible USING (kol_id)
                    WHERE bucket <= statement_timestamp() - make_interval(mins => %(period)s)
                    GROUP BY kol_id
                ),
            """).format(filters=filters)
            history = sql.SQL("LEFT JOIN baseline ON baseline.kol_id = scores.kol_id")
        if needs_baseline:
            score_change = sql.SQL("scores.engagement_score - coalesce(baseline.snapshot[2], 0)")
            event_change = sql.SQL("greatest(scores.total_events::bigint - coalesce(baseline.snapshot[3]::bigint, 0), 0)")
            missing_baseline = sql.SQL("baseline.kol_id IS NULL")
        ranking_value = sql.Identifier("scores", order)
        score_growth = sql.SQL("NULL::double precision")
        if order == "score_growth":
            score_growth = sql.SQL("page.ranking_value")
            ranking_value = score_change
        summary_columns = sql.SQL("")
        summary_aggregate = sql.SQL("NULL::jsonb")
        if include_summary:
            summary_columns = sql.SQL(", {events} AS events, {score} AS score, {missing} AS missing").format(
                events=event_change, score=score_change, missing=missing_baseline,
            )
            summary_aggregate = sql.SQL("""
                jsonb_build_object(
                    'events', coalesce(sum(events), 0),
                    'engagement_score', coalesce(sum(score), 0),
                    'missing_baseline_kols', count(*) FILTER (WHERE missing)
                )
            """)
        rows = self.connection.execute(
            sql.SQL("""
            WITH {baseline} matching AS MATERIALIZED (
                SELECT scores.kol_id, {ranking_value} AS ranking_value {summary_columns}
                FROM kol.kol_scores AS scores
                {history}
                {filters}
            ), page AS (
                SELECT kol_id, ranking_value
                FROM matching
                ORDER BY ranking_value DESC NULLS LAST, kol_id
                LIMIT %(limit)s OFFSET %(offset)s
            ), totals AS (
                SELECT COUNT(*) AS matching_count, {summary_aggregate} AS summary FROM matching
            )
            SELECT scores.kol_id, scores.platform, scores.handle, scores.followers,
                   scores.total_events, scores.window_events, scores.window_minutes,
                   scores.event_breakdown, scores.metrics_total, scores.metrics_window,
                   scores.engagement_score, scores.window_score, scores.velocity_per_min,
                   scores.top_hashtags, scores.topic_labels, scores.last_event_at, scores.updated_at,
                   {score_growth} AS score_growth, totals.matching_count, totals.summary
            FROM totals
            LEFT JOIN page ON TRUE
            LEFT JOIN kol.kol_scores AS scores ON scores.kol_id = page.kol_id
            ORDER BY page.ranking_value DESC NULLS LAST, page.kol_id
            """).format(
                baseline=baseline, ranking_value=ranking_value, history=history, score_growth=score_growth,
                summary_columns=summary_columns, summary_aggregate=summary_aggregate, filters=filters,
            ),
            {"period": period, "platform": platform, "topic": topic, "limit": limit, "offset": offset,
             "search": search, "pattern": f"%{search}%"},
            # The best history access path varies with the selected period and filters.
            prepare=False if needs_baseline else None,
        ).fetchall()
        total = rows[0]["matching_count"]
        summary = rows[0]["summary"]
        items = [row for row in rows if row["kol_id"] is not None]
        for row in items:
            del row["matching_count"]
            del row["summary"]
        return items, total, summary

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

    def keyword_window_end(
        self, period: int, window_end: datetime | None = None, *, allow_partial: bool = False,
    ) -> datetime | None:
        row = self.connection.execute("""
            WITH bounds AS (
                SELECT coalesce(%(window_end)s::timestamptz, max(bucket_start) + interval '1 hour') AS window_end
                FROM kol.keyword_hourly_refreshes
                WHERE bucket_start < date_trunc('hour', statement_timestamp(), 'UTC')
            )
            SELECT bounds.window_end
            FROM bounds
            JOIN kol.keyword_hourly_refreshes AS refresh
              ON refresh.bucket_start >= bounds.window_end - make_interval(mins => %(period)s)
             AND refresh.bucket_start < bounds.window_end
            WHERE bounds.window_end <= date_trunc('hour', statement_timestamp(), 'UTC')
            GROUP BY bounds.window_end
            HAVING count(*) >= %(minimum_hours)s
        """, {"window_end": window_end, "period": period,
              "minimum_hours": 1 if allow_partial else period // 60}).fetchone()
        return row["window_end"].astimezone(timezone.utc) if row is not None else None

    def keywords(
        self, search: str, limit: int, period: int, platform: str | None, kind: str,
        *, window_end: datetime, topic: str, compare_previous: bool = False,
    ) -> list[dict[str, Any]]:
        search = search.strip()
        source = sql.SQL("""
            SELECT bucket_start, platform, keyword, is_hashtag, kol_id, event_count
            FROM kol.keyword_hourly_counts
            WHERE bucket_start >= {start} AND bucket_start < %(window_end)s
              AND topic = %(topic)s
              AND (%(platform)s::text IS NULL OR platform = %(platform)s)
              AND (%(is_hashtag)s::boolean IS NULL OR is_hashtag = %(is_hashtag)s)
              AND (%(pattern)s::text IS NULL OR keyword ILIKE %(pattern)s)
        """)
        previous_count = sql.SQL("NULL::bigint")
        prior_sort = sql.SQL("")
        result_sort = sql.SQL("")
        if compare_previous:
            previous_count = sql.SQL("coalesce(sum(event_count) FILTER (WHERE bucket_start < %(window_start)s), 0)::bigint")
            prior_sort = sql.SQL("(count - previous_count) DESC, ")
            result_sort = sql.SQL("popular.count_growth DESC, ")
        return self.connection.execute(sql.SQL("""
            WITH counts AS (
                SELECT keyword, is_hashtag,
                       sum(event_count) FILTER (WHERE bucket_start >= %(window_start)s)::bigint AS count,
                       {previous_count} AS previous_count,
                       sum(event_count) FILTER (WHERE bucket_start >= %(window_start)s AND platform = 'bluesky') AS bluesky_count,
                       sum(event_count) FILTER (WHERE bucket_start >= %(window_start)s AND platform = 'youtube') AS youtube_count
                FROM ({ranking_source}) AS samples
                GROUP BY keyword, is_hashtag
            ), popular AS MATERIALIZED (
                SELECT *, count - previous_count AS count_growth
                FROM counts
                WHERE count > 0
                ORDER BY {prior_sort} count DESC, keyword, is_hashtag DESC LIMIT %(limit)s
            )
            SELECT popular.keyword, popular.is_hashtag, popular.count, saved.total_count,
                   popular.previous_count, popular.count_growth,
                   %(period)s AS window_minutes,
                   round(popular.count::numeric / %(period)s, 4) AS velocity_per_min,
                   jsonb_build_object('bluesky', coalesce(popular.bluesky_count, 0),
                                      'youtube', coalesce(popular.youtube_count, 0)) AS platforms,
                   matched.unique_kols, %(window_end)s AS updated_at
            FROM popular
            CROSS JOIN LATERAL (
                SELECT count(DISTINCT samples.kol_id) AS unique_kols
                FROM ({source}) AS samples
                WHERE samples.keyword = popular.keyword AND samples.is_hashtag = popular.is_hashtag
            ) AS matched
            LEFT JOIN kol.keyword_metrics AS saved ON saved.keyword = popular.keyword
                                                  AND saved.is_hashtag = popular.is_hashtag AND %(topic)s = 'all'
            ORDER BY {result_sort} popular.count DESC, popular.keyword, popular.is_hashtag DESC
            """).format(
                ranking_source=source.format(start=sql.Placeholder("ranking_start")),
                source=source.format(start=sql.Placeholder("window_start")),
                previous_count=previous_count, prior_sort=prior_sort, result_sort=result_sort,
            ), {
                "period": period, "window_end": window_end,
                "window_start": window_end - timedelta(minutes=period), "topic": topic,
                "ranking_start": window_end - timedelta(minutes=period * (2 if compare_previous else 1)),
                "platform": platform, "is_hashtag": {"all": None, "hashtag": True, "keyword": False}[kind],
                "pattern": f"%{search}%" if search else None, "limit": limit,
            },
        ).fetchall()

    def keyword_kols(
        self, keyword: str, is_hashtag: bool, period: int, platform: str | None,
        *, window_end: datetime, topic: str,
    ) -> list[dict[str, Any]]:
        return self.connection.execute("""
            WITH matches AS (
                SELECT hourly.platform, hourly.kol_id, sum(hourly.event_count)::bigint AS matching_events
                FROM kol.keyword_hourly_counts AS hourly
                WHERE hourly.topic = %(topic)s
                  AND hourly.keyword = %(keyword)s AND hourly.is_hashtag = %(is_hashtag)s
                  AND hourly.bucket_start >= %(window_start)s AND hourly.bucket_start < %(window_end)s
                  AND (%(platform)s::text IS NULL OR hourly.platform = %(platform)s)
                GROUP BY hourly.platform, hourly.kol_id
            )
            SELECT scores.kol_id, scores.platform, scores.handle, matches.matching_events, scores.engagement_score
            FROM matches
            JOIN kol.kol_scores AS scores USING (platform, kol_id)
            ORDER BY matches.matching_events DESC, scores.engagement_score DESC, scores.kol_id
            LIMIT 10
            """, {"keyword": keyword, "is_hashtag": is_hashtag, "platform": platform, "topic": topic,
                  "window_start": window_end - timedelta(minutes=period), "window_end": window_end},
        ).fetchall()

    def platform_breakdown(self) -> list[dict[str, Any]]:
        return self.connection.execute(
            """
            SELECT platform, COUNT(*) AS kols, COALESCE(SUM(total_events), 0) AS events,
                   COALESCE(SUM(engagement_score), 0) AS engagement_score
            FROM kol.kol_scores GROUP BY platform ORDER BY platform
            """
        ).fetchall()
