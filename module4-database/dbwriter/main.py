"""Module 4: Kafka DB Writer for PostgreSQL.

Consumes raw social events and aggregated metrics from Kafka.
Uses at-least-once delivery: Kafka offsets are committed only after
PostgreSQL writes and DLQ deliveries have succeeded.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Consumer, KafkaError, Producer

LOG = logging.getLogger("kol.dbwriter")
STOP = False
SCHEMA_FILE = Path(__file__).with_name("schema.sql")

RAW_TOPICS = {"kol.raw.bluesky", "kol.raw.youtube"}
KOL_SCORE_TOPIC = "kol.metrics.kol-scores"
KEYWORD_TOPIC = "kol.metrics.keywords"

REQUIRED_EVENT_FIELDS = (
    "event_id", "platform", "event_type", "content_id",
    "kol_id", "created_at", "ingested_at",
)

KOL_SCORE_REQUIRED = (
    "kol_id", "platform", "total_events", "window_events",
    "window_minutes", "metrics_total", "metrics_window",
    "engagement_score", "window_score", "velocity_per_min",
    "updated_at",
)

KEYWORD_REQUIRED = (
    "keyword", "is_hashtag", "count", "total_count",
    "window_minutes", "platforms", "unique_kols", "updated_at",
)

METRIC_KEYS = ("likes", "shares", "comments", "views")


# ---------------------------------------------------------------------
# SQL: raw social events – giữ nguyên cấu trúc từ Module 3
# ---------------------------------------------------------------------

INSERT_EVENT_SQL = """
INSERT INTO kol.social_events (
    event_id, platform, event_type, content_id, parent_id, kol_id,
    author_id, author_handle, author_name, author_followers,
    text, hashtags, mentions, tags, metrics, lang, default_language, category_id,
    root_id, cid, rev, links, facets, media, topics, content_details,
    live_viewers, author_videos, author_total_views,
    created_at, ingested_at, collector, collector_version
) VALUES (
    %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s, %s
)
ON CONFLICT (event_id) DO UPDATE SET
    text               = EXCLUDED.text,
    hashtags           = EXCLUDED.hashtags,
    mentions           = EXCLUDED.mentions,
    tags               = EXCLUDED.tags,
    metrics            = EXCLUDED.metrics,
    topics             = EXCLUDED.topics,
    media              = EXCLUDED.media,
    facets             = EXCLUDED.facets,
    content_details    = EXCLUDED.content_details,
    cid                = EXCLUDED.cid,
    rev                = EXCLUDED.rev,
    live_viewers       = EXCLUDED.live_viewers,
    author_followers   = COALESCE(EXCLUDED.author_followers, kol.social_events.author_followers),
    author_videos      = COALESCE(EXCLUDED.author_videos, kol.social_events.author_videos),
    author_total_views = COALESCE(EXCLUDED.author_total_views, kol.social_events.author_total_views),
    ingested_at        = EXCLUDED.ingested_at
"""


# ---------------------------------------------------------------------
# SQL: KOL scores – mỗi KOL giữ bản ghi mới nhất
# ---------------------------------------------------------------------

UPSERT_KOL_SCORE_SQL = """
INSERT INTO kol.kol_scores (
    kol_id, platform, handle, followers,
    total_events, window_events, window_minutes,
    event_breakdown, metrics_total, metrics_window,
    engagement_score, window_score, velocity_per_min,
    top_hashtags, last_event_at, updated_at
) VALUES (
    %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s
)
ON CONFLICT (kol_id) DO UPDATE SET
    platform          = EXCLUDED.platform,
    handle            = EXCLUDED.handle,
    followers         = EXCLUDED.followers,
    total_events      = EXCLUDED.total_events,
    window_events     = EXCLUDED.window_events,
    window_minutes    = EXCLUDED.window_minutes,
    event_breakdown   = EXCLUDED.event_breakdown,
    metrics_total     = EXCLUDED.metrics_total,
    metrics_window    = EXCLUDED.metrics_window,
    engagement_score  = EXCLUDED.engagement_score,
    window_score      = EXCLUDED.window_score,
    velocity_per_min  = EXCLUDED.velocity_per_min,
    top_hashtags      = EXCLUDED.top_hashtags,
    last_event_at     = EXCLUDED.last_event_at,
    updated_at        = EXCLUDED.updated_at
WHERE EXCLUDED.updated_at >= kol.kol_scores.updated_at
"""


# ---------------------------------------------------------------------
# SQL: keyword metrics – mỗi keyword giữ bản ghi mới nhất
# ---------------------------------------------------------------------

UPSERT_KEYWORD_SQL = """
INSERT INTO kol.keyword_metrics (
    keyword, is_hashtag, count, total_count,
    window_minutes, velocity_per_min, platforms,
    unique_kols, updated_at
) VALUES (
    %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s
)
ON CONFLICT (keyword) DO UPDATE SET
    is_hashtag       = EXCLUDED.is_hashtag,
    count            = EXCLUDED.count,
    total_count      = EXCLUDED.total_count,
    window_minutes   = EXCLUDED.window_minutes,
    velocity_per_min = EXCLUDED.velocity_per_min,
    platforms        = EXCLUDED.platforms,
    unique_kols      = EXCLUDED.unique_kols,
    updated_at       = EXCLUDED.updated_at
WHERE EXCLUDED.updated_at >= kol.keyword_metrics.updated_at
"""


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def split_env(name: str, default: list[str]) -> list[str]:
    values = [
        value.strip()
        for value in os.getenv(name, "").split(",")
        if value.strip()
    ]
    return values or default


def timestamp(value: str) -> datetime:
    """Parse ISO-8601 timestamp and normalize it to timezone-aware datetime."""
    result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("timestamp must include timezone")
    return result


def as_list(value: Any) -> list[str]:
    return [str(item) for item in value] if isinstance(value, list) else []


def as_json(value: Any, default: str) -> str:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return default


def require_object(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be a JSON object")
    return value


def require_integer(
    value: Any,
    field: str,
    minimum: int = 0,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer")
    if value < minimum:
        raise ValueError(f"{field} must be >= {minimum}")
    return value


def require_number(
    value: Any,
    field: str,
    minimum: float = 0,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a number")
    number = float(value)
    if number < minimum:
        raise ValueError(f"{field} must be >= {minimum}")
    return number


def require_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def require_metrics(value: Any, field: str) -> dict[str, int]:
    metrics = require_object(value, field)
    result: dict[str, int] = {}

    for key in METRIC_KEYS:
        if key not in metrics:
            raise ValueError(f"{field}.{key} is required")
        result[key] = require_integer(metrics[key], f"{field}.{key}")

    return result


def parse_json_object(raw: bytes) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"invalid JSON payload: {exc}") from exc

    if not isinstance(value, dict):
        raise ValueError("payload is not a JSON object")

    return value


# ---------------------------------------------------------------------
# Raw event parser and row mapper – giữ logic Module 3
# ---------------------------------------------------------------------

def parse_event(raw: bytes) -> dict[str, Any]:
    event = parse_json_object(raw)

    missing = [
        field for field in REQUIRED_EVENT_FIELDS
        if not event.get(field)
    ]
    if missing:
        raise ValueError(
            f"missing required fields: {', '.join(missing)}"
        )

    author = event.get("author") or {}
    if not isinstance(author, dict) or not author.get("id"):
        raise ValueError("missing author.id")

    try:
        event["event_id"] = UUID(str(event["event_id"]))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(
            f"event_id is not a UUID: {event.get('event_id')!r}"
        ) from exc

    try:
        timestamp(event["created_at"])
        timestamp(event["ingested_at"])
    except (ValueError, TypeError) as exc:
        raise ValueError(f"invalid timestamp: {exc}") from exc

    if event["platform"] not in ("bluesky", "youtube"):
        raise ValueError("platform must be bluesky or youtube")

    return event


def to_event_row(event: dict[str, Any]) -> tuple[Any, ...]:
    author = event.get("author") or {}
    source = event.get("source") or {}
    followers = author.get("followers")

    return (
        event["event_id"],
        event["platform"],
        event["event_type"],
        event["content_id"],
        event.get("parent_id"),
        event["kol_id"],
        author["id"],
        author.get("handle") or "",
        author.get("display_name") or "",
        followers if isinstance(followers, int) and not isinstance(followers, bool) else None,
        event.get("text") or "",
        as_list(event.get("hashtags")),
        as_list(event.get("mentions")),
        as_list(event.get("tags")),
        as_json(event.get("metrics"), "{}"),
        event.get("lang") or "",
        event.get("default_language") or "",
        event.get("category_id") or "",
        event.get("root_id"),
        event.get("cid") or "",
        event.get("rev") or "",
        as_list(event.get("links")),
        as_json(event.get("facets"), "[]"),
        as_json(event.get("media"), "[]"),
        as_list(event.get("topics")),
        as_json(event.get("content_details"), "{}"),
        event.get("live_viewers") if isinstance(event.get("live_viewers"), int) and not isinstance(event.get("live_viewers"), bool) else None,
        event.get("author_videos") if isinstance(event.get("author_videos"), int) and not isinstance(event.get("author_videos"), bool) else None,
        event.get("author_total_views") if isinstance(event.get("author_total_views"), int) and not isinstance(event.get("author_total_views"), bool) else None,
        timestamp(event["created_at"]),
        timestamp(event["ingested_at"]),
        source.get("collector") or "",
        source.get("version") or "",
    )


# ---------------------------------------------------------------------
# KOL score parser and row mapper
# ---------------------------------------------------------------------

def parse_kol_score(raw: bytes) -> dict[str, Any]:
    score = parse_json_object(raw)

    missing = [field for field in KOL_SCORE_REQUIRED if field not in score]
    if missing:
        raise ValueError(
            f"missing KOL score fields: {', '.join(missing)}"
        )

    require_string(score["kol_id"], "kol_id")

    if score["platform"] not in ("bluesky", "youtube"):
        raise ValueError("platform must be bluesky or youtube")

    for field in ("total_events", "window_events"):
        require_integer(score[field], field)

    require_integer(score["window_minutes"], "window_minutes", 1)

    metrics_total = require_metrics(score["metrics_total"], "metrics_total")
    metrics_window = require_metrics(score["metrics_window"], "metrics_window")

    for field in ("engagement_score", "window_score", "velocity_per_min"):
        require_number(score[field], field)

    updated_at = timestamp(score["updated_at"])

    if score.get("last_event_at") is not None:
        timestamp(score["last_event_at"])

    if score.get("followers") is not None:
        require_integer(score["followers"], "followers")

    if score.get("handle") is not None and not isinstance(score["handle"], str):
        raise ValueError("handle must be a string or null")

    if score.get("event_breakdown") is not None:
        breakdown = require_object(score["event_breakdown"], "event_breakdown")
        for key, value in breakdown.items():
            require_integer(value, f"event_breakdown.{key}")

    if score.get("top_hashtags") is not None and not isinstance(score["top_hashtags"], list):
        raise ValueError("top_hashtags must be an array")

    score["_metrics_total"] = metrics_total
    score["_metrics_window"] = metrics_window
    score["_updated_at"] = updated_at
    return score


def to_kol_score_row(score: dict[str, Any]) -> tuple[Any, ...]:
    breakdown = score.get("event_breakdown")
    return (
        score["kol_id"],
        score["platform"],
        score.get("handle"),
        score.get("followers"),
        score["total_events"],
        score["window_events"],
        score["window_minutes"],
        Jsonb(breakdown) if breakdown is not None else None,
        Jsonb(score["_metrics_total"]),
        Jsonb(score["_metrics_window"]),
        float(score["engagement_score"]),
        float(score["window_score"]),
        float(score["velocity_per_min"]),
        as_list(score.get("top_hashtags")),
        timestamp(score["last_event_at"]) if score.get("last_event_at") else None,
        score["_updated_at"],
    )
# ---------------------------------------------------------------------
# Keyword metric parser and row mapper
# ---------------------------------------------------------------------

def parse_keyword_metric(raw: bytes) -> dict[str, Any]:
    metric = parse_json_object(raw)

    missing = [
        field for field in KEYWORD_REQUIRED
        if field not in metric
    ]
    if missing:
        raise ValueError(
            f"missing keyword metric fields: {', '.join(missing)}"
        )

    keyword = require_string(metric["keyword"], "keyword")
    if keyword != keyword.lower():
        raise ValueError("keyword must be lowercase")
    if keyword.startswith("#"):
        raise ValueError("keyword must not start with #")

    if not isinstance(metric["is_hashtag"], bool):
        raise ValueError("is_hashtag must be a boolean")

    require_integer(metric["count"], "count")
    require_integer(metric["total_count"], "total_count")
    require_integer(metric["window_minutes"], "window_minutes", 1)
    require_integer(metric["unique_kols"], "unique_kols")

    platforms = require_object(metric["platforms"], "platforms")
    for platform, count in platforms.items():
        if platform not in ("bluesky", "youtube"):
            raise ValueError(f"unsupported platform: {platform}")
        require_integer(count, f"platforms.{platform}")

    if metric.get("velocity_per_min") is not None:
        require_number(metric["velocity_per_min"], "velocity_per_min")

    metric["_updated_at"] = timestamp(metric["updated_at"])
    return metric


def to_keyword_row(metric: dict[str, Any]) -> tuple[Any, ...]:
    return (
        metric["keyword"],
        metric["is_hashtag"],
        metric["count"],
        metric["total_count"],
        metric["window_minutes"],
        metric.get("velocity_per_min"),
        Jsonb(metric["platforms"]),
        metric["unique_kols"],
        metric["_updated_at"],
    )


# ---------------------------------------------------------------------
# PostgreSQL store
# ---------------------------------------------------------------------

class Store:
    """PostgreSQL connection with retry and batch transactions."""

    def __init__(
        self,
        dsn: str,
        schema_sql: str,
        retry_seconds: float,
    ) -> None:
        self.dsn = dsn
        self.schema_sql = schema_sql
        self.retry_seconds = retry_seconds
        self.conn: psycopg.Connection | None = None

    def connect(self) -> None:
        while not STOP:
            try:
                self.conn = psycopg.connect(
                    self.dsn,
                    autocommit=False,
                )
                with self.conn.transaction():
                    self.conn.execute(self.schema_sql)

                LOG.info("connected to PostgreSQL; schema is ready")
                return

            except psycopg.Error as exc:
                LOG.error(
                    "PostgreSQL unavailable (%s), retrying in %.0fs",
                    exc,
                    self.retry_seconds,
                )
                if self.conn is not None:
                    try:
                        self.conn.close()
                    except psycopg.Error:
                        pass
                self.conn = None
                time.sleep(self.retry_seconds)

        raise RuntimeError("stopped before PostgreSQL connection succeeded")

    def _ensure_connection(self) -> None:
        if self.conn is None or self.conn.closed:
            self.connect()

        if self.conn is None or self.conn.closed:
            raise RuntimeError("PostgreSQL connection is not available")

    def _execute_batch(
        self,
        sql: str,
        rows: list[tuple[Any, ...]],
        label: str,
    ) -> None:
        if not rows:
            return

        while not STOP:
            try:
                self._ensure_connection()

                assert self.conn is not None
                with self.conn.transaction():
                    with self.conn.cursor() as cursor:
                        cursor.executemany(sql, rows)

                LOG.debug("saved %d %s record(s)", len(rows), label)
                return

            except psycopg.Error as exc:
                LOG.error(
                    "writing %d %s record(s) failed (%s); reconnecting",
                    len(rows),
                    label,
                    exc,
                )

                if self.conn is not None:
                    try:
                        self.conn.close()
                    except psycopg.Error:
                        pass

                self.conn = None
                time.sleep(self.retry_seconds)

        raise RuntimeError(
            f"stopped before {label} batch was committed"
        )

    def save_events(self, events: list[dict[str, Any]]) -> None:
        rows = [to_event_row(event) for event in events]
        self._execute_batch(INSERT_EVENT_SQL, rows, "social event")

    def save_kol_scores(self, scores: list[dict[str, Any]]) -> None:
        rows = [to_kol_score_row(score) for score in scores]
        self._execute_batch(UPSERT_KOL_SCORE_SQL, rows, "KOL score")

    def save_keyword_metrics(
        self,
        metrics: list[dict[str, Any]],
    ) -> None:
        rows = [to_keyword_row(metric) for metric in metrics]
        self._execute_batch(UPSERT_KEYWORD_SQL, rows, "keyword metric")

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except psycopg.Error:
                pass
            self.conn = None


# ---------------------------------------------------------------------
# Dead Letter Queue
# ---------------------------------------------------------------------

def send_to_dlq(
    producer: Producer,
    topic: str,
    raw: bytes,
    error: Exception,
) -> None:
    record = {
        "source": "db-writer",
        "source_topic": topic,
        "error": str(error),
        "ingested_at": (
            datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        ),
        "value": raw.decode("utf-8", "replace"),
    }

    payload = json.dumps(
        record,
        ensure_ascii=False,
    ).encode("utf-8")

    delivered = False
    delivery_error: Exception | None = None

    def on_delivery(err: Any, message: Any) -> None:
        nonlocal delivered, delivery_error
        if err is not None:
            delivery_error = RuntimeError(str(err))
        else:
            delivered = True

    deadline = time.monotonic() + 30

    while not STOP and time.monotonic() < deadline:
        try:
            producer.produce(
                os.getenv("DB_WRITER_DLQ_TOPIC", "kol.dlq"),
                value=payload,
                callback=on_delivery,
            )
            break
        except BufferError:
            producer.poll(0.2)
    else:
        raise RuntimeError("could not enqueue DLQ message")

    while not delivered and delivery_error is None:
        if STOP or time.monotonic() >= deadline:
            raise RuntimeError("DLQ delivery timed out")
        producer.poll(0.2)

    if delivery_error is not None:
        raise RuntimeError(
            f"DLQ delivery failed: {delivery_error}"
        )

    LOG.debug("message delivered to DLQ topic")

# ---------------------------------------------------------------------
# Kafka consumer
# ---------------------------------------------------------------------

def main() -> int:
    global STOP

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        LOG.error("DATABASE_URL is not set")
        return 2

    batch_size = int(os.getenv("DB_WRITER_BATCH_SIZE", "500"))
    retry_seconds = float(
        os.getenv("DB_WRITER_RETRY_SECONDS", "5")
    )

    default_topics = [
        "kol.raw.bluesky",
        "kol.raw.youtube",
        "kol.metrics.kol-scores",
        "kol.metrics.keywords",
    ]
    topics = split_env("DB_WRITER_TOPICS", default_topics)

    required_topics = {
        "kol.raw.bluesky",
        "kol.raw.youtube",
        "kol.metrics.kol-scores",
        "kol.metrics.keywords",
    }
    unknown_topics = set(topics) - required_topics

    if unknown_topics:
        LOG.error(
            "unsupported DB_WRITER_TOPICS: %s",
            ", ".join(sorted(unknown_topics)),
        )
        return 2

    if batch_size < 1:
        LOG.error("DB_WRITER_BATCH_SIZE must be >= 1")
        return 2

    if retry_seconds <= 0:
        LOG.error("DB_WRITER_RETRY_SECONDS must be > 0")
        return 2

    def stop(*_: Any) -> None:
        global STOP
        STOP = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    bootstrap_servers = os.getenv(
        "BOOTSTRAP_SERVERS",
        "localhost:9092,localhost:9093,localhost:9094",
    )
    group_id = os.getenv(
        "DB_WRITER_GROUP",
        "postgres-writer",
    )
    client_id = os.getenv(
        "DB_WRITER_CLIENT_ID",
        "db-writer",
    )

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": os.getenv(
            "DB_WRITER_OFFSET_RESET",
            "earliest",
        ),
        "enable.auto.commit": False,
        "enable.partition.eof": False,
    })

    dlq = Producer({
        "bootstrap.servers": bootstrap_servers,
        "client.id": f"{client_id}-dlq",
        "acks": "all",
    })

    store = Store(
        dsn,
        SCHEMA_FILE.read_text(encoding="utf-8"),
        retry_seconds,
    )

    stored_events = 0
    stored_kol_scores = 0
    stored_keywords = 0
    dead_lettered = 0

    once = os.getenv("DB_WRITER_ONCE", "0") == "1"
    empty_polls = 0

    try:
        store.connect()
        consumer.subscribe(topics)

        LOG.info(
            "DB Writer started; topics=%s; group=%s",
            ", ".join(topics),
            group_id,
        )

        while not STOP:
            messages = consumer.consume(
                num_messages=batch_size,
                timeout=1.0,
            )

            if not messages:
                empty_polls += 1
                if once and empty_polls >= 2:
                    break
                continue

            empty_polls = 0

            events: list[dict[str, Any]] = []
            kol_scores: list[dict[str, Any]] = []
            keyword_metrics: list[dict[str, Any]] = []

            invalid: list[tuple[str, bytes, Exception]] = []

            # Parse messages according to their Kafka topic.
            for message in messages:
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        LOG.warning(
                            "Kafka consumer error: %s",
                            message.error(),
                        )
                    continue

                topic = message.topic()
                raw = message.value()

                try:
                    if topic in RAW_TOPICS:
                        events.append(parse_event(raw))

                    elif topic == KOL_SCORE_TOPIC:
                        kol_scores.append(parse_kol_score(raw))

                    elif topic == KEYWORD_TOPIC:
                        keyword_metrics.append(
                            parse_keyword_metric(raw)
                        )

                    else:
                        raise ValueError(
                            f"unsupported Kafka topic: {topic}"
                        )

                except (ValueError, TypeError, KeyError) as exc:
                    invalid.append((topic, raw, exc))

            # Write each data type in its own PostgreSQL transaction.
            # If a later write fails, Kafka offsets are not committed.
            # Previously committed UPSERTs are safe to replay.
            if events:
                store.save_events(events)
                stored_events += len(events)

            if kol_scores:
                store.save_kol_scores(kol_scores)
                stored_kol_scores += len(kol_scores)

            if keyword_metrics:
                store.save_keyword_metrics(keyword_metrics)
                stored_keywords += len(keyword_metrics)

            # Every invalid record must be confirmed by the DLQ producer
            # before the consumer is allowed to commit its offsets.
            for topic, raw, exc in invalid:
                LOG.warning(
                    "sending invalid message from %s to DLQ: %s",
                    topic,
                    exc,
                )
                send_to_dlq(dlq, topic, raw, exc)
                dead_lettered += 1

            # Commit only after all PostgreSQL writes and DLQ deliveries
            # for this consumed batch have succeeded.
            if STOP:
                break

            consumer.commit(asynchronous=False)

            LOG.info(
                "batch committed: events=%d, kol_scores=%d, "
                "keyword_metrics=%d, dlq=%d",
                len(events),
                len(kol_scores),
                len(keyword_metrics),
                len(invalid),
            )

    except Exception:
        LOG.exception("DB Writer stopped because of an error")
        return 1

    finally:
        consumer.close()

        remaining = dlq.flush(10)
        if remaining:
            LOG.error(
                "%d DLQ message(s) remained undelivered at shutdown",
                remaining,
            )

        store.close()

    LOG.info(
        "DB Writer finished: events=%d, kol_scores=%d, "
        "keyword_metrics=%d, dead_lettered=%d",
        stored_events,
        stored_kol_scores,
        stored_keywords,
        dead_lettered,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())        