import json
import logging
import math
import os
import signal
import time

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from confluent_kafka import (
    Consumer,
    KafkaError,
    Producer,
)


# ============================================================
# 1. CONFIGURATION
# ============================================================

LOG = logging.getLogger("db-writer")
STOP = False

SCHEMA_FILE = Path(__file__).with_name("schema.sql")

RAW_TOPICS = {
    "kol.raw.bluesky",
    "kol.raw.youtube",
}

KOL_SCORE_TOPIC = "kol.metrics.kol-scores"
KEYWORD_TOPIC = "kol.metrics.keywords"

DEFAULT_TOPICS = [
    "kol.raw.bluesky",
    "kol.raw.youtube",
    KOL_SCORE_TOPIC,
    KEYWORD_TOPIC,
]

SUPPORTED_PLATFORMS = {
    "bluesky",
    "youtube",
}

METRIC_FIELDS = {
    "likes",
    "shares",
    "comments",
    "views",
}

EVENT_REQUIRED_FIELDS = {
    "event_id",
    "platform",
    "event_type",
    "content_id",
    "kol_id",
    "created_at",
    "ingested_at",
}

KOL_SCORE_REQUIRED_FIELDS = {
    "kol_id",
    "platform",
    "total_events",
    "window_events",
    "window_minutes",
    "metrics_total",
    "metrics_window",
    "engagement_score",
    "window_score",
    "velocity_per_min",
    "updated_at",
}

KEYWORD_REQUIRED_FIELDS = {
    "keyword",
    "is_hashtag",
    "count",
    "total_count",
    "window_minutes",
    "platforms",
    "unique_kols",
    "updated_at",
}


# ============================================================
# 2. SQL STATEMENTS
# ============================================================

INSERT_EVENT_SQL = """
INSERT INTO kol.social_events (
    event_id,
    platform,
    event_type,
    content_id,
    parent_id,
    kol_id,
    author_id,
    author_handle,
    author_name,
    author_followers,
    text,
    hashtags,
    mentions,
    tags,
    metrics,
    lang,
    default_language,
    category_id,
    root_id,
    cid,
    rev,
    links,
    facets,
    media,
    topics,
    content_details,
    live_viewers,
    author_videos,
    author_total_views,
    created_at,
    ingested_at,
    collector,
    collector_version
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (event_id) DO UPDATE SET
    text = EXCLUDED.text,
    hashtags = EXCLUDED.hashtags,
    mentions = EXCLUDED.mentions,
    tags = EXCLUDED.tags,
    metrics = EXCLUDED.metrics,
    topics = EXCLUDED.topics,
    media = EXCLUDED.media,
    facets = EXCLUDED.facets,
    content_details = EXCLUDED.content_details,
    cid = EXCLUDED.cid,
    rev = EXCLUDED.rev,
    live_viewers = EXCLUDED.live_viewers,
    author_followers = EXCLUDED.author_followers,
    author_videos = EXCLUDED.author_videos,
    author_total_views = EXCLUDED.author_total_views,
    ingested_at = EXCLUDED.ingested_at;
"""


UPSERT_KOL_SCORE_SQL = """
INSERT INTO kol.kol_scores (
    kol_id,
    platform,
    handle,
    followers,
    total_events,
    window_events,
    window_minutes,
    event_breakdown,
    metrics_total,
    metrics_window,
    engagement_score,
    window_score,
    velocity_per_min,
    top_hashtags,
    last_event_at,
    updated_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (kol_id) DO UPDATE SET
    platform = EXCLUDED.platform,
    handle = EXCLUDED.handle,
    followers = EXCLUDED.followers,
    total_events = EXCLUDED.total_events,
    window_events = EXCLUDED.window_events,
    window_minutes = EXCLUDED.window_minutes,
    event_breakdown = EXCLUDED.event_breakdown,
    metrics_total = EXCLUDED.metrics_total,
    metrics_window = EXCLUDED.metrics_window,
    engagement_score = EXCLUDED.engagement_score,
    window_score = EXCLUDED.window_score,
    velocity_per_min = EXCLUDED.velocity_per_min,
    top_hashtags = EXCLUDED.top_hashtags,
    last_event_at = EXCLUDED.last_event_at,
    updated_at = EXCLUDED.updated_at
WHERE EXCLUDED.updated_at >= kol.kol_scores.updated_at;
"""


UPSERT_KEYWORD_SQL = """
INSERT INTO kol.keyword_metrics (
    keyword,
    is_hashtag,
    count,
    total_count,
    window_minutes,
    velocity_per_min,
    platforms,
    unique_kols,
    updated_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (keyword) DO UPDATE SET
    is_hashtag = EXCLUDED.is_hashtag,
    count = EXCLUDED.count,
    total_count = EXCLUDED.total_count,
    window_minutes = EXCLUDED.window_minutes,
    velocity_per_min = EXCLUDED.velocity_per_min,
    platforms = EXCLUDED.platforms,
    unique_kols = EXCLUDED.unique_kols,
    updated_at = EXCLUDED.updated_at
WHERE EXCLUDED.updated_at >= kol.keyword_metrics.updated_at;
"""

# ============================================================
# 3. GENERAL HELPERS
# ============================================================

def split_env(value: str | None, default: list[str]) -> list[str]:
    """Read a comma-separated environment variable."""
    if not value:
        return default

    return [
        item.strip()
        for item in value.split(",")
        if item.strip()
    ]


def timestamp(value: Any, field_name: str) -> datetime:
    """Convert an ISO-8601 timestamp into a timezone-aware datetime."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty timestamp string")

    try:
        result = datetime.fromisoformat(
            value.strip().replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise ValueError(f"Invalid timestamp in {field_name}: {value}") from exc

    if result.tzinfo is None:
        raise ValueError(f"{field_name} must include a timezone")

    return result


def as_list(value: Any, field_name: str) -> list[str]:
    """Normalize a list of strings."""
    if value is None:
        return []

    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")

    if not all(isinstance(item, str) for item in value):
        raise ValueError(f"{field_name} must contain only strings")

    return value


def as_json(value: Any, field_name: str) -> Any:
    """Validate a JSON-compatible object or array."""
    if value is None:
        return {}

    if not isinstance(value, (dict, list)):
        raise ValueError(f"{field_name} must be an object or array")

    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} contains invalid JSON data") from exc

    return value


def require_object(value: Any, field_name: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{field_name} must be an object")

    return value


def require_string(
    value: Any,
    field_name: str,
    allow_empty: bool = False,
) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")

    if not allow_empty and not value.strip():
        raise ValueError(f"{field_name} must not be empty")

    return value


def require_integer(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer")

    return value


def require_number(value: Any, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field_name} must be a number")

    result = float(value)

    if not math.isfinite(result):
        raise ValueError(f"{field_name} must be a finite number")

    return result


def require_metrics(value: Any, field_name: str) -> dict:
    """Validate likes, shares, comments and views."""
    metrics = require_object(value, field_name)

    for key in METRIC_FIELDS:
        if key not in metrics:
            raise ValueError(f"{field_name} is missing '{key}'")

        metric_value = require_integer(
            metrics[key],
            f"{field_name}.{key}",
        )

        if metric_value < 0:
            raise ValueError(f"{field_name}.{key} must be non-negative")

    return metrics


def parse_json_object(raw_value: bytes | None) -> dict:
    """Decode a Kafka message containing a JSON object."""
    if raw_value is None:
        raise ValueError("Kafka message value is empty")

    try:
        decoded = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Message does not contain valid UTF-8 JSON") from exc

    return require_object(decoded, "Kafka message")


def check_required_fields(
    data: dict,
    required_fields: set[str],
    object_name: str,
) -> None:
    missing = required_fields - data.keys()

    if missing:
        fields = ", ".join(sorted(missing))
        raise ValueError(f"{object_name} is missing required fields: {fields}")


# ============================================================
# 4. EVENT VALIDATION
# ============================================================

def parse_event(event: dict) -> dict:
    """Validate a raw Bluesky or YouTube event."""
    check_required_fields(
        event,
        EVENT_REQUIRED_FIELDS,
        "Event",
    )

    event = dict(event)

    event["event_id"] = str(UUID(
        require_string(event["event_id"], "event_id")
    ))

    event["platform"] = require_string(
        event["platform"],
        "platform",
    ).lower()

    if event["platform"] not in SUPPORTED_PLATFORMS:
        raise ValueError(f"Unsupported platform: {event['platform']}")

    for field in (
        "event_type",
        "content_id",
        "kol_id",
    ):
        event[field] = require_string(event[field], field)

    author = require_object(
        event.get("author"),
        "author",
    )

    event["author"] = author

    for field in ("id", "handle", "name"):
        author[field] = require_string(
            author.get(field),
            f"author.{field}",
        )

    event["created_at"] = timestamp(
        event["created_at"],
        "created_at",
    )

    event["ingested_at"] = timestamp(
        event["ingested_at"],
        "ingested_at",
    )

    return event


def optional_integer(
    value: Any,
    field_name: str,
    minimum: int = 0,
) -> int | None:
    if value is None:
        return None

    result = require_integer(value, field_name)

    if result < minimum:
        raise ValueError(
            f"{field_name} must be greater than or equal to {minimum}"
        )

    return result


def to_event_row(event: dict) -> tuple:
    """Convert a validated event into the PostgreSQL row format."""
    author = event["author"]

    metrics = as_json(
        event.get("metrics", {}),
        "metrics",
    )

    return (
        UUID(event["event_id"]),
        event["platform"],
        event["event_type"],
        event["content_id"],
        event.get("parent_id"),
        event["kol_id"],
        author["id"],
        author["handle"],
        author["name"],
        optional_integer(
            author.get("followers"),
            "author.followers",
        ),
        require_string(
            event.get("text", ""),
            "text",
            allow_empty=True,
        ),
        as_list(event.get("hashtags", []), "hashtags"),
        as_list(event.get("mentions", []), "mentions"),
        as_list(event.get("tags", []), "tags"),
        Jsonb(metrics),
        require_string(event.get("lang", ""), "lang", True),
        require_string(
            event.get("default_language", ""),
            "default_language",
            True,
        ),
        require_string(
            event.get("category_id", ""),
            "category_id",
            True,
        ),
        event.get("root_id"),
        require_string(event.get("cid", ""), "cid", True),
        require_string(event.get("rev", ""), "rev", True),
        as_list(event.get("links", []), "links"),
        Jsonb(as_json(event.get("facets", []), "facets")),
        Jsonb(as_json(event.get("media", []), "media")),
        as_list(event.get("topics", []), "topics"),
        Jsonb(as_json(
            event.get("content_details", {}),
            "content_details",
        )),
        optional_integer(
            event.get("live_viewers"),
            "live_viewers",
        ),
        optional_integer(
            author.get("videos"),
            "author.videos",
        ),
        optional_integer(
            author.get("total_views"),
            "author.total_views",
        ),
        event["created_at"],
        event["ingested_at"],
        require_string(
            event.get("collector", ""),
            "collector",
            True,
        ),
        require_string(
            event.get("collector_version", ""),
            "collector_version",
            True,
        ),
    )

# ============================================================
# 5. KOL SCORE VALIDATION AND MAPPING
# ============================================================

def parse_kol_score(data: dict) -> dict:
    """Validate a KOL score message from Module 3."""
    check_required_fields(
        data,
        KOL_SCORE_REQUIRED_FIELDS,
        "KOL score",
    )

    result = dict(data)

    result["kol_id"] = require_string(
        result["kol_id"],
        "kol_id",
    )

    result["platform"] = require_string(
        result["platform"],
        "platform",
    ).lower()

    if result["platform"] not in SUPPORTED_PLATFORMS:
        raise ValueError(
            f"Unsupported KOL platform: {result['platform']}"
        )

    for field in ("total_events", "window_events"):
        result[field] = require_integer(result[field], field)

        if result[field] < 0:
            raise ValueError(f"{field} must be non-negative")

    result["window_minutes"] = require_integer(
        result["window_minutes"],
        "window_minutes",
    )

    if result["window_minutes"] < 1:
        raise ValueError("window_minutes must be at least 1")

    result["metrics_total"] = require_metrics(
        result["metrics_total"],
        "metrics_total",
    )

    result["metrics_window"] = require_metrics(
        result["metrics_window"],
        "metrics_window",
    )

    for field in (
        "engagement_score",
        "window_score",
        "velocity_per_min",
    ):
        result[field] = require_number(result[field], field)

        if result[field] < 0:
            raise ValueError(f"{field} must be non-negative")

    result["updated_at"] = timestamp(
        result["updated_at"],
        "updated_at",
    )

    if result.get("last_event_at") is not None:
        result["last_event_at"] = timestamp(
            result["last_event_at"],
            "last_event_at",
        )

    if result.get("followers") is not None:
        result["followers"] = optional_integer(
            result["followers"],
            "followers",
        )

    if result.get("handle") is not None:
        result["handle"] = require_string(
            result["handle"],
            "handle",
            allow_empty=True,
        )

    result["event_breakdown"] = as_json(
        result.get("event_breakdown", {}),
        "event_breakdown",
    )

    result["top_hashtags"] = as_list(
        result.get("top_hashtags", []),
        "top_hashtags",
    )

    return result


def to_kol_score_row(data: dict) -> tuple:
    """Convert a validated KOL score into a PostgreSQL row."""
    return (
        data["kol_id"],
        data["platform"],
        data.get("handle"),
        data.get("followers"),
        data["total_events"],
        data["window_events"],
        data["window_minutes"],
        Jsonb(data["event_breakdown"]),
        Jsonb(data["metrics_total"]),
        Jsonb(data["metrics_window"]),
        data["engagement_score"],
        data["window_score"],
        data["velocity_per_min"],
        data["top_hashtags"],
        data.get("last_event_at"),
        data["updated_at"],
    )


# ============================================================
# 6. KEYWORD METRIC VALIDATION AND MAPPING
# ============================================================

def parse_keyword_metric(data: dict) -> dict:
    """Validate a keyword metric message from Module 3."""
    check_required_fields(
        data,
        KEYWORD_REQUIRED_FIELDS,
        "Keyword metric",
    )

    result = dict(data)

    result["keyword"] = require_string(
        result["keyword"],
        "keyword",
    ).strip().lower()

    if result["keyword"].startswith("#"):
        raise ValueError(
            "keyword must not include the leading '#' character"
        )

    if not isinstance(result["is_hashtag"], bool):
        raise ValueError("is_hashtag must be a boolean")

    for field in ("count", "total_count", "unique_kols"):
        result[field] = require_integer(result[field], field)

        if result[field] < 0:
            raise ValueError(f"{field} must be non-negative")

    result["window_minutes"] = require_integer(
        result["window_minutes"],
        "window_minutes",
    )

    if result["window_minutes"] < 1:
        raise ValueError("window_minutes must be at least 1")

    result["platforms"] = require_object(
        result["platforms"],
        "platforms",
    )

    for platform, count in result["platforms"].items():
        if platform not in SUPPORTED_PLATFORMS:
            raise ValueError(
                f"Unsupported platform in platforms: {platform}"
            )

        count = require_integer(
            count,
            f"platforms.{platform}",
        )

        if count < 0:
            raise ValueError(
                f"platforms.{platform} must be non-negative"
            )

    if result.get("velocity_per_min") is not None:
        result["velocity_per_min"] = require_number(
            result["velocity_per_min"],
            "velocity_per_min",
        )

        if result["velocity_per_min"] < 0:
            raise ValueError(
                "velocity_per_min must be non-negative"
            )

    result["updated_at"] = timestamp(
        result["updated_at"],
        "updated_at",
    )

    return result


def to_keyword_row(data: dict) -> tuple:
    """Convert a validated keyword metric into a PostgreSQL row."""
    return (
        data["keyword"],
        data["is_hashtag"],
        data["count"],
        data["total_count"],
        data["window_minutes"],
        data.get("velocity_per_min"),
        Jsonb(data["platforms"]),
        data["unique_kols"],
        data["updated_at"],
    )

# ============================================================
# 7. POSTGRESQL STORE
# ============================================================

class PostgresStore:
    """Manage PostgreSQL connections and batch database writes."""

    def __init__(
        self,
        database_url: str,
        retry_seconds: int = 5,
    ):
        self.database_url = database_url
        self.retry_seconds = retry_seconds
        self.connection = None
        self.schema_initialized = False

    def connect(self) -> None:
        """Connect to PostgreSQL and initialize the schema once."""
        while not STOP:
            try:
                self.connection = psycopg.connect(
                    self.database_url,
                    connect_timeout=10,
                    autocommit=False,
                )

                LOG.info("Connected to PostgreSQL")

                if not self.schema_initialized:
                    self._initialize_schema()

                return

            except psycopg.Error:
                LOG.exception(
                    "PostgreSQL connection failed; retrying in %s seconds",
                    self.retry_seconds,
                )
                self.close()

                if STOP:
                    return

                time.sleep(self.retry_seconds)

        raise RuntimeError("Stopped before PostgreSQL connection succeeded")

    def _initialize_schema(self) -> None:
        """Execute the schema file on the first successful connection."""
        if not SCHEMA_FILE.exists():
            raise FileNotFoundError(
                f"Schema file not found: {SCHEMA_FILE}"
            )

        schema_sql = SCHEMA_FILE.read_text(encoding="utf-8")

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(schema_sql)

            self.connection.commit()
            self.schema_initialized = True

            LOG.info("Database schema initialized")

        except Exception:
            self.connection.rollback()
            raise

    def _ensure_connection(self) -> None:
        """Reconnect if the current connection is unavailable."""
        if self.connection is None or self.connection.closed:
            self.connect()

    def _execute_batch(
        self,
        sql: str,
        rows: list[tuple],
        operation_name: str,
    ) -> None:
        """Execute one batch in a single database transaction."""
        if not rows:
            return

        while not STOP:
            try:
                self._ensure_connection()

                with self.connection.cursor() as cursor:
                    cursor.executemany(sql, rows)

                self.connection.commit()

                LOG.info(
                    "%s: wrote %s rows",
                    operation_name,
                    len(rows),
                )
                return

            except psycopg.Error:
                LOG.exception(
                    "%s failed; rolling back and reconnecting",
                    operation_name,
                )

                if self.connection is not None:
                    try:
                        self.connection.rollback()
                    except psycopg.Error:
                        self.close()

                if STOP:
                    raise RuntimeError(
                        f"Stopped during database operation: {operation_name}"
                    )

                time.sleep(self.retry_seconds)

        raise RuntimeError(
            f"Stopped before database operation completed: {operation_name}"
        )

    def save_events(self, rows: list[tuple]) -> None:
        self._execute_batch(
            INSERT_EVENT_SQL,
            rows,
            "Raw events",
        )

    def save_kol_scores(self, rows: list[tuple]) -> None:
        self._execute_batch(
            UPSERT_KOL_SCORE_SQL,
            rows,
            "KOL scores",
        )

    def save_keyword_metrics(self, rows: list[tuple]) -> None:
        self._execute_batch(
            UPSERT_KEYWORD_SQL,
            rows,
            "Keyword metrics",
        )

    def close(self) -> None:
        """Close the PostgreSQL connection."""
        if self.connection is not None:
            try:
                self.connection.close()
            except psycopg.Error:
                LOG.exception("Error while closing PostgreSQL connection")
            finally:
                self.connection = None


# ============================================================
# 8. DEAD LETTER QUEUE
# ============================================================

def send_to_dlq(
    producer: Producer,
    topic: str,
    source_topic: str,
    raw_value: bytes | None,
    error: Exception,
) -> None:
    """Publish an invalid Kafka message to the Dead Letter Queue."""
    try:
        original_value = (
            raw_value.decode("utf-8", errors="replace")
            if raw_value is not None
            else None
        )
    except Exception:
        original_value = None

    payload = {
        "source": "db-writer",
        "source_topic": source_topic,
        "error": str(error),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "value": original_value,
    }

    message = json.dumps(
        payload,
        ensure_ascii=False,
    ).encode("utf-8")

    dlq_topic = os.getenv(
        "DB_WRITER_DLQ_TOPIC",
        "kol.dlq",
    )

    delivery_result = {
        "error": None,
        "delivered": False,
    }

    def on_delivery(err, msg):
        if err is not None:
            delivery_result["error"] = err
        else:
            delivery_result["delivered"] = True

    deadline = time.monotonic() + 30

    while True:
        try:
            producer.produce(
                dlq_topic,
                value=message,
                callback=on_delivery,
            )
            break

        except BufferError:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    "Timed out waiting for DLQ producer buffer"
                )

            producer.poll(0.1)

    while not delivery_result["delivered"]:
        if delivery_result["error"] is not None:
            raise RuntimeError(
                f"DLQ delivery failed: {delivery_result['error']}"
            )

        if time.monotonic() >= deadline:
            raise TimeoutError(
                "Timed out waiting for DLQ delivery confirmation"
            )

        producer.poll(0.1)

    LOG.warning(
        "Sent invalid message from topic '%s' to '%s'",
        source_topic,
        dlq_topic,
    )

# ============================================================
# 9. SIGNAL HANDLING
# ============================================================

def handle_shutdown(signum, frame) -> None:
    """Request a graceful shutdown."""
    global STOP

    LOG.info("Received shutdown signal: %s", signum)
    STOP = True


# ============================================================
# 10. PROCESS KAFKA BATCH
# ============================================================

def process_batch(
    messages: list,
    store: PostgresStore,
    dlq_producer: Producer,
) -> dict:
    """
    Validate and write one Kafka batch.

    Invalid messages are sent to the DLQ.
    Valid messages are grouped by destination table.
    """
    event_rows = []
    kol_score_rows = []
    keyword_rows = []
    invalid_messages = []

    for message in messages:
        topic = message.topic()

        try:
            data = parse_json_object(message.value())

            if topic in RAW_TOPICS:
                event = parse_event(data)
                event_rows.append(to_event_row(event))

            elif topic == KOL_SCORE_TOPIC:
                score = parse_kol_score(data)
                kol_score_rows.append(to_kol_score_row(score))

            elif topic == KEYWORD_TOPIC:
                metric = parse_keyword_metric(data)
                keyword_rows.append(to_keyword_row(metric))

            else:
                raise ValueError(f"Unsupported Kafka topic: {topic}")

        except (ValueError, TypeError, KeyError) as exc:
            invalid_messages.append((message, exc))

    # Write valid records to PostgreSQL.
    # Each table uses its own transaction.
    store.save_events(event_rows)
    store.save_kol_scores(kol_score_rows)
    store.save_keyword_metrics(keyword_rows)

    # Send invalid records to the Dead Letter Queue.
    for message, error in invalid_messages:
        send_to_dlq(
            producer=dlq_producer,
            topic=message.topic(),
            source_topic=message.topic(),
            raw_value=message.value(),
            error=error,
        )

    return {
        "received": len(messages),
        "events": len(event_rows),
        "kol_scores": len(kol_score_rows),
        "keyword_metrics": len(keyword_rows),
        "invalid": len(invalid_messages),
    }


# ============================================================
# 11. MAIN
# ============================================================

def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        LOG.error("DATABASE_URL environment variable is required")
        return 1

    bootstrap_servers = os.getenv(
        "BOOTSTRAP_SERVERS",
        "localhost:9092,localhost:9093,localhost:9094",
    )

    topics = split_env(
        os.getenv("DB_WRITER_TOPICS"),
        DEFAULT_TOPICS,
    )

    unknown_topics = set(topics) - set(DEFAULT_TOPICS)

    if unknown_topics:
        LOG.error(
            "Unsupported topics configured: %s",
            ", ".join(sorted(unknown_topics)),
        )
        return 1

    batch_size = int(os.getenv("DB_WRITER_BATCH_SIZE", "100"))
    retry_seconds = int(os.getenv("DB_WRITER_RETRY_SECONDS", "5"))

    if batch_size < 1:
        LOG.error("DB_WRITER_BATCH_SIZE must be at least 1")
        return 1

    if retry_seconds < 1:
        LOG.error("DB_WRITER_RETRY_SECONDS must be at least 1")
        return 1

    group_id = os.getenv(
        "DB_WRITER_GROUP_ID",
        "postgres-writer",
    )

    client_id = os.getenv(
        "DB_WRITER_CLIENT_ID",
        "db-writer",
    )

    consumer_config = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "client.id": client_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }

    producer_config = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": f"{client_id}-dlq",
        "acks": "all",
    }

    consumer = None
    dlq_producer = None
    store = None

    totals = {
        "received": 0,
        "events": 0,
        "kol_scores": 0,
        "keyword_metrics": 0,
        "invalid": 0,
    }

    once = os.getenv(
        "DB_WRITER_ONCE",
        "false",
    ).strip().lower() in {"1", "true", "yes"}

    try:
        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)

        # Connect to PostgreSQL.
        store = PostgresStore(
            database_url=database_url,
            retry_seconds=retry_seconds,
        )
        store.connect()

        if STOP:
            return 0

        # Create Kafka consumer and DLQ producer.
        consumer = Consumer(consumer_config)
        dlq_producer = Producer(producer_config)

        consumer.subscribe(topics)

        LOG.info("DB Writer started")
        LOG.info("Kafka brokers: %s", bootstrap_servers)
        LOG.info("Subscribed topics: %s", ", ".join(topics))
        LOG.info("Consumer group: %s", group_id)
        LOG.info("Batch size: %s", batch_size)

        while not STOP:
            messages = consumer.consume(
                num_messages=batch_size,
                timeout=1.0,
            )

            if not messages:
                if once:
                    LOG.info("No messages available; exiting one-shot mode")
                    break

                continue

            # Kafka errors must stop processing this batch.
            for message in messages:
                if message.error() is not None:
                    raise RuntimeError(
                        f"Kafka consumer error: {message.error()}"
                    )

            # Write the batch and send invalid messages to DLQ.
            result = process_batch(
                messages=messages,
                store=store,
                dlq_producer=dlq_producer,
            )

            # Commit offsets only after all database writes
            # and DLQ deliveries have completed successfully.
            consumer.commit(asynchronous=False)

            for key, value in result.items():
                totals[key] += value

            LOG.info(
                "Batch completed: received=%s, events=%s, "
                "kol_scores=%s, keyword_metrics=%s, invalid=%s",
                result["received"],
                result["events"],
                result["kol_scores"],
                result["keyword_metrics"],
                result["invalid"],
            )

            if once:
                LOG.info("One-shot mode completed")
                break

        LOG.info("DB Writer stopped normally")
        return 0

    except Exception:
        LOG.exception("DB Writer failed")
        return 1

    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                LOG.exception("Error while closing Kafka consumer")

        if dlq_producer is not None:
            remaining = dlq_producer.flush(10)

            if remaining:
                LOG.warning(
                    "%s DLQ messages were not delivered before shutdown",
                    remaining,
                )

        if store is not None:
            store.close()

        LOG.info(
            "Final statistics: received=%s, events=%s, "
            "kol_scores=%s, keyword_metrics=%s, invalid=%s",
            totals["received"],
            totals["events"],
            totals["kol_scores"],
            totals["keyword_metrics"],
            totals["invalid"],
        )


if __name__ == "__main__":
    raise SystemExit(main())
