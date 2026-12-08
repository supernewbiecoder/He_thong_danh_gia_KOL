"""In-memory stateful aggregation for KOL engagement scores and keyword frequencies."""

from __future__ import annotations

import time
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from processor.config import ScoringWeights
from processor.tokenizer import extract_keywords_and_hashtags

REQUIRED_EVENT_FIELDS = (
    "event_id",
    "platform",
    "event_type",
    "content_id",
    "kol_id",
    "author",
    "created_at",
    "ingested_at",
)
VALID_PLATFORMS = frozenset({"bluesky", "youtube"})
VALID_EVENT_TYPES = frozenset({"post", "comment", "reply", "like", "repost", "follow", "delete"})
# Only these events carry text written by someone. A Bluesky like or repost carries the text of
# the post it targets: counting its keywords would count the same post once per like.
KEYWORD_EVENT_TYPES = frozenset({"post", "comment", "reply"})


class EventValidationError(ValueError):
    """Raised when an incoming social event violates the required contract."""


def parse_time(value: Any) -> float | None:
    """Epoch seconds of an ISO-8601 string (naive means UTC), None when it cannot be parsed."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def event_timestamp(event: dict[str, Any], now_ts: float) -> float:
    """When the collector received the event (ingested_at, else created_at), never later than now.

    The sliding window uses this time, not the processing time, so events replayed from Kafka after
    a restart do not all land in the "last 15 minutes".
    """
    for field_name in ("ingested_at", "created_at"):
        parsed = parse_time(event.get(field_name))
        if parsed is not None:
            return min(parsed, now_ts)
    return now_ts


def is_kol_author(event: dict[str, Any]) -> bool:
    """True when the event was made by the KOL itself (Bluesky author ids carry no platform prefix)."""
    author_id = str((event.get("author") or {}).get("id") or "")
    kol_id = str(event.get("kol_id") or "")
    return bool(author_id) and kol_id in (author_id, f"{event.get('platform')}:{author_id}")


def validate_event(event: Any) -> dict[str, Any]:
    """Validate that a parsed JSON payload conforms to social-event.schema.json."""
    if not isinstance(event, dict):
        raise EventValidationError("Event payload must be a JSON object")

    for req in REQUIRED_EVENT_FIELDS:
        if req not in event or event[req] is None or event[req] == "":
            raise EventValidationError(f"Missing required field: '{req}'")

    platform = event["platform"]
    if platform not in VALID_PLATFORMS:
        raise EventValidationError(f"Unsupported platform: '{platform}'")

    event_type = event["event_type"]
    if event_type not in VALID_EVENT_TYPES:
        raise EventValidationError(f"Unsupported event_type: '{event_type}'")

    author = event["author"]
    if not isinstance(author, dict) or not author.get("id"):
        raise EventValidationError("Field 'author' must be an object with non-empty 'id'")

    metrics = event.get("metrics")
    if metrics is not None and not isinstance(metrics, dict):
        raise EventValidationError("Field 'metrics' must be an object when present")

    return event


class DedupCache:
    """Bounded LRU cache of recent event_ids to ensure idempotent processing."""

    def __init__(self, max_size: int = 200_000) -> None:
        self.max_size = max(1, max_size)
        self._store: OrderedDict[str, float] = OrderedDict()

    def seen_or_add(self, event_id: str, now_ts: float) -> bool:
        """Return True if event_id was already seen; otherwise record it and return False."""
        if event_id in self._store:
            self._store.move_to_end(event_id)
            return True
        self._store[event_id] = now_ts
        if len(self._store) > self.max_size:
            self._store.popitem(last=False)
        return False

    def __len__(self) -> int:
        return len(self._store)


METRIC_FIELDS = ("likes", "shares", "comments", "views")
# Snapshots remembered per KOL. The YouTube collector re-reads the 5 newest videos of a channel,
# so 50 leaves a wide margin; an older video that comes back is counted as new.
SNAPSHOTS_PER_KOL = 50


def metric_counts(metrics: Any) -> dict[str, int]:
    """likes/shares/comments/views of an event as non-negative ints (missing = 0)."""
    metrics = metrics if isinstance(metrics, dict) else {}
    counts: dict[str, int] = {}
    for name in METRIC_FIELDS:
        try:
            counts[name] = max(0, int(metrics.get(name) or 0))
        except (TypeError, ValueError):
            counts[name] = 0
    return counts


@dataclass(slots=True)
class KOLWindowSample:
    """Single event contribution kept inside a KOL's sliding window."""

    timestamp: float
    likes: int
    shares: int
    comments: int
    views: int
    score: float


@dataclass
class KOLRecord:
    """Aggregated state for a single KOL (`key = kol_id`)."""

    kol_id: str
    platform: str
    handle: str | None = None
    followers: int | None = None
    total_events: int = 0
    event_breakdown: dict[str, int] = field(
        default_factory=lambda: {
            "post": 0,
            "comment": 0,
            "reply": 0,
            "like": 0,
            "repost": 0,
            "follow": 0,
            "delete": 0,
        }
    )
    total_likes: int = 0
    total_shares: int = 0
    total_comments: int = 0
    total_views: int = 0
    total_score: float = 0.0
    hashtag_counts: Counter[str] = field(default_factory=Counter)
    window_samples: deque[KOLWindowSample] = field(default_factory=deque)
    window_likes: int = 0
    window_shares: int = 0
    window_comments: int = 0
    window_views: int = 0
    window_score: float = 0.0
    last_event_at: str | None = None
    last_event_ts: float | None = None
    # Input partition ("topic:partition") the KOL's events come from: the record is dropped when
    # that partition is revoked, so a later reassignment restores it fresh from PostgreSQL.
    source: str = ""
    # event_id -> last metrics counted for that content (YouTube video stats, Bluesky post counts).
    # Those metrics are cumulative snapshots, so only the growth since the last one is added.
    snapshots: OrderedDict[str, dict[str, int]] = field(default_factory=OrderedDict)
    # When this record was last published (processing time), used to evict only settled records.
    published_at: float = 0.0
    dirty: bool = False

    def add_event(
        self,
        event: dict[str, Any],
        event_score: float,
        hashtags: list[str],
        now_ts: float,
        window_seconds: float,
        event_ts: float | None = None,
    ) -> None:
        author = event.get("author") or {}
        # Profile data only comes from the KOL's own events: on a like or a comment the author is
        # the fan, and their handle must not become the KOL's name.
        if is_kol_author(event):
            if author.get("handle"):
                self.handle = str(author["handle"])
            if isinstance(author.get("followers"), int) and author["followers"] >= 0:
                self.followers = author["followers"]
        event_ts = now_ts if event_ts is None else event_ts

        event_type = str(event.get("event_type", "post"))
        self.total_events += 1
        self.event_breakdown[event_type] = self.event_breakdown.get(event_type, 0) + 1

        for tag in hashtags:
            self.hashtag_counts[tag] += 1

        self.add_contribution(metric_counts(event.get("metrics")), event_score, now_ts,
                              window_seconds, event_ts)

        # Events can arrive out of order: last_event_at only moves forward.
        created_ts = parse_time(event.get("created_at"))
        if created_ts is not None and (self.last_event_ts is None or created_ts >= self.last_event_ts):
            self.last_event_ts = created_ts
            self.last_event_at = str(event["created_at"])

    def add_contribution(
        self,
        counts: dict[str, int],
        score: float,
        now_ts: float,
        window_seconds: float,
        event_ts: float,
    ) -> None:
        """Add likes/shares/comments/views and a score to the totals and, if recent, to the window."""
        self.total_likes += counts["likes"]
        self.total_shares += counts["shares"]
        self.total_comments += counts["comments"]
        self.total_views += counts["views"]
        self.total_score = round(self.total_score + score, 4)

        # Older events (a replay, a backlog) count toward the totals but not toward "trending now".
        if event_ts >= now_ts - window_seconds:
            self.window_samples.append(KOLWindowSample(timestamp=event_ts, score=score, **counts))
            self.window_likes += counts["likes"]
            self.window_shares += counts["shares"]
            self.window_comments += counts["comments"]
            self.window_views += counts["views"]
            self.window_score = round(self.window_score + score, 4)

        self.evict_expired(now_ts, window_seconds)
        self.dirty = True

    def remember_snapshot(self, content_key: str, counts: dict[str, int]) -> None:
        """Keep the last counts seen for a piece of content, newest last, at most SNAPSHOTS_PER_KOL."""
        self.snapshots[content_key] = counts
        self.snapshots.move_to_end(content_key)
        while len(self.snapshots) > SNAPSHOTS_PER_KOL:
            self.snapshots.popitem(last=False)

    def evict_expired(self, now_ts: float, window_seconds: float) -> bool:
        """Remove samples older than `now_ts - window_seconds`. Return True if anything was evicted."""
        cutoff = now_ts - window_seconds
        evicted = False
        while self.window_samples and self.window_samples[0].timestamp < cutoff:
            old = self.window_samples.popleft()
            self.window_likes = max(0, self.window_likes - old.likes)
            self.window_shares = max(0, self.window_shares - old.shares)
            self.window_comments = max(0, self.window_comments - old.comments)
            self.window_views = max(0, self.window_views - old.views)
            self.window_score = max(0.0, round(self.window_score - old.score, 4))
            evicted = True
        if not self.window_samples:
            self.window_likes = 0
            self.window_shares = 0
            self.window_comments = 0
            self.window_views = 0
            self.window_score = 0.0
        if evicted:
            self.dirty = True
        return evicted

    def to_payload(self, window_minutes: int, updated_at_iso: str) -> dict[str, Any]:
        top_tags = [tag for tag, _ in self.hashtag_counts.most_common(5)]
        velocity = round(self.window_score / max(1, window_minutes), 4)
        return {
            "kol_id": self.kol_id,
            "platform": self.platform,
            "handle": self.handle,
            "followers": self.followers,
            "total_events": self.total_events,
            "window_events": len(self.window_samples),
            "window_minutes": window_minutes,
            "event_breakdown": dict(self.event_breakdown),
            "metrics_total": {
                "likes": self.total_likes,
                "shares": self.total_shares,
                "comments": self.total_comments,
                "views": self.total_views,
            },
            "metrics_window": {
                "likes": self.window_likes,
                "shares": self.window_shares,
                "comments": self.window_comments,
                "views": self.window_views,
            },
            "engagement_score": round(self.total_score, 2),
            "window_score": round(self.window_score, 2),
            "velocity_per_min": round(velocity, 2),
            "top_hashtags": top_tags,
            "last_event_at": self.last_event_at,
            "updated_at": updated_at_iso,
            # Internal to Modules 3 and 4: saved with the totals so that after a restart a
            # re-sent snapshot adds only its growth. Dashboards can ignore it.
            "content_snapshots": dict(self.snapshots),
        }


@dataclass(slots=True)
class KeywordOccurrence:
    timestamp: float
    platform: str
    kol_id: str


@dataclass
class KeywordRecord:
    """Sliding-window state for a single keyword or hashtag, within ONE input partition.

    Events are partitioned by kol_id, so every pod only sees part of a keyword's mentions. Each
    record is a partial count tagged with its partition; metrics-writer sums the partials of a
    keyword. Because a KOL lives in exactly one partition, unique_kols adds up correctly too.
    """

    keyword: str
    source: str = ""
    is_hashtag: bool = False
    total_count: int = 0
    occurrences: deque[KeywordOccurrence] = field(default_factory=deque)
    platform_counts: dict[str, int] = field(
        default_factory=lambda: {"bluesky": 0, "youtube": 0}
    )
    kol_counts: Counter[str] = field(default_factory=Counter)
    dirty: bool = False
    # Once published, later updates (including the count decaying to 0) keep being published
    # even if the keyword falls under the minimum number of KOLs.
    published: bool = False

    def add_occurrence(
        self,
        is_hashtag: bool,
        platform: str,
        kol_id: str,
        now_ts: float,
        window_seconds: float,
        event_ts: float | None = None,
    ) -> None:
        if is_hashtag:
            self.is_hashtag = True
        self.total_count += 1
        event_ts = now_ts if event_ts is None else event_ts
        if event_ts >= now_ts - window_seconds:
            self.occurrences.append(KeywordOccurrence(timestamp=event_ts, platform=platform, kol_id=kol_id))
            if platform in self.platform_counts:
                self.platform_counts[platform] += 1
            else:
                self.platform_counts[platform] = 1
            self.kol_counts[kol_id] += 1
        self.evict_expired(now_ts, window_seconds)
        self.dirty = True

    def evict_expired(self, now_ts: float, window_seconds: float) -> bool:
        cutoff = now_ts - window_seconds
        evicted = False
        while self.occurrences and self.occurrences[0].timestamp < cutoff:
            old = self.occurrences.popleft()
            if old.platform in self.platform_counts:
                self.platform_counts[old.platform] = max(0, self.platform_counts[old.platform] - 1)
            if old.kol_id in self.kol_counts:
                self.kol_counts[old.kol_id] -= 1
                if self.kol_counts[old.kol_id] <= 0:
                    del self.kol_counts[old.kol_id]
            evicted = True
        if evicted:
            self.dirty = True
        return evicted

    @property
    def window_count(self) -> int:
        return len(self.occurrences)

    def clear_window(self) -> None:
        """Forget the window (the partition moved to another pod) so the next payload says 0."""
        self.occurrences.clear()
        self.platform_counts = {platform: 0 for platform in self.platform_counts}
        self.kol_counts.clear()

    def to_payload(self, window_minutes: int, updated_at_iso: str) -> dict[str, Any]:
        w_count = self.window_count
        return {
            "keyword": self.keyword,
            "source_partition": self.source,
            "is_hashtag": self.is_hashtag,
            "count": w_count,
            "total_count": self.total_count,
            "window_minutes": window_minutes,
            "velocity_per_min": round(w_count / max(1, window_minutes), 2),
            "platforms": {
                "bluesky": self.platform_counts.get("bluesky", 0),
                "youtube": self.platform_counts.get("youtube", 0),
            },
            "unique_kols": len(self.kol_counts),
            "updated_at": updated_at_iso,
        }


class StreamState:
    """Holds all in-memory state for the stream processor instance."""

    def __init__(
        self,
        window_minutes: int = 15,
        dedup_cache_size: int = 200_000,
        extract_text_keywords: bool = True,
        weights: ScoringWeights | None = None,
        max_active_kols: int = 0,
        max_active_keywords: int = 0,
        evict_min_age_seconds: float = 60.0,
    ) -> None:
        self.window_minutes = max(1, window_minutes)
        self.window_seconds = float(self.window_minutes * 60)
        self.extract_text_keywords = extract_text_keywords
        self.weights = weights or ScoringWeights()
        # 0 = unlimited. The Bluesky firehose covers the whole network, so without a limit every
        # account ever seen would stay in RAM until the pod is OOM-killed.
        self.max_active_kols = max(0, max_active_kols)
        # 0 = unlimited. Keywords never published are dropped first, the least mentioned first.
        self.max_active_keywords = max(0, max_active_keywords)
        # A KOL is evicted only once its last publication is this old, so that metrics-writer has
        # stored it in PostgreSQL before seed_kol may need it again.
        self.evict_min_age_seconds = max(0.0, evict_min_age_seconds)

        self.dedup = DedupCache(max_size=dedup_cache_size)
        # Ordered by last activity (oldest first), which is the eviction order.
        self.kols: OrderedDict[str, KOLRecord] = OrderedDict()
        # source partition ("topic:partition") -> keyword -> partial count of that partition.
        self.keywords: dict[str, dict[str, KeywordRecord]] = {}

    def keyword_count(self) -> int:
        return sum(len(records) for records in self.keywords.values())

    def seed_kol(self, kol_id: str, saved: dict[str, Any]) -> bool:
        """Restore a KOL's cumulative totals saved in PostgreSQL (kol.kol_scores).

        Called before the first event of a KOL that is not in RAM: after a restart, a rebalance or
        an eviction. Returns False when the KOL is already tracked.
        """
        if kol_id in self.kols:
            return False
        record = KOLRecord(kol_id=kol_id, platform=str(saved.get("platform") or kol_id.split(":", 1)[0]))
        record.handle = saved.get("handle") or None
        followers = saved.get("followers")
        record.followers = followers if isinstance(followers, int) else None
        record.total_events = int(saved.get("total_events") or 0)
        breakdown = saved.get("event_breakdown")
        if isinstance(breakdown, dict):
            for key, value in breakdown.items():
                record.event_breakdown[str(key)] = int(value or 0)
        totals = saved.get("metrics_total") if isinstance(saved.get("metrics_total"), dict) else {}
        record.total_likes = int(totals.get("likes") or 0)
        record.total_shares = int(totals.get("shares") or 0)
        record.total_comments = int(totals.get("comments") or 0)
        record.total_views = int(totals.get("views") or 0)
        record.total_score = float(saved.get("engagement_score") or 0.0)
        # Only the top hashtags are saved, so their counts restart from a small baseline.
        for tag in saved.get("top_hashtags") or []:
            record.hashtag_counts[str(tag)] += 1
        record.last_event_at = saved.get("last_event_at")
        record.last_event_ts = parse_time(record.last_event_at)
        snapshots = saved.get("content_snapshots")
        if isinstance(snapshots, dict):
            for content_key, counts in snapshots.items():
                record.remember_snapshot(str(content_key), metric_counts(counts))
        self.kols[kol_id] = record
        return True

    def evict_inactive(self, now_ts: float | None = None) -> int:
        """Drop the least recently active KOLs that were already published, down to max_active_kols.

        Their totals live on in kol.metrics.kol-scores / PostgreSQL and are restored by seed_kol
        when the KOL shows up again. KOLs whose 15-minute window is empty go first: evicting one
        with a live window would leave its last window_score in PostgreSQL. A KOL published less
        than evict_min_age_seconds ago stays, until metrics-writer has had time to store it.
        """
        if not self.max_active_kols or len(self.kols) <= self.max_active_kols:
            return 0
        now_ts = time.time() if now_ts is None else now_ts
        settled_before = now_ts - self.evict_min_age_seconds
        evicted = 0
        for only_empty_windows in (True, False):
            for kol_id in list(self.kols):
                if len(self.kols) <= self.max_active_kols:
                    return evicted
                record = self.kols[kol_id]
                if record.dirty or record.published_at > settled_before:
                    continue
                if only_empty_windows and record.window_samples:
                    continue
                del self.kols[kol_id]
                evicted += 1
        return evicted

    def trim_keywords(self) -> int:
        """Drop never-published keywords, least mentioned first, down to max_active_keywords.

        Published keywords are kept so that they can still decay to 0 in PostgreSQL.
        """
        if not self.max_active_keywords:
            return 0
        excess = self.keyword_count() - self.max_active_keywords
        if excess <= 0:
            return 0
        unpublished = [
            (record.window_count, source, kw)
            for source, records in self.keywords.items()
            for kw, record in records.items()
            if not record.published
        ]
        unpublished.sort()
        dropped = 0
        for _, source, kw in unpublished[:excess]:
            del self.keywords[source][kw]
            dropped += 1
        for source in [s for s, records in self.keywords.items() if not records]:
            del self.keywords[source]
        return dropped

    def drop_sources(
        self, sources: set[str], updated_at_iso: str | None = None
    ) -> list[tuple[str, dict[str, Any]]]:
        """Forget everything that came from revoked partitions; return keyword updates to publish.

        Call it after the last flush for those partitions. Without it a pod keeps stale KOL totals
        that would overwrite the new owner's if the partition came back, and keeps counting the
        partition's keywords alongside the new owner. The returned payloads set the partition's
        partial keyword counts to 0, so PostgreSQL does not keep them either.
        """
        if updated_at_iso is None:
            updated_at_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        for kol_id in [k for k, record in self.kols.items() if record.source in sources]:
            del self.kols[kol_id]

        zeroed: list[tuple[str, dict[str, Any]]] = []
        for source in sources:
            for keyword, record in (self.keywords.pop(source, None) or {}).items():
                if record.published:
                    record.clear_window()
                    zeroed.append((keyword, record.to_payload(self.window_minutes, updated_at_iso)))
        return zeroed

    def _apply_snapshot_growth(
        self,
        record: KOLRecord,
        content_key: str,
        counts: dict[str, int],
        now_ts: float,
        event_ts: float,
        source: str,
    ) -> bool:
        """Add the growth of a content's counts since its last snapshot. False when nothing grew.

        Counts that went down (an unlike) are not subtracted, and the highest value seen is kept,
        so that winning the like back later is not counted twice. The event's base weight and
        keywords were counted the first time: only the metrics part of the score is added.
        """
        previous = record.snapshots[content_key]
        highest = {name: max(previous[name], counts[name]) for name in METRIC_FIELDS}
        growth = {name: highest[name] - previous[name] for name in METRIC_FIELDS}
        record.remember_snapshot(content_key, highest)
        if not any(growth.values()):
            return False
        self.kols.move_to_end(record.kol_id)
        if source:
            record.source = source
        record.add_contribution(growth, self.weights.metrics_score(growth), now_ts,
                                self.window_seconds, event_ts)
        return True

    def process_event(self, raw_event: Any, now_ts: float, source: str = "") -> bool:
        """Validate, deduplicate, and aggregate a single event read from partition `source`.

        Returns True if the event was newly processed, False if skipped as a duplicate.
        Raises EventValidationError if the event is malformed.
        """
        event = validate_event(raw_event)
        event_id = str(event["event_id"])
        kol_id = str(event["kol_id"])
        platform = str(event["platform"])
        event_type = str(event["event_type"])
        event_ts = event_timestamp(event, now_ts)

        # Collectors send metrics as the content's cumulative counts at collection time (a video's
        # likeCount/viewCount), under the same event_id each time the content is read again. Such
        # a repeat adds only what grew since the last snapshot, never the whole snapshot again.
        has_snapshot = isinstance(event.get("metrics"), dict) and bool(event["metrics"])
        counts = metric_counts(event.get("metrics"))
        known = self.kols.get(kol_id)
        if has_snapshot and known is not None and event_id in known.snapshots:
            return self._apply_snapshot_growth(known, event_id, counts, now_ts, event_ts, source)

        if self.dedup.seen_or_add(event_id, now_ts):
            return False

        event_score = self.weights.calculate_event_score(event_type, counts)
        extracted: list[tuple[str, bool]] = []
        if event_type in KEYWORD_EVENT_TYPES:
            extracted = extract_keywords_and_hashtags(
                event, extract_from_text=self.extract_text_keywords
            )
        hashtags_only = [kw for kw, is_tag in extracted if is_tag]

        kol_record = self.kols.get(kol_id)
        if kol_record is None:
            kol_record = KOLRecord(kol_id=kol_id, platform=platform)
            self.kols[kol_id] = kol_record
        else:
            self.kols.move_to_end(kol_id)
        if source:
            kol_record.source = source

        kol_record.add_event(
            event=event,
            event_score=event_score,
            hashtags=hashtags_only,
            now_ts=now_ts,
            window_seconds=self.window_seconds,
            event_ts=event_ts,
        )
        if has_snapshot:
            kol_record.remember_snapshot(event_id, counts)

        partition_keywords = self.keywords.setdefault(source, {})
        for kw, is_tag in extracted:
            kw_record = partition_keywords.get(kw)
            if kw_record is None:
                kw_record = KeywordRecord(keyword=kw, source=source, is_hashtag=is_tag)
                partition_keywords[kw] = kw_record
            kw_record.add_occurrence(
                is_hashtag=is_tag,
                platform=platform,
                kol_id=kol_id,
                now_ts=now_ts,
                window_seconds=self.window_seconds,
                event_ts=event_ts,
            )

        return True

    def collect_dirty_outputs(
        self,
        now_ts: float,
        top_keywords_limit: int = 100,
        updated_at_iso: str | None = None,
    ) -> tuple[list[tuple[str, dict[str, Any]]], list[tuple[str, dict[str, Any]]]]:
        """Evict expired window items and return `(kol_score_messages, keyword_messages)` to publish.

        Keyword messages are partial counts (one per keyword and source partition). A keyword that
        was published before is published on every change, down to its final count of 0, so
        PostgreSQL never keeps a count that no longer holds. At most `top_keywords_limit` keywords
        are published for the first time per call, the most mentioned (by distinct KOLs) first.
        """
        if updated_at_iso is None:
            updated_at_iso = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

        kol_outputs: list[tuple[str, dict[str, Any]]] = []
        for kol_id, record in self.kols.items():
            record.evict_expired(now_ts, self.window_seconds)
            if record.dirty:
                kol_outputs.append((kol_id, record.to_payload(self.window_minutes, updated_at_iso)))
                record.dirty = False
                record.published_at = now_ts

        updates: list[KeywordRecord] = []
        candidates: list[KeywordRecord] = []
        for source, records in list(self.keywords.items()):
            empty_keys: list[str] = []
            for kw, record in records.items():
                record.evict_expired(now_ts, self.window_seconds)
                if record.window_count == 0 and not record.dirty:
                    empty_keys.append(kw)
                elif record.dirty:
                    if record.published:
                        updates.append(record)
                    elif record.window_count > 0:
                        candidates.append(record)
                    else:
                        record.dirty = False  # never published and already gone: nothing to say
            for kw in empty_keys:
                del records[kw]
            if not records:
                del self.keywords[source]

        candidates.sort(
            key=lambda r: (len(r.kol_counts), r.window_count, r.total_count), reverse=True
        )
        limit = max(1, top_keywords_limit)
        for record in candidates[limit:]:
            record.dirty = False

        keyword_outputs: list[tuple[str, dict[str, Any]]] = []
        for record in updates + candidates[:limit]:
            keyword_outputs.append(
                (record.keyword, record.to_payload(self.window_minutes, updated_at_iso))
            )
            record.dirty = False
            record.published = True

        self.trim_keywords()
        return kol_outputs, keyword_outputs
