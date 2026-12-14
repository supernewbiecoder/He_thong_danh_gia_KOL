from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class PlatformSummary(BaseModel):
    platform: str
    kols: int
    events: int


class SummaryResponse(BaseModel):
    period_minutes: int
    platform: str
    kols: int
    events: int
    window_events: int
    engagement_score: float
    velocity_per_min: float
    platforms: list[PlatformSummary]


class KOLScore(BaseModel):
    model_config = ConfigDict(extra="allow")

    kol_id: str
    platform: str
    handle: str | None = None
    avatar_url: str | None = None
    followers: int | None = None
    total_events: int
    window_events: int
    window_minutes: int
    event_breakdown: dict[str, Any]
    metrics_total: dict[str, Any]
    metrics_window: dict[str, Any]
    engagement_score: float
    window_score: float
    velocity_per_min: float
    top_hashtags: list[str]
    topic_labels: list[str] = Field(default_factory=list)
    last_event_at: datetime | None = None
    updated_at: datetime


class KOLRankingItem(KOLScore):
    period_events: int | None = None
    score_growth: float | None = None


class KOLRankingSummary(BaseModel):
    events: int
    engagement_score: float
    missing_baseline_kols: int


class KOLListResponse(BaseModel):
    period_minutes: int
    growth_period_minutes: int | None = None
    platform: str
    total: int
    items: list[KOLRankingItem]
    summary: KOLRankingSummary | None = None


class KOLTopPage(KOLListResponse):
    page: int
    page_size: int
    total_pages: int
    avatars_pending: bool


class KOLAvatarsResponse(BaseModel):
    avatars: dict[str, str]
    pending: bool


class ScoreHistoryPoint(BaseModel):
    bucket: datetime
    engagement_score: float
    window_score: float
    velocity_per_min: float
    total_events: int


class KOLHistoryResponse(BaseModel):
    kol_id: str
    days: int
    items: list[ScoreHistoryPoint]


class KeywordMetric(BaseModel):
    keyword: str
    is_hashtag: bool
    count: int
    previous_count: int | None = None
    count_growth: int | None = None
    total_count: int | None
    window_minutes: int
    velocity_per_min: float
    platforms: dict[str, Any]
    unique_kols: int
    updated_at: datetime


class KeywordListResponse(BaseModel):
    period_minutes: int
    effective_period_minutes: int
    platform: str
    total: int
    window_end: datetime | None
    items: list[KeywordMetric]


class KeywordKOL(BaseModel):
    kol_id: str
    platform: str
    handle: str | None = None
    avatar_url: str | None = None
    matching_events: int
    engagement_score: float


class KeywordKOLResponse(BaseModel):
    keyword: str
    is_hashtag: bool
    period_minutes: int
    platform: str
    window_end: datetime | None
    avatars_pending: bool
    items: list[KeywordKOL]


class PlatformBreakdown(BaseModel):
    platform: str
    kols: int
    events: int
    engagement_score: float
