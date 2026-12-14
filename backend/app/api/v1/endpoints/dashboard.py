from __future__ import annotations

from datetime import timezone
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import AwareDatetime

from ....core.database import get_connection
from ....repositories.dashboard import DashboardRepository
from ....schemas.dashboard import (
    KOLAvatarsResponse,
    KOLHistoryResponse,
    KOLListResponse,
    KOLScore,
    KOLTopPage,
    KeywordKOLResponse,
    KeywordListResponse,
    PlatformBreakdown,
    SummaryResponse,
)
from ....services.dashboard import serialize_rows

router = APIRouter()
TOP_KOL_LIMIT = 100
RANKING_PERIODS = (0, 30, 1440, 4320, 10080)
KEYWORD_PERIODS = (60, 1440, 4320, 10080)
DashboardTopic = Literal["all", "football", "entertainment"]


def platform_value(platform: str) -> str | None:
    if platform not in ("all", "bluesky", "youtube"):
        raise HTTPException(status_code=400, detail="platform must be all, bluesky, or youtube")
    return None if platform == "all" else platform


def period_value(period: int) -> int:
    if period != 15:
        raise HTTPException(status_code=400, detail="only the existing 15-minute window is available")
    return period


def check_keyword_period(period: int) -> None:
    if period not in KEYWORD_PERIODS:
        raise HTTPException(status_code=400, detail="keyword period must be 60, 1440, 4320, or 10080 minutes")


def attach_avatars(request: Request, rows: list[dict[str, Any]]) -> None:
    avatars = request.app.state.kol_avatars.get_many(row["kol_id"] for row in rows)
    for row in rows:
        row["avatar_url"] = avatars.get(row["kol_id"])


def attach_cached_avatars(request: Request, rows: list[dict[str, Any]]) -> bool:
    kol_ids = [row["kol_id"] for row in rows]
    avatar_service = request.app.state.kol_avatars
    avatar_service.get_many(kol_ids, wait=False)
    avatars, pending = avatar_service.cached_many(kol_ids)
    for row in rows:
        row["avatar_url"] = avatars.get(row["kol_id"])
    return pending


def ranked_kols(
    request: Request, period: int, platform: str, search: str, sort: str, limit: int, offset: int,
    topic: DashboardTopic, *, include_summary: bool = False,
) -> tuple[list[dict[str, Any]], int, int | None, dict[str, Any] | None]:
    if period not in RANKING_PERIODS:
        raise HTTPException(status_code=400, detail="ranking period must be 0, 30, 1440, 4320, or 10080 minutes")
    if sort not in ("engagement_score", "window_score", "velocity_per_min", "total_events", "followers", "score_growth"):
        raise HTTPException(status_code=400, detail=f"unsupported sort: {sort}")
    if sort == "score_growth" and period == 0:
        raise HTTPException(status_code=400, detail="score_growth requires a finite period")
    selected_platform = platform_value(platform)
    with get_connection(request) as connection:
        repository = DashboardRepository(connection)
        rows, total, summary = repository.list_kols(
            period, selected_platform, search, sort, limit, offset, topic=topic, include_summary=include_summary,
        )
    return rows, total, period if sort == "score_growth" else None, summary


@router.get("/summary", response_model=SummaryResponse)
def summary(request: Request, period: int = Query(15), platform: str = Query("all")) -> SummaryResponse:
    period_value(period)
    with get_connection(request) as connection:
        score, platforms = DashboardRepository(connection).summary(platform_value(platform))
    return SummaryResponse(
        period_minutes=period, platform=platform, kols=int(score["kols"]),
        events=int(score["events"]), window_events=int(score["window_events"]),
        engagement_score=float(score["engagement_score"]),
        velocity_per_min=float(score["velocity_per_min"]), platforms=platforms,
    )


@router.get("/kols", response_model=KOLListResponse)
def kols(
    request: Request,
    period: int = Query(0, description="Last activity in minutes: 0 (all time), 30, 1440, 4320, or 10080"),
    platform: str = Query("all"), search: str = Query("", max_length=100),
    sort: str = Query("engagement_score"), limit: int = Query(10, ge=1, le=100), offset: int = Query(0, ge=0),
    topic: DashboardTopic = Query("all"),
    include_summary: bool = Query(False),
) -> KOLListResponse:
    rows, total, growth_period, summary = ranked_kols(
        request, period, platform, search, sort, limit, offset, topic, include_summary=include_summary,
    )
    attach_avatars(request, rows)
    return KOLListResponse(
        period_minutes=period, growth_period_minutes=growth_period, platform=platform,
        total=total, items=serialize_rows(rows), summary=summary,
    )


@router.get("/kols/top", response_model=KOLTopPage)
def top_kols(
    request: Request,
    period: int = Query(0, description="Last activity in minutes: 0 (all time), 30, 1440, 4320, or 10080"),
    platform: str = Query("all"), search: str = Query("", max_length=100), sort: str = Query("engagement_score"),
    page: int = Query(1, ge=1), page_size: int = Query(10, description="Rows per page: 10, 15, or 50"),
    topic: DashboardTopic = Query("all"),
) -> KOLTopPage:
    if page_size not in (10, 15, 50):
        raise HTTPException(status_code=400, detail="page_size must be 10, 15, or 50")
    offset = min((page - 1) * page_size, TOP_KOL_LIMIT)
    limit = min(page_size, TOP_KOL_LIMIT - offset)
    rows, matching_count, growth_period, _ = ranked_kols(request, period, platform, search, sort, limit, offset, topic)
    total = min(matching_count, TOP_KOL_LIMIT)
    pending = attach_cached_avatars(request, rows)
    return KOLTopPage(
        period_minutes=period, growth_period_minutes=growth_period, platform=platform, page=page, page_size=page_size,
        total=total, total_pages=(total + page_size - 1) // page_size,
        avatars_pending=pending, items=serialize_rows(rows),
    )


@router.get("/kols/avatars", response_model=KOLAvatarsResponse)
def kol_avatars(request: Request, kol_id: list[str] = Query(..., min_length=1, max_length=50)) -> KOLAvatarsResponse:
    avatars, pending = request.app.state.kol_avatars.cached_many(kol_id)
    return KOLAvatarsResponse(avatars=avatars, pending=pending)


@router.get("/kols/{kol_id}/history", response_model=KOLHistoryResponse)
def kol_history(request: Request, kol_id: str, days: int = Query(7, ge=1, le=30)) -> KOLHistoryResponse:
    with get_connection(request) as connection:
        rows = DashboardRepository(connection).history(kol_id, days)
    return KOLHistoryResponse(kol_id=kol_id, days=days, items=serialize_rows(rows))


@router.get("/kols/{kol_id}", response_model=KOLScore)
def kol_detail(request: Request, kol_id: str) -> KOLScore:
    with get_connection(request) as connection:
        row = DashboardRepository(connection).get_kol(kol_id)
    if row is None:
        raise HTTPException(status_code=404, detail="KOL not found")
    attach_avatars(request, [row])
    return KOLScore.model_validate(row)


@router.get("/keywords", response_model=KeywordListResponse)
def keywords(
    request: Request,
    period: int = Query(1440), limit: int = Query(20, ge=1, le=100),
    search: str = Query("", max_length=100),
    platform: str = Query("all"), kind: Literal["all", "hashtag", "keyword"] = Query("all"),
    topic: DashboardTopic = Query("all"), sort: Literal["usage", "growth"] = Query("usage"),
) -> KeywordListResponse:
    check_keyword_period(period)
    selected_platform = platform_value(platform)
    with get_connection(request) as connection:
        repository = DashboardRepository(connection)
        window_end = repository.keyword_window_end(period, allow_partial=sort == "growth")
        effective = period if window_end is not None else 0
        rows = repository.keywords(
            search, limit, effective, selected_platform, kind,
            topic=topic, window_end=window_end, compare_previous=sort == "growth",
        ) if window_end is not None else []
    return KeywordListResponse(
        period_minutes=period, effective_period_minutes=effective, platform=platform,
        total=len(rows), window_end=window_end, items=serialize_rows(rows),
    )


@router.get("/keywords/kols", response_model=KeywordKOLResponse)
def keyword_kols(
    request: Request,
    keyword: str = Query(..., min_length=1, max_length=500), is_hashtag: bool = Query(False),
    period: int = Query(1440), platform: str = Query("all"),
    topic: DashboardTopic = Query("all"), window_end: AwareDatetime | None = Query(None),
    allow_partial: bool = Query(False),
) -> KeywordKOLResponse:
    if period != 60 and (not 1440 <= period <= 10080 or period % 1440):
        raise HTTPException(status_code=400, detail="keyword drilldown period must be one hour or one to seven whole days")
    selected_platform = platform_value(platform)
    if window_end is not None:
        window_end = window_end.astimezone(timezone.utc)
        if window_end != window_end.replace(minute=0, second=0, microsecond=0):
            raise HTTPException(status_code=400, detail="window_end must be aligned to a whole UTC hour")
    keyword = keyword.strip()
    is_hashtag = is_hashtag or keyword.startswith("#")
    keyword = (keyword.lstrip("#") if is_hashtag else keyword).strip().lower()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword must not be blank")
    with get_connection(request) as connection:
        repository = DashboardRepository(connection)
        window_end = repository.keyword_window_end(period, window_end, allow_partial=allow_partial)
        rows = repository.keyword_kols(
            keyword, is_hashtag, period, selected_platform, topic=topic, window_end=window_end,
        ) if window_end is not None else []
    pending = attach_cached_avatars(request, rows)
    return KeywordKOLResponse(
        keyword=keyword, is_hashtag=is_hashtag, period_minutes=period, platform=platform,
        window_end=window_end, avatars_pending=pending, items=rows,
    )


@router.get("/platform-breakdown", response_model=list[PlatformBreakdown])
def platform_breakdown(request: Request) -> list[PlatformBreakdown]:
    with get_connection(request) as connection:
        rows = DashboardRepository(connection).platform_breakdown()
    return serialize_rows(rows)
