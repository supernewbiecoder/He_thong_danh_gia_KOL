from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request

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
DEFAULT_ACTIVITY_PERIOD = 30
ACTIVITY_PERIODS = (DEFAULT_ACTIVITY_PERIOD, 1440, 4320, 10080)
DashboardTopic = Literal["all", "football", "entertainment"]


def platform_value(platform: str) -> str | None:
    if platform not in ("all", "bluesky", "youtube"):
        raise HTTPException(status_code=400, detail="platform must be all, bluesky, or youtube")
    return None if platform == "all" else platform


def period_value(period: int) -> int:
    if period != 15:
        raise HTTPException(status_code=400, detail="only the existing 15-minute window is available")
    return period


def check_ranking_period(period: int) -> None:
    if period not in ACTIVITY_PERIODS:
        raise HTTPException(status_code=400, detail="period must be 30, 1440, 4320, or 10080 minutes")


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
    topic: DashboardTopic,
) -> tuple[list[dict[str, Any]], int]:
    check_ranking_period(period)
    if sort not in ("engagement_score", "window_score", "velocity_per_min", "total_events", "followers"):
        raise HTTPException(status_code=400, detail=f"unsupported sort: {sort}")
    selected_platform = platform_value(platform)
    with get_connection(request) as connection:
        rows, total = DashboardRepository(connection).list_kols(
            period, selected_platform, search, sort, limit, offset, topic=None if topic == "all" else topic,
        )
    return rows, total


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
    period: int = Query(DEFAULT_ACTIVITY_PERIOD, description="Activity period in minutes: 30, 1440, 4320, or 10080"),
    platform: str = Query("all"), search: str = Query("", max_length=100),
    sort: str = Query("engagement_score"), limit: int = Query(10, ge=1, le=100), offset: int = Query(0, ge=0),
    topic: DashboardTopic = Query("all"),
) -> KOLListResponse:
    rows, total = ranked_kols(request, period, platform, search, sort, limit, offset, topic)
    attach_avatars(request, rows)
    return KOLListResponse(period_minutes=period, platform=platform, total=total, items=serialize_rows(rows))


@router.get("/kols/top", response_model=KOLTopPage)
def top_kols(
    request: Request,
    period: int = Query(DEFAULT_ACTIVITY_PERIOD, description="Activity period in minutes: 30, 1440, 4320, or 10080"),
    platform: str = Query("all"), search: str = Query("", max_length=100), sort: str = Query("engagement_score"),
    page: int = Query(1, ge=1), page_size: int = Query(10, description="Rows per page: 10, 15, or 50"),
    topic: DashboardTopic = Query("all"),
) -> KOLTopPage:
    if page_size not in (10, 15, 50):
        raise HTTPException(status_code=400, detail="page_size must be 10, 15, or 50")
    offset = min((page - 1) * page_size, TOP_KOL_LIMIT)
    limit = min(page_size, TOP_KOL_LIMIT - offset)
    rows, matching_count = ranked_kols(request, period, platform, search, sort, limit, offset, topic)
    total = min(matching_count, TOP_KOL_LIMIT)
    pending = attach_cached_avatars(request, rows)
    return KOLTopPage(
        period_minutes=period, platform=platform, page=page, page_size=page_size,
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
    period: int = Query(DEFAULT_ACTIVITY_PERIOD), limit: int = Query(20, ge=1, le=100),
    search: str = Query("", max_length=100),
    platform: str = Query("all"), kind: Literal["all", "hashtag", "keyword"] = Query("all"),
    topic: DashboardTopic = Query("all"),
) -> KeywordListResponse:
    check_ranking_period(period)
    selected_platform = platform_value(platform)
    with get_connection(request) as connection:
        rows = DashboardRepository(connection).keywords(
            search, limit, period, selected_platform, kind, topic=None if topic == "all" else topic,
        )
    return KeywordListResponse(period_minutes=period, platform=platform, total=len(rows), items=serialize_rows(rows))


@router.get("/keywords/kols", response_model=KeywordKOLResponse)
def keyword_kols(
    request: Request,
    keyword: str = Query(..., min_length=1, max_length=500), is_hashtag: bool = Query(False),
    period: int = Query(DEFAULT_ACTIVITY_PERIOD), platform: str = Query("all"),
    topic: DashboardTopic = Query("all"),
) -> KeywordKOLResponse:
    check_ranking_period(period)
    selected_platform = platform_value(platform)
    keyword = keyword.strip()
    is_hashtag = is_hashtag or keyword.startswith("#")
    keyword = (keyword.lstrip("#") if is_hashtag else keyword).strip().lower()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword must not be blank")
    with get_connection(request) as connection:
        rows = DashboardRepository(connection).keyword_kols(
            keyword, is_hashtag, period, selected_platform, topic=None if topic == "all" else topic,
        )
    pending = attach_cached_avatars(request, rows)
    return KeywordKOLResponse(
        keyword=keyword, is_hashtag=is_hashtag, period_minutes=period, platform=platform,
        avatars_pending=pending, items=rows,
    )


@router.get("/platform-breakdown", response_model=list[PlatformBreakdown])
def platform_breakdown(request: Request) -> list[PlatformBreakdown]:
    with get_connection(request) as connection:
        rows = DashboardRepository(connection).platform_breakdown()
    return serialize_rows(rows)
