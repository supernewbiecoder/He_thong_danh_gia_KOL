"""Streamlit dashboard for the read-only KOL API."""

from __future__ import annotations

import os
from html import escape
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("KOL_API_URL", "http://127.0.0.1:8000").rstrip("/")
PREVIEW_MODE = os.getenv("KOL_PREVIEW") == "1"
DASHBOARD_PATH = "/api/v1/dashboard"
WINDOW_MINUTES = 15
TOP_LIMIT = 6
PLATFORMS = {"Tất cả": "all", "YouTube": "youtube", "Bluesky": "bluesky"}
PLATFORM_NAMES = {"youtube": "YouTube", "bluesky": "Bluesky"}
SORTS = {
    "Điểm tương tác": "engagement_score",
    "Điểm 15 phút": "window_score",
    "Điểm/phút": "velocity_per_min",
    "Tổng sự kiện": "total_events",
    "Người theo dõi": "followers",
}
EVENT_LABELS = {
    "post": "Bài đăng",
    "comment": "Bình luận",
    "reply": "Trả lời",
    "like": "Thích",
    "repost": "Đăng lại",
    "follow": "Theo dõi",
    "delete": "Xóa",
}


def api_get(path: str, **params: Any) -> dict[str, Any]:
    try:
        response = requests.get(f"{API_URL}{DASHBOARD_PATH}{path}", params=params, timeout=8)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as exc:
        st.error(f"API không kết nối được: {exc}")
        st.stop()


@st.cache_data(ttl=10)
def load_summary(platform: str) -> dict[str, Any]:
    if PREVIEW_MODE:
        return {"kols": 0, "events": 0, "engagement_score": 0}
    return api_get("/summary", period=WINDOW_MINUTES, platform=platform)


@st.cache_data(ttl=10)
def load_kols(platform: str, search: str, sort: str) -> dict[str, Any]:
    if PREVIEW_MODE:
        return {"items": [], "total": 0}
    return api_get(
        "/kols", period=WINDOW_MINUTES, platform=platform, search=search, sort=sort, limit=TOP_LIMIT,
    )


@st.cache_data(ttl=10)
def load_keywords(search: str = "") -> list[dict[str, Any]]:
    if PREVIEW_MODE:
        return []
    return api_get("/keywords", period=WINDOW_MINUTES, search=search, limit=100)["items"]


def number(value: int | float | None, *, compact: bool = False) -> str:
    if value is None:
        return "—"
    if compact:
        for scale, unit in ((1_000_000_000, "tỷ"), (1_000_000, "tr"), (1_000, "nghìn")):
            if abs(value) >= scale:
                return f"{value / scale:.1f}".replace(".", ",") + f" {unit}"
    decimals = 0 if float(value).is_integer() else 2
    return f"{value:,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def kol_name(row: dict[str, Any]) -> str:
    return row.get("handle") or row["kol_id"]


def initials(row: dict[str, Any]) -> str:
    handle = (row.get("handle") or "").lstrip("@").removesuffix(".bsky.social")
    parts = handle.replace(".", " ").replace("_", " ").replace("-", " ").split()
    if len(parts) > 1:
        return (parts[0][0] + parts[1][0]).upper()
    return (handle[:2] or PLATFORM_NAMES.get(row["platform"], row["platform"])[:2]).upper()


def keyword_name(row: dict[str, Any]) -> str:
    word = row["keyword"]
    return f"#{word.lstrip('#')}" if row["is_hashtag"] else word


def metric_card(label: str, value: str, caption: str = "") -> None:
    st.markdown(
        f'<div class="metric-card"><div>{escape(label)}</div>'
        f'<strong>{escape(value)}</strong><small>{escape(caption)}</small></div>',
        unsafe_allow_html=True,
    )


def platform_split(row: dict[str, Any]) -> str:
    counts = row.get("platforms") or {}
    youtube = counts.get("youtube", 0)
    bluesky = counts.get("bluesky", 0)
    total = youtube + bluesky
    if not total:
        return ""
    share = youtube / total * 100
    return (
        f'<div class="platform-split" role="img" aria-label="YouTube {number(youtube)}, '
        f'Bluesky {number(bluesky)}" title="YouTube {number(youtube)} · Bluesky {number(bluesky)}">'
        f'<span style="width:{share:.2f}%"></span></div>'
    )


def render_keywords() -> None:
    st.subheader("Từ khóa thịnh hành", anchor=False)
    st.caption("Lượt dùng trong 15 phút gần nhất · Tất cả nền tảng")
    kind = st.segmented_control("Loại từ khóa", ["Tất cả", "Hashtag", "Từ khóa"], default="Tất cả",
                                label_visibility="collapsed")
    search = st.text_input("Tìm từ khóa", placeholder="Tìm từ khóa hoặc hashtag", label_visibility="collapsed",
                           max_chars=100)
    rows = load_keywords(search.strip().lstrip("#"))
    if kind in ("Hashtag", "Từ khóa"):
        rows = [row for row in rows if row["is_hashtag"] == (kind == "Hashtag")]
    if not rows:
        st.info("Chưa có từ khóa phù hợp.")
        return

    st.markdown(
        '<div class="keyword-legend"><span>YouTube</span><span>Bluesky</span></div>',
        unsafe_allow_html=True,
    )
    cards = st.columns(3, gap="small")
    for rank, (column, row) in enumerate(zip(cards, rows[:3]), 1):
        name = escape(keyword_name(row), quote=True)
        featured = " featured" if rank == 1 else ""
        column.markdown(
            f'<div class="keyword-card{featured}"><small>Hạng {rank}</small>'
            f'<strong class="keyword-name" title="{name}">{name}</strong>'
            f'<b>{number(row["count"])}</b><small>lượt dùng</small>{platform_split(row)}</div>',
            unsafe_allow_html=True,
        )
    if len(rows) > 3:
        items = []
        for rank, row in enumerate(rows[3:TOP_LIMIT], 4):
            name = escape(keyword_name(row), quote=True)
            items.append(
                f'<div class="keyword-row"><span>{rank}</span><strong title="{name}">{name}</strong>'
                f'{platform_split(row)}<b>{number(row["count"])}</b></div>'
            )
        st.markdown("".join(items), unsafe_allow_html=True)


@st.dialog("Chi tiết KOL", width="large")
def show_kol(row: dict[str, Any], rank: int, visible_count: int) -> None:
    kol_id = quote(row["kol_id"], safe=":")
    detail = api_get(f"/kols/{kol_id}")
    name = escape(kol_name(detail))
    platform = escape(PLATFORM_NAMES.get(detail["platform"], detail["platform"]))
    st.markdown(
        f'<div class="detail-header"><small>Hạng {rank} trên {visible_count} KOL · {platform}</small>'
        f'<h2>{name}</h2><div>{escape(detail["kol_id"])}</div></div>',
        unsafe_allow_html=True,
    )

    for stats in (
        (("Điểm tương tác", detail["engagement_score"]), ("Điểm/phút", detail["velocity_per_min"])),
        (("Người theo dõi", detail.get("followers")), ("Sự kiện 15 phút", detail["window_events"])),
    ):
        for column, (label, value) in zip(st.columns(2), stats):
            with column:
                metric_card(label, number(value, compact=label != "Điểm/phút"))

    st.subheader("Chỉ số tương tác", anchor=False)
    metrics = detail["metrics_total"]
    left, right = st.columns(2)
    for column, entries in (
        (left, (("Lượt thích", "likes"), ("Bình luận", "comments"))),
        (right, (("Lượt chia sẻ", "shares"), ("Lượt xem", "views"))),
    ):
        column.markdown(
            "".join(f'<div class="detail-stat"><span>{label}</span><b>{number(metrics.get(key))}</b></div>'
                    for label, key in entries),
            unsafe_allow_html=True,
        )

    st.subheader("Cơ cấu sự kiện", anchor=False)
    events = detail["event_breakdown"]
    maximum = max([1, *events.values()])
    st.markdown(
        "".join(
            f'<div class="event-row"><span>{label}</span><div class="event-track">'
            f'<span style="width:{events.get(key, 0) / maximum * 100:.2f}%"></span></div>'
            f'<b>{number(events.get(key, 0))}</b></div>'
            for key, label in EVENT_LABELS.items()
        ),
        unsafe_allow_html=True,
    )

    if detail["top_hashtags"]:
        st.subheader("Hashtag nổi bật", anchor=False)
        st.markdown(
            '<div class="hashtag-list">'
            + "".join(f'<span>#{escape(tag.lstrip("#"))}</span>' for tag in detail["top_hashtags"])
            + "</div>",
            unsafe_allow_html=True,
        )

    history = api_get(f"/kols/{kol_id}/history", days=7)["items"]
    if history:
        st.subheader("Lịch sử điểm 7 ngày", anchor=False)
        data = pd.DataFrame(history).rename(columns={
            "bucket": "Thời gian", "engagement_score": "Điểm tổng", "window_score": "Điểm 15 phút",
        })
        data["Thời gian"] = pd.to_datetime(data["Thời gian"])
        st.line_chart(data, x="Thời gian", y=["Điểm tổng", "Điểm 15 phút"], color=["#f65518", "#1777d4"])


def render_ranking(rows: list[dict[str, Any]], sort_label: str) -> None:
    st.markdown(
        f'<div class="ranking-heading"><span>TOP {len(rows) or TOP_LIMIT} KOL</span>'
        '<h1>KOL nổi bật trên social media</h1>'
        f'<p>{escape(sort_label)} · Bấm vào cột để xem chi tiết</p></div>',
        unsafe_allow_html=True,
    )
    if not rows:
        st.info("Chưa có dữ liệu KOL phù hợp.")
        return

    sort = SORTS[sort_label]
    values = [row.get(sort) for row in rows]
    maximum = max(1, *(abs(value or 0) for value in values))
    styles = []
    for rank, value in enumerate(values, 1):
        height = max(28, round(250 * abs(value or 0) / maximum))
        styles.append(f".st-key-rank-slot-{rank}{{--bar-height:{height}px;}}")
    st.markdown("<style>" + "".join(styles) + "</style>", unsafe_allow_html=True)

    with st.container(key="ranking-chart"):
        columns = st.columns(len(rows), gap="small")
        for rank, (column, row, value) in enumerate(zip(columns, rows, values), 1):
            name = kol_name(row)
            platform = row["platform"]
            with column, st.container(key=f"rank-slot-{rank}"):
                st.markdown(
                    f'<div class="rank-top"><span class="rank-avatar">{escape(initials(row))}</span>'
                    f'<strong title="{escape(number(value), quote=True)}">{number(value, compact=True)}</strong></div>',
                    unsafe_allow_html=True,
                )
                if st.button(str(rank), key=f"open-rank-{rank}", use_container_width=True):
                    show_kol(row, rank, len(rows))
                st.markdown(
                    f'<div class="rank-label" title="{escape(name, quote=True)}">'
                    f'<strong>{escape(name)}</strong><span data-platform="{escape(platform, quote=True)}">'
                    f'{escape(PLATFORM_NAMES.get(platform, platform))}</span></div>',
                    unsafe_allow_html=True,
                )


st.set_page_config(page_title="Xếp hạng KOL", page_icon="📊", layout="wide")
stylesheet = Path(__file__).with_name("dashboard.css").read_text(encoding="utf-8")
st.markdown(f"<style>{stylesheet}</style>", unsafe_allow_html=True)

if PREVIEW_MODE:
    st.caption("Chế độ xem trước · Chưa có dữ liệu")

overview = st.container(key="overview")
with st.container(key="dashboard-filters", border=True):
    platform_col, search_col, sort_col = st.columns([1.2, 1.6, 1], gap="medium", vertical_alignment="center")
    with platform_col:
        platform_label = st.segmented_control("Nền tảng", list(PLATFORMS), default="Tất cả")
    with search_col:
        search = st.text_input("Tìm KOL", placeholder="Nhập tên hoặc ID của KOL", max_chars=100)
    with sort_col:
        sort_label = st.selectbox("Sắp xếp theo", list(SORTS))

platform = PLATFORMS[platform_label or "Tất cả"]
summary = load_summary(platform)
ranking = load_kols(platform, search.strip(), SORTS[sort_label])
rows = ranking["items"]
keywords = load_keywords()
top_keyword = keywords[0] if keywords else None

with overview:
    metrics = (
        ("Sự kiện đã xử lý", number(summary["events"]), "Tính lũy kế"),
        ("KOL trong bảng", f'{number(len(rows))}/{number(ranking["total"])}', "Hiển thị / khớp bộ lọc"),
        ("Điểm tương tác", number(summary["engagement_score"], compact=True), "Tính lũy kế"),
        ("Từ khóa dẫn đầu", keyword_name(top_keyword) if top_keyword else "—",
         f'{number(top_keyword["count"])} lượt dùng trong 15 phút' if top_keyword else "Chưa có lượt dùng"),
    )
    for column, metric in zip(st.columns(4, gap="medium"), metrics):
        with column:
            metric_card(*metric)

with st.container(key="dashboard-panels"):
    left, right = st.columns([2.05, 1], gap="medium")
    with left, st.container(key="ranking-panel", border=True):
        render_ranking(rows, sort_label)
    with right, st.container(key="keywords-panel", border=True):
        render_keywords()
