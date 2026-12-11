"""Streamlit dashboard for the read-only KOL API."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from html import escape
from pathlib import Path
from time import monotonic
from typing import Any
from urllib.parse import quote

import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("KOL_API_URL", "http://127.0.0.1:8000").rstrip("/")
PREVIEW_MODE = os.getenv("KOL_PREVIEW") == "1"
DASHBOARD_PATH = "/api/v1/dashboard"
KOL_LIMIT = 10
KEYWORD_LIMIT = 6
PERIODS = {"30 phút": 30, "1 ngày": 1440, "3 ngày": 4320, "7 ngày": 10080}
PLATFORMS = {"Tất cả": "all", "YouTube": "youtube", "Bluesky": "bluesky"}
PLATFORM_NAMES = {"youtube": "YouTube", "bluesky": "Bluesky"}
TOPICS = {"Tất cả": "all", "Bóng đá": "football", "Giải trí": "entertainment"}
# Màu nền tảng dùng thống nhất cho cột xếp hạng, thanh tỉ lệ từ khóa và cửa sổ chi tiết.
PLATFORM_COLORS = {"youtube": "#e0312f", "bluesky": "#1b7fe0"}
DEFAULT_COLOR = "#14213d"
SORTS = {
    "Điểm tổng": "engagement_score",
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


def api_get(path: str, *, timeout: float = 8, **params: Any) -> dict[str, Any]:
    try:
        response = requests.get(f"{API_URL}{DASHBOARD_PATH}{path}", params=params, timeout=timeout)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as exc:
        st.error(f"API không kết nối được: {exc}")
        st.stop()


@st.cache_data(ttl=10)
def load_summary(platform: str) -> dict[str, Any]:
    if PREVIEW_MODE:
        return {"kols": 0, "events": 0, "engagement_score": 0}
    return api_get("/summary", platform=platform)


@st.cache_data(ttl=10)
def load_kols(platform: str, topic: str, search: str, period: int, sort: str) -> dict[str, Any]:
    if PREVIEW_MODE:
        return {"items": [], "total": 0}
    return api_get(
        "/kols", timeout=15, period=period, platform=platform, topic=topic, search=search, sort=sort, limit=KOL_LIMIT,
    )


@st.cache_data(ttl=10)
def load_top_kols(
    platform: str, topic: str, search: str, period: int, sort: str, page: int, page_size: int,
) -> dict[str, Any]:
    return api_get(
        "/kols/top", timeout=20, period=period, platform=platform, topic=topic, search=search,
        sort=sort, page=page, page_size=page_size,
    )


@st.cache_data(ttl=45)
def load_keywords(platform: str, topic: str, period: int, search: str, kind: str) -> list[dict[str, Any]]:
    if PREVIEW_MODE:
        return []
    return api_get("/keywords", timeout=35, period=period, platform=platform, topic=topic, search=search,
                   kind=kind, limit=KEYWORD_LIMIT)["items"]


@st.cache_data(ttl=10)
def load_keyword_kols(keyword: str, is_hashtag: bool, period: int, platform: str, topic: str) -> dict[str, Any]:
    return api_get(
        "/keywords/kols", timeout=20, keyword=keyword, is_hashtag=is_hashtag, period=period,
        platform=platform, topic=topic,
    )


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


def kol_avatar(row: dict[str, Any]) -> str:
    url = row.get("avatar_url")
    image = ""
    if isinstance(url, str) and url.startswith("https://"):
        css_url = escape(json.dumps(url, ensure_ascii=False), quote=True)
        image = f'<span class="avatar-image" style="background-image:url({css_url})"></span>'
    return f'<span class="rank-avatar" aria-hidden="true">{escape(initials(row))}{image}</span>'


def keyword_name(row: dict[str, Any]) -> str:
    word = row["keyword"]
    return f"#{word.lstrip('#')}" if row["is_hashtag"] else word


def metric_card(label: str, value: str, caption: str = "") -> None:
    st.markdown(
        f'<div class="metric-card"><div>{escape(label)}</div>'
        f'<strong>{escape(value)}</strong><small>{escape(caption)}</small></div>',
        unsafe_allow_html=True,
    )


def platform_legend() -> str:
    return '<div class="legend"><span>YouTube</span><span>Bluesky</span></div>'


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


@st.dialog("KOL liên quan", width="large")
def show_keyword_kols(keyword: dict[str, Any], platform: str, period_label: str, topic_label: str) -> None:
    st.subheader(keyword_name(keyword), anchor=False)
    scope = [f"{period_label} gần nhất", PLATFORM_NAMES.get(platform, "Tất cả nền tảng")]
    if topic_label != "Tất cả":
        scope.append(topic_label)
    st.caption(" · ".join(scope))
    result = load_keyword_kols(keyword["keyword"], keyword["is_hashtag"], PERIODS[period_label],
                               platform, TOPICS[topic_label])
    if not result["items"]:
        st.info("Chưa có KOL có sự kiện khớp với bộ lọc này.")
        return

    st.caption("Xếp theo số bài đăng, bình luận và trả lời khớp, sau đó theo điểm tổng.")
    render_table_with_avatars(result, lambda: keyword_kol_table(result["items"]))


def keyword_kol_table(rows: list[dict[str, Any]]) -> str:
    items = []
    for rank, row in enumerate(rows, 1):
        platform_name = escape(PLATFORM_NAMES.get(row["platform"], row["platform"]))
        items.append(
            f'<tr><td>{rank}</td><td><div class="top-kol-profile">{kol_avatar(row)}'
            f'<div><strong>{escape(kol_name(row))}</strong><small>{platform_name}</small></div></div></td>'
            f'<td>{number(row["matching_events"])}</td><td>{number(row["engagement_score"])}</td></tr>'
        )
    return (
        '<div class="top-kol-scroll"><table class="top-kol-table">'
        '<thead><tr><th scope="col">Hạng</th><th scope="col">KOL</th>'
        '<th scope="col">Sự kiện khớp</th><th scope="col">Điểm tổng</th></tr></thead>'
        f'<tbody>{"".join(items)}</tbody></table></div>'
    )


def render_keywords(platform: str, period_label: str, topic_label: str) -> dict[str, Any] | None:
    platform_label = PLATFORM_NAMES.get(platform, "Mọi nền tảng")
    st.markdown(
        '<div class="panel-heading"><h2>Từ khóa thịnh hành</h2>'
        f'<p>{escape(period_label)} gần nhất · {escape(platform_label)}. Bấm vào từ khóa để xem KOL liên quan.</p></div>',
        unsafe_allow_html=True,
    )
    kind = st.segmented_control("Loại từ khóa", ["Tất cả", "Hashtag", "Từ khóa"], default="Tất cả",
                                label_visibility="collapsed")
    search = st.text_input("Tìm từ khóa", placeholder="Tìm từ khóa hoặc hashtag", label_visibility="collapsed",
                           max_chars=100)
    term = search.strip()
    selected_kind = {"Hashtag": "hashtag", "Từ khóa": "keyword"}.get(kind, "all")
    if term.startswith("#"):
        selected_kind = "hashtag"
    rows = load_keywords(platform, TOPICS[topic_label], PERIODS[period_label], term.lstrip("#"), selected_kind)
    if not rows:
        st.info("Chưa có từ khóa phù hợp.")
        return None

    st.markdown(platform_legend(), unsafe_allow_html=True)
    cards = st.columns(3, gap="small")
    for rank, (column, row) in enumerate(zip(cards, rows[:3]), 1):
        with column, st.container(key=f"keyword-card-{rank}"):
            st.caption(f"Hạng {rank}")
            if st.button(keyword_name(row), key=f"related-keyword-{rank}", use_container_width=True):
                show_keyword_kols(row, platform, period_label, topic_label)
            st.markdown(
                f'<div class="keyword-count"><b>{number(row["count"])}</b><small> lượt dùng</small></div>'
                f'{platform_split(row)}', unsafe_allow_html=True,
            )
    for rank, row in enumerate(rows[3:KEYWORD_LIMIT], 4):
        with st.container(key=f"keyword-row-{rank}"):
            position, name, split, count = st.columns([0.4, 2.4, 1, 0.9], gap="small", vertical_alignment="center")
            position.caption(str(rank))
            if name.button(keyword_name(row), key=f"related-keyword-{rank}", use_container_width=True):
                show_keyword_kols(row, platform, period_label, topic_label)
            split.markdown(platform_split(row), unsafe_allow_html=True)
            count.markdown(f'**{number(row["count"])}**')
    return rows[0]


@st.dialog("Chi tiết KOL", width="large")
def show_kol(row: dict[str, Any], rank: int, visible_count: int, period_label: str) -> None:
    kol_id = quote(row["kol_id"], safe=":")
    detail = api_get(f"/kols/{kol_id}")
    name = escape(kol_name(detail))
    platform = escape(PLATFORM_NAMES.get(detail["platform"], detail["platform"]))
    accent = PLATFORM_COLORS.get(detail["platform"], DEFAULT_COLOR)
    st.markdown(
        f'<div class="detail-header" style="--accent:{accent}">'
        f'{kol_avatar(detail)}<div><small>Hạng {rank}/{visible_count} · {platform}</small>'
        f'<h2>{name}</h2><div>{escape(detail["kol_id"])}</div></div></div>',
        unsafe_allow_html=True,
    )

    for stats in (
        (("Điểm tổng", detail["engagement_score"]), ("Điểm/phút", detail["velocity_per_min"])),
        (("Người theo dõi", detail.get("followers")), (f"Sự kiện trong {period_label}", row.get("period_events"))),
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
        '<div style="--accent:' + accent + '">'
        + "".join(
            f'<div class="event-row"><span>{label}</span><div class="event-track">'
            f'<span style="width:{events.get(key, 0) / maximum * 100:.2f}%"></span></div>'
            f'<b>{number(events.get(key, 0))}</b></div>'
            for key, label in EVENT_LABELS.items()
        )
        + "</div>",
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
            "bucket": "Thời gian", "engagement_score": "Điểm tổng", "window_score": "Điểm cửa sổ",
        })
        data["Thời gian"] = pd.to_datetime(data["Thời gian"])
        st.caption(f'Cửa sổ tính điểm của stream processor hiện tại là {detail["window_minutes"]} phút.')
        st.line_chart(data, x="Thời gian", y=["Điểm tổng", "Điểm cửa sổ"], color=[DEFAULT_COLOR, accent])


def render_ranking(rows: list[dict[str, Any]], period_label: str, sort_label: str) -> None:
    st.markdown(
        '<div class="ranking-heading"><div class="panel-heading">'
        f'<h2>Top {len(rows) or KOL_LIMIT} KOL nổi bật</h2>'
        f'<p>Hoạt động trong {escape(period_label)}, xếp theo {escape(sort_label.lower())}. '
        'Bấm vào một cột để xem chi tiết.</p></div>'
        f'{platform_legend()}</div>',
        unsafe_allow_html=True,
    )
    if not rows:
        st.info("Chưa có dữ liệu KOL phù hợp.")
        return

    sort = SORTS[sort_label]
    values = [row.get(sort) for row in rows]
    maximum = max(1, *(abs(value or 0) for value in values))
    styles = []
    for rank, (row, value) in enumerate(zip(rows, values), 1):
        height = max(28, round(250 * abs(value or 0) / maximum))
        color = PLATFORM_COLORS.get(row["platform"], DEFAULT_COLOR)
        styles.append(f".st-key-rank-slot-{rank}{{--bar-height:{height}px;--bar-color:{color};}}")
    st.markdown("<style>" + "".join(styles) + "</style>", unsafe_allow_html=True)

    with st.container(key="ranking-chart"):
        columns = st.columns(len(rows), gap="small")
        for rank, (column, row, value) in enumerate(zip(columns, rows, values), 1):
            name = kol_name(row)
            platform = row["platform"]
            with column, st.container(key=f"rank-slot-{rank}"):
                st.markdown(
                    f'<div class="rank-top">{kol_avatar(row)}'
                    f'<strong title="{escape(number(value), quote=True)}">{number(value, compact=True)}</strong></div>',
                    unsafe_allow_html=True,
                )
                if st.button(str(rank), key=f"open-rank-{rank}", use_container_width=True):
                    show_kol(row, rank, len(rows), period_label)
                st.markdown(
                    f'<div class="rank-label" title="{escape(name, quote=True)}">'
                    f'<strong>{escape(name)}</strong><span data-platform="{escape(platform, quote=True)}">'
                    f'{escape(PLATFORM_NAMES.get(platform, platform))}</span></div>',
                    unsafe_allow_html=True,
                )


def render_top_kols(platform: str, topic: str, search: str, period: int, sort: str) -> None:
    expanded = st.session_state.get("top_kols_expanded", False)
    if st.button("Thu gọn" if expanded else "Xem thêm", key="toggle-top-kols"):
        expanded = not expanded
        st.session_state["top_kols_expanded"] = expanded
    if not expanded:
        return

    page_size = st.selectbox("Số KOL mỗi trang", (10, 15, 50), key="top-kols-page-size")
    query = (platform, topic, search, period, sort, page_size)
    if st.session_state.get("top_kols_query") != query:
        st.session_state.update(top_kols_query=query, top_kols_page=1)
    page = st.session_state["top_kols_page"]
    result = load_top_kols(platform, topic, search, period, sort, page, page_size)
    if not result["total"]:
        st.info("Chưa có dữ liệu KOL phù hợp.")
        return
    if page > result["total_pages"]:
        st.session_state["top_kols_page"] = result["total_pages"]
        st.rerun()

    start = (page - 1) * page_size + 1
    render_table_with_avatars(result, lambda: top_kol_table(result, start))
    end = start + len(result["items"]) - 1
    st.caption(f"Hạng {start}–{end} / {result['total']} · Trang {page}/{result['total_pages']}")
    previous, following = st.columns(2, gap="small")
    for column, label, destination, disabled in (
        (previous, "Trang trước", page - 1, page <= 1),
        (following, "Trang sau", page + 1, page >= result["total_pages"]),
    ):
        column.button(
            label, disabled=disabled, on_click=st.session_state.update,
            kwargs={"top_kols_page": destination}, use_container_width=True,
        )


def top_kol_table(result: dict[str, Any], start: int) -> str:
    rows = []
    for rank, row in enumerate(result["items"], start):
        name = escape(kol_name(row))
        platform_name = escape(PLATFORM_NAMES.get(row["platform"], row["platform"]))
        rows.append(
            f'<tr><td>{rank}</td><td><div class="top-kol-profile">{kol_avatar(row)}'
            f'<div><strong>{name}</strong><small>{platform_name}</small></div></div></td>'
            f'<td>{number(row["engagement_score"])}</td><td>{number(row["period_events"])}</td>'
            f'<td>{number(row["total_events"])}</td><td>{number(row.get("followers"))}</td></tr>'
        )
    return (
        '<div class="top-kol-scroll"><table class="top-kol-table">'
        f'<caption>Top {result["total"]} KOL</caption><thead><tr><th scope="col">Hạng</th>'
        '<th scope="col">KOL</th><th scope="col">Điểm tổng</th><th scope="col">Sự kiện trong kỳ</th>'
        '<th scope="col">Tổng sự kiện</th><th scope="col">Người theo dõi</th></tr></thead>'
        f'<tbody>{"".join(rows)}</tbody></table></div>'
    )


def render_table_with_avatars(result: dict[str, Any], render: Callable[[], str]) -> None:
    table = st.empty()
    table.markdown(render(), unsafe_allow_html=True)
    pending = result.get("avatars_pending", False)
    missing = {row["kol_id"]: row for row in result["items"] if not row.get("avatar_url")}
    if not pending or not missing:
        return

    now = monotonic()
    first_poll = now + 2
    deadline = now + 20

    @st.fragment(run_every=2)
    def refresh_avatars() -> None:
        nonlocal pending
        now = monotonic()
        if not pending or not missing or now < first_poll or now >= deadline:
            return
        try:
            response = requests.get(
                f"{API_URL}{DASHBOARD_PATH}/kols/avatars", params={"kol_id": list(missing)}, timeout=2,
            )
            response.raise_for_status()
            status = response.json()
        except requests.RequestException:
            return

        pending = status["pending"]
        changed = False
        for kol_id, url in status["avatars"].items():
            row = missing.pop(kol_id, None)
            if row is not None:
                row["avatar_url"] = url
                changed = True
        if changed:
            table.markdown(render(), unsafe_allow_html=True)

    refresh_avatars()


st.set_page_config(page_title="Xếp hạng KOL", page_icon="📊", layout="wide")
stylesheet = Path(__file__).with_name("dashboard.css").read_text(encoding="utf-8")
st.markdown(f"<style>{stylesheet}</style>", unsafe_allow_html=True)

st.markdown(
    '<div class="page-header"><h1>Xếp hạng KOL trên mạng xã hội</h1>'
    '<p>Theo dõi mức độ tương tác trên YouTube và Bluesky, cập nhật liên tục.</p></div>',
    unsafe_allow_html=True,
)
if PREVIEW_MODE:
    st.caption("Chế độ xem trước · Chưa có dữ liệu")

with st.container(key="dashboard-filters", border=True):
    platform_col, topic_col, search_col, period_col, sort_col = st.columns([1.3, 1, 1.5, 1, 1], gap="medium")
    with platform_col:
        platform_label = st.segmented_control("Nền tảng", list(PLATFORMS), default="Tất cả")
    with topic_col:
        topic_label = st.selectbox("Chủ đề", list(TOPICS))
    with search_col:
        search = st.text_input("Tìm KOL", placeholder="Nhập tên hoặc ID của KOL", max_chars=100)
    with period_col:
        period_label = st.selectbox("Hoạt động trong", list(PERIODS))
    with sort_col:
        sort_label = st.selectbox("Sắp xếp theo", list(SORTS))

platform = PLATFORMS[platform_label or "Tất cả"]
topic = TOPICS[topic_label]
period = PERIODS[period_label]
summary = load_summary(platform)
ranking = load_kols(platform, topic, search.strip(), period, SORTS[sort_label])
rows = ranking["items"]

with st.container(key="overview"):
    metrics = (
        ("Sự kiện đã xử lý", number(summary["events"]), "Lũy kế theo nền tảng"),
        ("KOL trong bảng", f'{number(len(rows))}/{number(ranking["total"])}', "Hiển thị / khớp bộ lọc"),
        ("Điểm tương tác", number(summary["engagement_score"], compact=True), "Lũy kế theo nền tảng"),
    )
    metric_columns = st.columns(4, gap="medium")
    for column, metric in zip(metric_columns, metrics):
        with column:
            metric_card(*metric)

with st.container(key="dashboard-panels"):
    left, right = st.columns([2.05, 1], gap="medium")
    with left, st.container(key="ranking-panel", border=True):
        render_ranking(rows, period_label, sort_label)
        if ranking["total"] > KOL_LIMIT:
            render_top_kols(platform, topic, search.strip(), period, SORTS[sort_label])
    with right, st.container(key="keywords-panel", border=True):
        top_keyword = render_keywords(platform, period_label, topic_label)

with metric_columns[-1]:
    metric_card(
        "Từ khóa dẫn đầu", keyword_name(top_keyword) if top_keyword else "—",
        f'{number(top_keyword["count"])} lượt dùng trong {period_label}' if top_keyword else "Chưa có lượt dùng",
    )
