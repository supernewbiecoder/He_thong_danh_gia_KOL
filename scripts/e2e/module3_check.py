"""Test driver for scripts/test-module-3-local.sh: produce known events, check PostgreSQL.

    python module3_check.py produce <hashtag>        # 1 post per test KOL, tagged #<hashtag>
    python module3_check.py exact <hashtag> <n>      # keyword exact, every KOL has n events
    python module3_check.py after-rebalance          # the phase-1 keyword survived the rebalance
    python module3_check.py snapshot <likes>         # re-send the same video with <likes> likes
    python module3_check.py snapshot-check <likes>   # the video's KOL has <likes> likes, 1 event

KOLs are spread over every input partition (key = kol_id), so with several processor pods every
pod holds part of each keyword: exactly the case where partial counts must add up.
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Producer

BLUESKY_KOLS = [f"bluesky:did:plc:e2e{i:02d}" for i in range(20)]
YOUTUBE_KOLS = [f"youtube:UCe2e{i:02d}" for i in range(10)]
ALL_KOLS = BLUESKY_KOLS + YOUTUBE_KOLS
PHASE1_TAG = "e2e_phase1"
SNAPSHOT_KOL = "youtube:UCe2esnapshot"
SNAPSHOT_EVENT_ID = "6f1d3c2e-0000-4000-8000-00000000e2e5"  # stable, like the collector's
# Long enough for a killed pod's session (45 s) and open transaction (60 s) to time out.
TIMEOUT_SECONDS = 150


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def post(kol_id: str, hashtag: str) -> dict:
    platform, author_id = kol_id.split(":", 1)
    return {
        "event_id": str(uuid.uuid4()),
        "platform": platform,
        "event_type": "post",
        "content_id": f"{kol_id}/{hashtag}",
        "kol_id": kol_id,
        "author": {"id": author_id if platform == "bluesky" else kol_id, "handle": author_id},
        "text": f"bài kiểm thử #{hashtag}",
        "hashtags": [hashtag],
        "metrics": {"likes": 1},
        "lang": "vi",
        "created_at": now_iso(),
        "ingested_at": now_iso(),
    }


def produce(hashtag: str) -> None:
    producer = Producer({"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "acks": "all"})
    for kol_id in ALL_KOLS:
        event = post(kol_id, hashtag)
        producer.produce(f"kol.raw.{event['platform']}", key=kol_id.encode(),
                         value=json.dumps(event, ensure_ascii=False).encode())
    if producer.flush(30) != 0:
        sys.exit("FAIL: Kafka did not confirm every event")
    print(f"produced {len(ALL_KOLS)} posts tagged #{hashtag} for {len(ALL_KOLS)} KOLs")


def connect() -> psycopg.Connection:
    return psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)


def keyword_state(conn: psycopg.Connection, keyword: str) -> tuple[int | None, int | None, list[tuple]]:
    row = conn.execute("SELECT count, unique_kols FROM kol.keyword_metrics WHERE keyword = %s",
                       (keyword,)).fetchone()
    partials = conn.execute(
        "SELECT source_partition, count, unique_kols, updated_at FROM kol.keyword_partials "
        "WHERE keyword = %s ORDER BY source_partition", (keyword,)).fetchall()
    return (row[0], row[1], partials) if row else (None, None, partials)


def kol_events(conn: psycopg.Connection) -> dict[str, int]:
    rows = conn.execute("SELECT kol_id, total_events FROM kol.kol_scores WHERE kol_id = ANY(%s)",
                        (ALL_KOLS,)).fetchall()
    return dict(rows)


def wait_for(description: str, check) -> None:
    deadline = time.monotonic() + TIMEOUT_SECONDS
    last = None
    while time.monotonic() < deadline:
        try:
            ok, last = check()
        except psycopg.Error as exc:  # tables are created by metrics-writer on startup
            ok, last = False, f"PostgreSQL not ready: {exc}"
        if ok:
            print(f"PASS: {description}")
            return
        time.sleep(2)
    sys.exit(f"FAIL: {description}\n  last state: {last}")


def produce_snapshot(likes: int) -> None:
    """The YouTube collector re-reads a video and sends its cumulative counts, same event_id."""
    event = post(SNAPSHOT_KOL, "e2e_video")
    event.update({"event_id": SNAPSHOT_EVENT_ID, "content_id": "e2e-video",
                  "metrics": {"likes": likes, "comments": 0, "views": likes * 10}})
    producer = Producer({"bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"], "acks": "all"})
    producer.produce("kol.raw.youtube", key=SNAPSHOT_KOL.encode(), value=json.dumps(event).encode())
    if producer.flush(30) != 0:
        sys.exit("FAIL: Kafka did not confirm the snapshot")
    print(f"sent the same video (event_id {SNAPSHOT_EVENT_ID[:8]}...) with likes={likes}")


def check_snapshot(likes: int) -> None:
    with connect() as conn:
        def ok():
            row = conn.execute("SELECT (metrics_total->>'likes')::int, total_events FROM kol.kol_scores "
                               "WHERE kol_id = %s", (SNAPSHOT_KOL,)).fetchone()
            return row == (likes, 1), f"(total likes, total_events) = {row}"
        wait_for(f"video KOL: total likes = {likes} (growth only, never the snapshot twice), 1 event", ok)


def check_exact(hashtag: str, expected_events: int) -> None:
    with connect() as conn:
        def keyword_ok():
            count, kols, partials = keyword_state(conn, hashtag)
            return (count == len(ALL_KOLS) and kols == len(ALL_KOLS),
                    f"count={count} unique_kols={kols} partials={len(partials)}")
        wait_for(f"#{hashtag}: count = unique_kols = {len(ALL_KOLS)} (sum of all partitions)", keyword_ok)

        def kols_ok():
            events = kol_events(conn)
            wrong = {k: v for k, v in events.items() if v != expected_events}
            return (len(events) == len(ALL_KOLS) and not wrong,
                    f"{len(events)} KOL(s) stored, wrong totals: {wrong}")
        wait_for(f"every KOL has total_events = {expected_events} (no loss, no double count)", kols_ok)

        _, _, partials = keyword_state(conn, hashtag)
        print(f"  #{hashtag} is spread over {len(partials)} partition(s): "
              + ", ".join(f"{p[0]}={p[1]}" for p in partials))


def check_after_rebalance() -> None:
    """Partitions that stayed keep their window; moved ones were zeroed, never double counted."""
    time.sleep(8)  # let the revoke flush, the zeroed partials and metrics-writer go through
    with connect() as conn:
        count, kols, partials = keyword_state(conn, PHASE1_TAG)
        if count is None:
            sys.exit(f"FAIL: #{PHASE1_TAG} disappeared from kol.keyword_metrics")
        newest = max(p[3] for p in partials)
        fresh_sum = sum(p[1] for p in partials if (newest - p[3]).total_seconds() <= 15 * 60)
        zeroed = [p[0] for p in partials if p[1] == 0]
        print(f"  #{PHASE1_TAG} after rebalance: count={count} unique_kols={kols}, "
              f"{len(zeroed)} partition(s) zeroed: {zeroed}")
        if count != fresh_sum:
            sys.exit(f"FAIL: keyword_metrics.count={count} but the partials add up to {fresh_sum}")
        if count > len(ALL_KOLS):
            sys.exit(f"FAIL: count={count} > {len(ALL_KOLS)} posts: counted twice")
        if count == 0:
            sys.exit("FAIL: the rebalance wiped the window of EVERY partition, not only the moved ones")
        print(f"PASS: #{PHASE1_TAG} = sum of partials, no double count, "
              f"{count}/{len(ALL_KOLS)} kept by the partitions that did not move")


def main() -> None:
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "produce":
        produce(sys.argv[2])
    elif command == "exact":
        check_exact(sys.argv[2], int(sys.argv[3]))
    elif command == "after-rebalance":
        check_after_rebalance()
    elif command == "snapshot":
        produce_snapshot(int(sys.argv[2]))
    elif command == "snapshot-check":
        check_snapshot(int(sys.argv[2]))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
