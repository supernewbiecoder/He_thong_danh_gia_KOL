"""Keep the latest seven days of hourly keyword details on the PostgreSQL primary."""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone

import psycopg


RETENTION_HOURS = 7 * 24


def retention_cutoff(conn: psycopg.Connection) -> datetime | None:
    return conn.execute("""
        SELECT max(bucket_start) + interval '1 hour' - make_interval(hours => %s)
        FROM kol.keyword_hourly_refreshes
        WHERE bucket_start < date_trunc('hour', statement_timestamp(), 'UTC')
    """, (RETENTION_HOURS,)).fetchone()[0]


def prune_before(conn: psycopg.Connection, cutoff: datetime) -> int:
    bucket, = conn.execute("""
        SELECT min(bucket_start)
        FROM kol.keyword_hourly_counts
        WHERE bucket_start < %s
    """, (cutoff,)).fetchone()
    deleted = 0
    while bucket is not None:
        hour_number = int(bucket.timestamp()) // 3600
        with conn.transaction():
            conn.execute("SET LOCAL lock_timeout = '5s'")
            conn.execute("SET LOCAL statement_timeout = '90s'")
            # Use the same per-hour lock as refresh_keyword_hourly_counts.
            conn.execute("SELECT pg_advisory_xact_lock(hashtext('kol.keyword_hourly_counts'), %s)", (hour_number,))
            deleted += conn.execute(
                "DELETE FROM kol.keyword_hourly_counts WHERE bucket_start = %s", (bucket,),
            ).rowcount
        bucket, = conn.execute("""
            SELECT min(bucket_start)
            FROM kol.keyword_hourly_counts
            WHERE bucket_start > %s AND bucket_start < %s
        """, (bucket, cutoff)).fetchone()
    return deleted


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Delete old rows. By default, only count them.")
    args = parser.parse_args()
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("set DATABASE_URL to the PostgreSQL database")

    try:
        with psycopg.connect(
            dsn, autocommit=True, connect_timeout=5,
            target_session_attrs="read-write" if args.apply else "any",
            application_name="kol-keyword-hourly-retention",
        ) as conn:
            conn.execute("SET statement_timeout = '30s'")
            if not args.apply:
                conn.execute("SET default_transaction_read_only = on")
            cutoff = retention_cutoff(conn)
            if cutoff is None:
                print("No completed keyword refresh. No rows selected.")
                return 0

            cutoff = cutoff.astimezone(timezone.utc)
            if args.apply:
                deleted = prune_before(conn, cutoff)
                print(f"Deleted {deleted} keyword rows before {cutoff.isoformat()}.")
            else:
                count, = conn.execute(
                    "SELECT count(*) FROM kol.keyword_hourly_counts WHERE bucket_start < %s", (cutoff,),
                ).fetchone()
                print(f"Dry run: {count} keyword rows before {cutoff.isoformat()} would be deleted.")
    except psycopg.Error as exc:
        parser.exit(1, f"Keyword retention failed: {exc.diag.message_primary or type(exc).__name__}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
