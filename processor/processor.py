"""Main Kafka Consumer -> In-Memory Aggregator -> Kafka Producer loop for Module 3.

Usage:
    python -m processor.processor
    python processor/processor.py --bootstrap 127.0.0.1:9092 --flush-interval 5

Exactly-once: every flush publishes its results (and any DLQ records) and commits the consumed
offsets in ONE Kafka transaction. A crash before the commit aborts the transaction: the restarted
pod re-reads the same events and finds the totals of the last commit in PostgreSQL (metrics-writer
reads with isolation.level=read_committed), so nothing is counted twice or lost.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Allow running directly as `python processor/processor.py` or as `python -m processor.processor`
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from confluent_kafka import (
    TIMESTAMP_NOT_AVAILABLE,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from prometheus_client import start_http_server

from processor.config import ProcessorConfig, parse_config
from processor.metrics import (
    ACTIVE_KEYWORDS,
    ACTIVE_KOLS,
    ASSIGNED_PARTITIONS,
    DEDUP_CACHE_ENTRIES,
    DELIVERY_FAILURES,
    DLQ_MESSAGES,
    E2E_LATENCY,
    EVENTS_CONSUMED,
    EVENTS_DEDUPLICATED,
    KEYWORDS_PUBLISHED,
    KOLS_EVICTED,
    KOLS_RESTORED,
    PROCESSING_LATENCY,
    REBALANCES,
    RESTORE_WAIT,
    SCORES_PUBLISHED,
    TRANSACTIONS,
)
from processor.state import EventValidationError, StreamState
from processor.store import ScoreStore

stop_event = threading.Event()
TRANSACTION_TIMEOUT_SEC = 30.0


class RestartRequired(RuntimeError):
    """The in-memory state no longer matches what Kafka committed: exit and start again clean."""


def source_of(topic: str, partition: int) -> str:
    """Name of an input partition, as carried in keyword payloads (source_partition)."""
    return f"{topic}:{partition}"


def build_producer(config: ProcessorConfig, instance_id: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "client.id": f"stream-processor-producer-{instance_id}",
            # Unique per process. With KIP-447 (Kafka 2.5+) zombie fencing goes through the consumer
            # group metadata, so the id does not have to survive a restart.
            "transactional.id": f"stream-processor-{instance_id}",
            "transaction.timeout.ms": 60_000,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 10,
            "batch.size": 131072,
            "queue.buffering.max.messages": 200_000,
        }
    )


def build_consumer(config: ProcessorConfig, instance_id: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.group_id,
            "client.id": f"stream-processor-consumer-{instance_id}",
            "auto.offset.reset": config.offset_reset,
            # Offsets are committed inside the producer's transactions, never by the consumer.
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            # Incremental rebalancing: when a pod joins or leaves, only the partitions that change
            # owner are revoked. With the default (eager) protocol every pod gives up EVERY
            # partition on each rebalance, and dropping their state would empty every window.
            "partition.assignment.strategy": "cooperative-sticky",
        }
    )


class Output:
    """Transactional publisher: everything sent between two commits is published atomically,
    together with the consumed offsets."""

    def __init__(self, producer: Producer, consumer: Consumer) -> None:
        self.producer = producer
        self.consumer = consumer
        self.open = False
        producer.init_transactions(TRANSACTION_TIMEOUT_SEC)

    def begin(self) -> None:
        if not self.open:
            self.producer.begin_transaction()
            self.open = True

    def send(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        self.begin()
        encoded_key = key.encode("utf-8")
        encoded_val = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        def on_delivery(err, _msg) -> None:
            if err is not None:
                DELIVERY_FAILURES.labels(topic=topic).inc()
                print(f"[processor] delivery failed on {topic}: {err}", file=sys.stderr)

        while True:
            try:
                self.producer.produce(topic, key=encoded_key, value=encoded_val, on_delivery=on_delivery)
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.1)

    def commit(self, with_offsets: bool) -> None:
        """Commit the open transaction, with the consumer's current positions when asked."""
        if with_offsets:
            self.begin()
        if not self.open:
            return
        try:
            if with_offsets:
                assignment = self.consumer.assignment()
                positions = [tp for tp in self.consumer.position(assignment) if tp.offset >= 0]
                if positions:
                    self.producer.send_offsets_to_transaction(
                        positions, self.consumer.consumer_group_metadata(), TRANSACTION_TIMEOUT_SEC
                    )
            self._commit_with_retries()
        except KafkaException as exc:
            self._fail(exc)
        self.open = False
        TRANSACTIONS.labels(result="committed").inc()

    def _commit_with_retries(self) -> None:
        for attempt in range(5):
            try:
                self.producer.commit_transaction(TRANSACTION_TIMEOUT_SEC)
                return
            except KafkaException as exc:
                if not exc.args[0].retriable() or attempt == 4:
                    raise
                time.sleep(0.5 * (attempt + 1))

    def abort(self) -> None:
        if self.open:
            try:
                self.producer.abort_transaction(TRANSACTION_TIMEOUT_SEC)
                TRANSACTIONS.labels(result="aborted").inc()
            except KafkaException as exc:
                print(f"[processor] abort_transaction failed: {exc}", file=sys.stderr)
            self.open = False

    def _fail(self, exc: KafkaException) -> None:
        error = exc.args[0]
        print(f"[processor] transaction failed ({error}); aborting and restarting", file=sys.stderr)
        if not error.fatal():
            self.abort()
        self.open = False
        TRANSACTIONS.labels(result="failed").inc()
        raise RestartRequired(str(error)) from exc


class WriterSync:
    """Waits until metrics-writer has stored every committed KOL score in PostgreSQL.

    Before restoring KOLs from PostgreSQL after an assignment, the previous owner's last
    results (committed just before it gave the partition away) must have reached the table,
    or the restored totals would miss them. The check reads metrics-writer's committed offsets
    on kol.metrics.kol-scores; this consumer never subscribes, so it never joins that group.
    """

    def __init__(self, config: ProcessorConfig) -> None:
        self.topic = config.scores_topic
        self.timeout = config.restore_wait_sec
        self.consumer = Consumer({
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.metrics_writer_group,
            "enable.auto.commit": False,
        })

    def wait(self) -> bool:
        if self.timeout <= 0:
            return True
        started = time.monotonic()
        try:
            metadata = self.consumer.list_topics(self.topic, timeout=5)
            partitions = [TopicPartition(self.topic, p) for p in metadata.topics[self.topic].partitions]
            targets = {tp.partition: self.consumer.get_watermark_offsets(tp, timeout=5)[1] for tp in partitions}
            while True:
                committed = self.consumer.committed(partitions, timeout=5)
                behind = {tp.partition: targets[tp.partition] - max(tp.offset, 0)
                          for tp in committed if max(tp.offset, 0) < targets[tp.partition]}
                if not behind:
                    return True
                if time.monotonic() - started >= self.timeout:
                    print(f"[processor] metrics-writer is still behind on {self.topic} {behind} after "
                          f"{self.timeout:.0f}s; restoring from PostgreSQL anyway", file=sys.stderr)
                    return False
                time.sleep(0.5)
        except KafkaException as exc:
            print(f"[processor] cannot check metrics-writer progress: {exc}", file=sys.stderr)
            return False
        finally:
            RESTORE_WAIT.observe(time.monotonic() - started)

    def close(self) -> None:
        self.consumer.close()


def send_to_dlq(
    out: Output,
    dlq_topic: str,
    source_topic: str,
    partition: int,
    offset: int,
    raw_bytes: bytes | None,
    reason: str,
    error_detail: str,
) -> None:
    DLQ_MESSAGES.labels(reason=reason).inc()
    raw_text = ""
    if raw_bytes is not None:
        raw_text = raw_bytes.decode("utf-8", errors="replace")[:4096]
    envelope = {
        "module": "stream-processor",
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "reason": reason,
        "error": error_detail,
        "raw_payload": raw_text,
        "failed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }
    out.send(dlq_topic, f"{source_topic}:{partition}:{offset}", envelope)


def flush_and_commit(
    state: StreamState,
    out: Output,
    config: ProcessorConfig,
    commit_offsets: bool,
) -> tuple[int, int]:
    """Publish dirty KOL scores and keywords and commit them with the consumed offsets."""
    now_ts = time.time()
    kol_outputs, keyword_outputs = state.collect_dirty_outputs(
        now_ts=now_ts,
        top_keywords_limit=config.top_keywords_limit,
    )

    for kol_id, payload in kol_outputs:
        out.send(config.scores_topic, kol_id, payload)
        SCORES_PUBLISHED.inc()

    for keyword, payload in keyword_outputs:
        out.send(config.keywords_topic, keyword, payload)
        KEYWORDS_PUBLISHED.inc()

    out.commit(with_offsets=commit_offsets)

    # Only committed records are evicted, and only once metrics-writer has had time to store them.
    evicted = state.evict_inactive(now_ts)
    if evicted:
        KOLS_EVICTED.inc(evicted)

    ACTIVE_KOLS.set(len(state.kols))
    ACTIVE_KEYWORDS.set(state.keyword_count())
    DEDUP_CACHE_ENTRIES.set(len(state.dedup))

    return len(kol_outputs), len(keyword_outputs)


def touch(path: str) -> None:
    """Heartbeat for the liveness probe: the main loop is alive while this file keeps changing."""
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8"):
            pass
        os.utime(path, None)
    except OSError:
        pass


def run_processor(config: ProcessorConfig) -> None:
    instance_id = f"{socket.gethostname()}-{os.getpid()}-{int(time.time()) % 100000}"
    state = StreamState(
        window_minutes=config.window_minutes,
        dedup_cache_size=config.dedup_cache_size,
        extract_text_keywords=config.extract_text_keywords,
        weights=config.weights,
        max_active_kols=config.max_active_kols,
        max_active_keywords=config.max_active_keywords,
    )
    store = ScoreStore(config.database_url) if config.database_url else None
    writer_sync = WriterSync(config) if store is not None else None
    producer = build_producer(config, instance_id)
    consumer = build_consumer(config, instance_id)
    out = Output(producer, consumer)

    has_uncommitted = False
    restarting = False
    # PostgreSQL may lag behind Kafka right after an assignment; checked before the next restore.
    restore_sync_needed = True
    # Partitions owned right now. With cooperative rebalancing the callbacks only carry the change.
    owned: set[str] = set()

    def on_assign(_c: Consumer, partitions: list) -> None:
        nonlocal restore_sync_needed
        if not partitions:
            return
        REBALANCES.labels(event="assign").inc()
        owned.update(source_of(p.topic, p.partition) for p in partitions)
        restore_sync_needed = True
        ASSIGNED_PARTITIONS.set(len(owned))
        parts_str = ", ".join(f"{p.topic}[{p.partition}]" for p in partitions)
        print(f"[processor] assigned {len(partitions)} partition(s): {parts_str} (now {len(owned)})")

    def on_lost(_c: Consumer, partitions: list) -> None:
        """Partitions taken away without a clean revoke (session timeout): the open transaction
        holds results for them that another pod now produces. Restart from the committed state."""
        nonlocal restarting
        REBALANCES.labels(event="lost").inc()
        restarting = True
        out.abort()
        raise RestartRequired(f"lost {len(partitions)} partition(s)")

    def on_revoke(_c: Consumer, partitions: list) -> None:
        nonlocal has_uncommitted
        if not partitions or restarting:
            return
        REBALANCES.labels(event="revoke").inc()
        print(f"[processor] revoking {len(partitions)} partition(s), committing state before rebalance...")
        flush_and_commit(state=state, out=out, config=config, commit_offsets=True)
        has_uncommitted = False
        # The partitions now belong to another pod: forget their KOLs and keywords, and set their
        # partial keyword counts to 0 in the output (the new owner starts its own window).
        sources = {source_of(p.topic, p.partition) for p in partitions}
        zeroed = state.drop_sources(sources)
        for keyword, payload in zeroed:
            out.send(config.keywords_topic, keyword, payload)
            KEYWORDS_PUBLISHED.inc()
        out.commit(with_offsets=False)
        owned.difference_update(sources)
        ACTIVE_KOLS.set(len(state.kols))
        ACTIVE_KEYWORDS.set(state.keyword_count())
        ASSIGNED_PARTITIONS.set(len(owned))
        print(f"[processor] revoked {sorted(sources)}: {len(zeroed)} keyword partial(s) set to 0")

    consumer.subscribe(
        config.input_topics, on_assign=on_assign, on_revoke=on_revoke, on_lost=on_lost
    )
    print(
        f"[processor] started group={config.group_id} topics={config.input_topics} "
        f"window={config.window_minutes}m flush={config.flush_interval_sec}s "
        f"bootstrap={config.bootstrap_servers} (exactly-once transactions)"
    )

    last_flush = time.monotonic()
    last_log = last_flush
    processed_since_log = 0

    try:
        while not stop_event.is_set():
            touch(config.heartbeat_file)
            msgs = consumer.consume(
                num_messages=config.batch_size,
                timeout=config.poll_timeout_sec,
            )

            now_wall = time.time()
            decoded: list[tuple[Any, bytes | None, Any, float]] = []
            for msg in msgs:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[processor] consumer error: {msg.error()}", file=sys.stderr)
                    continue

                has_uncommitted = True
                ts_type, ts_ms = msg.timestamp()
                if ts_type != TIMESTAMP_NOT_AVAILABLE and ts_ms > 0:
                    E2E_LATENCY.observe(max(0.0, now_wall - ts_ms / 1000.0))

                t0 = time.perf_counter()
                raw_bytes = msg.value()
                try:
                    payload = json.loads(raw_bytes) if raw_bytes else None
                except (ValueError, TypeError) as exc:
                    send_to_dlq(
                        out=out,
                        dlq_topic=config.dlq_topic,
                        source_topic=msg.topic(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                        raw_bytes=raw_bytes,
                        reason="invalid_json",
                        error_detail=str(exc),
                    )
                    continue
                decoded.append((msg, raw_bytes, payload, t0))

            # One query per batch restores the totals of every KOL that is not in RAM yet.
            if store is not None:
                unknown = sorted({
                    payload["kol_id"] for _, _, payload, _ in decoded
                    if isinstance(payload, dict) and isinstance(payload.get("kol_id"), str)
                    and payload["kol_id"] not in state.kols
                })
                if unknown and restore_sync_needed and writer_sync is not None:
                    writer_sync.wait()
                    restore_sync_needed = False
                for kol_id, saved in store.load(unknown).items():
                    if state.seed_kol(kol_id, saved):
                        KOLS_RESTORED.inc()

            for msg, raw_bytes, payload, t0 in decoded:
                try:
                    is_new = state.process_event(
                        payload, now_ts=now_wall, source=source_of(msg.topic(), msg.partition())
                    )
                except EventValidationError as exc:
                    send_to_dlq(
                        out=out,
                        dlq_topic=config.dlq_topic,
                        source_topic=msg.topic(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                        raw_bytes=raw_bytes,
                        reason="schema_validation",
                        error_detail=str(exc),
                    )
                    continue

                PROCESSING_LATENCY.observe(time.perf_counter() - t0)
                if is_new:
                    EVENTS_CONSUMED.labels(
                        platform=str(payload["platform"]),
                        event_type=str(payload["event_type"]),
                    ).inc()
                    processed_since_log += 1
                else:
                    EVENTS_DEDUPLICATED.inc()

            now_mono = time.monotonic()
            if now_mono - last_flush >= config.flush_interval_sec:
                kol_count, kw_count = flush_and_commit(
                    state=state, out=out, config=config, commit_offsets=has_uncommitted
                )
                has_uncommitted = False
                last_flush = now_mono

                if now_mono - last_log >= 5.0:
                    rate = processed_since_log / (now_mono - last_log)
                    print(
                        f"[processor] rate={rate:7.1f} ev/s | active_kols={len(state.kols)} "
                        f"active_keywords={state.keyword_count()} | flushed kols={kol_count} "
                        f"keywords={kw_count}"
                    )
                    processed_since_log = 0
                    last_log = now_mono
    except RestartRequired:
        restarting = True
        raise
    finally:
        try:
            if restarting:
                # Nothing uncommitted may be published: the next start re-reads it from Kafka.
                print("[processor] restarting: the open transaction is aborted", file=sys.stderr)
                out.abort()
            else:
                print("[processor] shutting down, committing final state and offsets...")
                flush_and_commit(state=state, out=out, config=config, commit_offsets=has_uncommitted)
        finally:
            consumer.close()
            out.abort()  # an empty transaction left open by on_revoke during close()
            producer.flush(15.0)
            if writer_sync is not None:
                writer_sync.close()
            if store is not None:
                store.close()
        if not restarting:
            print("[processor] stopped cleanly.")


def main(argv: list[str] | None = None) -> None:
    config = parse_config(argv)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop_event.set())

    if config.metrics_port > 0:
        start_http_server(config.metrics_port)
        print(f"[processor] Prometheus metrics listening on :{config.metrics_port}/metrics")

    try:
        run_processor(config)
    except RestartRequired as exc:
        # Exit non-zero: Kubernetes / Compose restart the process, which resumes from the last
        # committed offsets and the totals in PostgreSQL.
        print(f"[processor] restart required: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
