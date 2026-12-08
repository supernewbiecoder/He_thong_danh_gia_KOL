#!/usr/bin/env bash
# End-to-end test of Module 3 on this machine only: nothing is pushed or deployed.
#
#   ./scripts/test-module-3-local.sh          # run, then delete the test environment
#   KEEP=1 ./scripts/test-module-3-local.sh   # keep it running afterwards to look around
#
# Starts a throwaway Kafka + PostgreSQL + metrics-writer + 2 stream-processor pods (Compose
# project kol-m3-e2e, see scripts/e2e/module-3.compose.yml), then checks that:
#   1. with 2 pods, a keyword's count is the sum over all partitions (not one pod's share);
#   2. scaling to 3 pods (a real rebalance) moves only some partitions: the others keep their
#      window, the moved ones are zeroed, nothing is counted twice;
#   3. after the rebalance, new events are counted exactly and KOL totals are restored from
#      PostgreSQL without loss or double counting;
#   4. a pod killed with SIGKILL mid-stream loses nothing and counts nothing twice (transactions);
#   5. a YouTube video re-sent with the same event_id adds only the growth of its likes, even
#      after every pod restarted with an empty memory.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/scripts/e2e/module-3.compose.yml")

step() { printf '\n==> %s\n' "$*"; }

cleanup() {
  if [[ "${KEEP:-0}" == "1" ]]; then
    echo "KEEP=1: environment left running. Remove it with: ${COMPOSE[*]} down -v"
  else
    "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

check() { "${COMPOSE[@]}" run --rm -T checker "$@"; }

group_members() {
  "${COMPOSE[@]}" exec -T kafka bash -c \
    'KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group stream-processor --members 2>/dev/null' \
    | awk 'NR > 1 && $1 == "stream-processor" && $NF ~ /^[0-9]+$/ && $NF > 0' | wc -l | tr -d ' '
}

wait_members() {
  local want=$1
  for _ in $(seq 1 60); do
    [[ "$(group_members)" == "$want" ]] && { echo "consumer group has $want member(s) with partitions"; return; }
    sleep 2
  done
  echo "FAIL: consumer group never reached $want member(s)"; exit 1
}

step "0/7 Module 3 unit tests"
(cd "$ROOT" && python3 -m unittest discover -s processor/tests 2>&1 | tail -3)

step "1/7 Starting Kafka, PostgreSQL, metrics-writer and 2 stream-processor pods"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" build --quiet metrics-writer stream-processor
"${COMPOSE[@]}" up -d --scale stream-processor=2 kafka kafka-init postgres metrics-writer stream-processor
wait_members 2

processor_containers() { "${COMPOSE[@]}" ps -q stream-processor; }

step "2/7 Phase 1: one post per KOL (30 KOLs over 9 partitions), 2 pods"
check produce e2e_phase1
check exact e2e_phase1 1

step "3/7 Scaling to 3 pods: real consumer group rebalance"
"${COMPOSE[@]}" up -d --no-recreate --scale stream-processor=3 stream-processor
wait_members 3
check after-rebalance

step "4/7 Phase 2: one more post per KOL after the rebalance"
check produce e2e_phase2
check exact e2e_phase2 2

step "5/7 Crash: kill -9 a pod right after new events arrive (exactly-once)"
victim="$(processor_containers | head -1)"
check produce e2e_phase3
docker kill -s KILL "$victim" >/dev/null
echo "killed $(docker inspect -f '{{.Name}}' "$victim") with SIGKILL, starting it again"
docker start "$victim" >/dev/null
check exact e2e_phase3 3

step "6/7 YouTube snapshots: the same video re-read with growing counts, across a full restart"
check snapshot 100
check snapshot-check 100
check snapshot 150
check snapshot-check 150
echo "killing every processor pod (RAM state and dedup cache are lost)"
pods="$(processor_containers)"  # listed before the kill: `ps` only shows running containers
echo "$pods" | xargs docker kill -s KILL >/dev/null
echo "$pods" | xargs docker start >/dev/null
check snapshot 150   # re-sent unchanged, as after a collector restart: must add nothing
check snapshot 170   # +20 likes
check snapshot-check 170

step "7/7 Processor logs (last lines of each pod)"
"${COMPOSE[@]}" logs --tail=6 stream-processor

printf '\nALL CHECKS PASSED\n'
