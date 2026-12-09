#!/usr/bin/env bash
set -euo pipefail

BACKUP_DIR="${BACKUP_DIR:-/backups}"
BACKUP_INTERVAL_HOURS="${BACKUP_INTERVAL_HOURS:-24}"
BACKUP_KEEP_COUNT="${BACKUP_KEEP_COUNT:-3}"
BACKUP_MIN_FREE_GB="${BACKUP_MIN_FREE_GB:-2}"

backup_once() {
  local target="${BACKUP_DIR}/kol-$(date -u +%Y%m%d-%H%M%S).dump"
  local tmp="${target}.tmp"
  local available_kb
  local file
  local -a valid_backups=()

  available_kb=$(df -Pk "$BACKUP_DIR" | awk 'NR==2 {print $4}')

  if [[ ! "$available_kb" =~ ^[0-9]+$ ]] ||
     (( available_kb < BACKUP_MIN_FREE_GB * 1024 * 1024 )); then
    echo "[pg-backup] ERROR: insufficient disk space" >&2
    return 1
  fi

  if ! pg_dump --format=custom --file="$tmp"; then
    rm -f "$tmp"
    echo "[pg-backup] ERROR: pg_dump failed" >&2
    return 1
  fi

  if [[ ! -s "$tmp" ]] || ! pg_restore --list "$tmp" >/dev/null 2>&1; then
    rm -f "$tmp"
    echo "[pg-backup] ERROR: invalid backup archive" >&2
    return 1
  fi

  if ! mv "$tmp" "$target"; then
    rm -f "$tmp"
    echo "[pg-backup] ERROR: cannot finalize backup" >&2
    return 1
  fi

  echo "[pg-backup] wrote $target ($(du -h "$target" | cut -f1))"

  if [[ ! "$BACKUP_KEEP_COUNT" =~ ^[1-9][0-9]*$ ]]; then
    echo "[pg-backup] ERROR: invalid BACKUP_KEEP_COUNT" >&2
    return 1
  fi

  while IFS= read -r file; do
    if [[ -s "$file" ]] && pg_restore --list "$file" >/dev/null 2>&1; then
      valid_backups+=("$file")
    else
      echo "[pg-backup] WARNING: ignoring invalid archive: $file" >&2
    fi
  done < <(
    find "$BACKUP_DIR" -maxdepth 1 -type f -name 'kol-*.dump' \
      -printf '%T@ %p\n' | sort -nr | cut -d' ' -f2-
  )

  for ((i=BACKUP_KEEP_COUNT; i<${#valid_backups[@]}; i++)); do
    echo "[pg-backup] removing old valid backup: ${valid_backups[i]}"
    rm -f -- "${valid_backups[i]}"
  done
}

if [[ "${1:-}" == "--once" ]]; then
  backup_once
  exit 0
fi

while true; do
  backup_once || echo "[pg-backup] ERROR: backup failed, retrying at the next interval" >&2
  sleep "$((BACKUP_INTERVAL_HOURS * 3600))"
done
