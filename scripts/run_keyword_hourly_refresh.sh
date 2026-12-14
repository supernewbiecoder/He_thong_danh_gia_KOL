#!/usr/bin/env bash
set -euo pipefail

exec bash "$(dirname -- "$0")/run_dbwriter_task.sh" scripts.refresh_keyword_hourly_counts \
  --hours 168 --missing-only --refresh-recent-hours 3
