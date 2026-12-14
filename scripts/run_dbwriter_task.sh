#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd -- "$(dirname -- "$0")/.." && pwd)"
writer=kol-db-writer
image="$(docker inspect --format '{{.Image}}' "$writer")"
DATABASE_URL="$(docker exec "$writer" sh -c 'printf "%s" "$DATABASE_URL"')"
if [[ -z "$DATABASE_URL" ]]; then
  printf 'DATABASE_URL is not configured in %s\n' "$writer" >&2
  exit 1
fi
export DATABASE_URL

exec docker run --rm --pull=never --network "container:$writer" --read-only \
  --env DATABASE_URL --mount "type=bind,source=$repo_dir,target=/rollup,readonly" \
  --workdir /rollup --entrypoint python "$image" -B -m "$@"
