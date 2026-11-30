
#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
MODULE_DIR="$(dirname "$SCRIPT_DIR")"
cd "$MODULE_DIR"

BACKUP_DIR="$MODULE_DIR/backups"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
BACKUP_FILE="$BACKUP_DIR/kol-full-${TIMESTAMP}.dump"
TEMP_FILE="${BACKUP_FILE}.tmp"

CONTAINERS=(
    "module4-postgres-standby"
    "module4-postgres-primary"
)

mkdir -p "$BACKUP_DIR"

cleanup() {
    rm -f "$TEMP_FILE"
}
trap cleanup EXIT

# Detect active Primary
PRIMARY_CONTAINER=""

for container in "${CONTAINERS[@]}"; do
    if ! docker inspect "$container" >/dev/null 2>&1; then
        continue
    fi

    IS_RUNNING="$(docker inspect -f '{{.State.Running}}' "$container")"
    [[ "$IS_RUNNING" == "true" ]] || continue

    ROLE="$(docker exec "$container" \
        psql -U kol_admin -d postgres -Atqc \
        "SELECT CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END;" \
        2>/dev/null || true)"

    if [[ "$ROLE" == "primary" ]]; then
        PRIMARY_CONTAINER="$container"
        break
    fi
done

if [[ -z "$PRIMARY_CONTAINER" ]]; then
    echo "ERROR: No active PostgreSQL Primary found."
    exit 1
fi

echo "Primary detected: $PRIMARY_CONTAINER"
echo "Starting backup..."

# Create backup
if ! docker exec "$PRIMARY_CONTAINER" \
    pg_dump -U kol_admin -d kol -Fc > "$TEMP_FILE"; then
    echo "ERROR: pg_dump failed."
    exit 1
fi

if [[ ! -s "$TEMP_FILE" ]]; then
    echo "ERROR: Backup file is empty."
    exit 1
fi

# Verify backup
if ! docker exec -i "$PRIMARY_CONTAINER" \
    pg_restore --list < "$TEMP_FILE" >/dev/null; then
    echo "ERROR: Backup verification failed."
    exit 1
fi

mv "$TEMP_FILE" "$BACKUP_FILE"

echo "Backup completed successfully."
echo "File: $BACKUP_FILE"
echo "Size: $(du -h "$BACKUP_FILE" | cut -f1)"


# Retention: keep 7 newest backups and 1 backup
# from each of the next 4 older ISO weeks.

mapfile -t BACKUPS < <(
    find "$BACKUP_DIR" -maxdepth 1 -type f \
        -name 'kol-full-*.dump' | sort -r
)

declare -A KEEP=()
declare -A WEEK_SEEN=()
WEEKLY_COUNT=0

# Keep the 7 newest backups and mark their ISO weeks
for i in "${!BACKUPS[@]}"; do
    (( i < 7 )) || break

    FILE="${BACKUPS[$i]}"
    KEEP["$FILE"]=1

    BASENAME="$(basename "$FILE")"
    STAMP="${BASENAME#kol-full-}"
    STAMP="${STAMP%.dump}"
    DATE_PART="${STAMP:0:8}"

    ISO_WEEK="$(date -d \
        "${DATE_PART:0:4}-${DATE_PART:4:2}-${DATE_PART:6:2}" \
        +%G-%V)"

    WEEK_SEEN["$ISO_WEEK"]=1
done

# Keep the newest backup from each of the next 4 older weeks
for (( i=7; i<${#BACKUPS[@]}; i++ )); do
    FILE="${BACKUPS[$i]}"

    BASENAME="$(basename "$FILE")"
    STAMP="${BASENAME#kol-full-}"
    STAMP="${STAMP%.dump}"
    DATE_PART="${STAMP:0:8}"

    ISO_WEEK="$(date -d \
        "${DATE_PART:0:4}-${DATE_PART:4:2}-${DATE_PART:6:2}" \
        +%G-%V)"

    if [[ -z "${WEEK_SEEN[$ISO_WEEK]+x}" ]]; then
        WEEK_SEEN["$ISO_WEEK"]=1
        KEEP["$FILE"]=1
        ((WEEKLY_COUNT+=1))

        if (( WEEKLY_COUNT >= 4 )); then
            break
        fi
    fi
done

# Delete backups not selected by retention policy
DELETED_COUNT=0

for FILE in "${BACKUPS[@]}"; do
    if [[ -z "${KEEP[$FILE]+x}" ]]; then
        rm -- "$FILE"
        ((DELETED_COUNT+=1))
    fi
done

echo "Retention completed."
echo "Kept: ${#KEEP[@]} backup files."
echo "Deleted: $DELETED_COUNT old backup files."
