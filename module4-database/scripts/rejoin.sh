
#!/usr/bin/env bash
set -Eeuo pipefail

OLD_CONTAINER="module4-postgres-primary"
NEW_CONTAINER="module4-postgres-standby"
OLD_VOLUME="module4-database_postgres-primary-data"
NETWORK="module4-net"
IMAGE="postgres:16.6"

PRIMARY_HOST="module4-postgres-standby"
PRIMARY_PORT="5432"
REPLICATION_USER="kol_replicator"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
BACKUP_DIR="$PROJECT_DIR/backups"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
BACKUP_NAME="primary-old-$TIMESTAMP.tar.gz"
BACKUP_FILE="$BACKUP_DIR/$BACKUP_NAME"

echo "=== PostgreSQL Rejoin ==="

# Load credentials.
if [[ ! -f "$PROJECT_DIR/.env" ]]; then
    echo "ERROR: .env file not found."
    exit 1
fi

set -a
source "$PROJECT_DIR/.env"
set +a

: "${POSTGRES_REPLICATION_PASSWORD:?Replication password is missing}"

# Check old Primary is stopped.
if [[ "$(docker inspect -f '{{.State.Running}}' "$OLD_CONTAINER")" != "false" ]]; then
    echo "ERROR: Old Primary must be stopped."
    exit 1
fi

# Check new Primary is running.
if [[ "$(docker inspect -f '{{.State.Running}}' "$NEW_CONTAINER")" != "true" ]]; then
    echo "ERROR: New Primary is not running."
    exit 1
fi

# Verify new node is Primary.
RECOVERY=$(docker exec "$NEW_CONTAINER" \
    psql -U kol_admin -d kol -tAc "SELECT pg_is_in_recovery();")

if [[ "$RECOVERY" != "f" ]]; then
    echo "ERROR: New node is not a Primary."
    exit 1
fi

# Verify replication role.
ROLE=$(docker exec "$NEW_CONTAINER" \
    psql -U kol_admin -d kol -tAc \
    "SELECT rolreplication FROM pg_roles WHERE rolname = '$REPLICATION_USER';")

if [[ "$ROLE" != "t" ]]; then
    echo "ERROR: Replication role is unavailable."
    exit 1
fi

# Verify volume exists.
docker volume inspect "$OLD_VOLUME" >/dev/null

# Create and verify backup.
mkdir -p "$BACKUP_DIR"

echo "Creating backup: $BACKUP_FILE"

docker run --rm \
    -v "$OLD_VOLUME:/source:ro" \
    -v "$BACKUP_DIR:/backup" \
    "$IMAGE" \
    tar czf "/backup/$BACKUP_NAME" -C /source .

docker run --rm \
    -v "$BACKUP_DIR:/backup:ro" \
    "$IMAGE" \
    tar -tzf "/backup/$BACKUP_NAME" >/dev/null

if [[ ! -s "$BACKUP_FILE" ]]; then
    echo "ERROR: Backup verification failed."
    exit 1
fi

echo "Backup verified successfully."

echo
echo "WARNING: Old PostgreSQL data will be replaced."
echo "Backup file: $BACKUP_FILE"
read -r -p "Type REJOIN to continue: " CONFIRM

if [[ "$CONFIRM" != "REJOIN" ]]; then
    echo "Cancelled. Original volume remains unchanged."
    exit 0
fi

# Prepare the old volume.
echo "Preparing old data volume..."

docker run --rm --user root \
    -v "$OLD_VOLUME:/var/lib/postgresql/data" \
    "$IMAGE" \
    bash -c '
        find /var/lib/postgresql/data -mindepth 1 -maxdepth 1 -exec rm -rf {} +
        install -d -o postgres -g postgres -m 0700 \
            /var/lib/postgresql/data/pgdata
    '

# Take a fresh base backup from the promoted Primary.
echo "Running pg_basebackup from new Primary..."

docker run --rm \
    --network "$NETWORK" \
    --user postgres \
    -v "$OLD_VOLUME:/var/lib/postgresql/data" \
    -e PGPASSWORD="$POSTGRES_REPLICATION_PASSWORD" \
    "$IMAGE" \
    pg_basebackup \
        -h "$PRIMARY_HOST" \
        -p "$PRIMARY_PORT" \
        -U "$REPLICATION_USER" \
        -D /var/lib/postgresql/data/pgdata \
        -Fp -Xs -P -R

unset POSTGRES_REPLICATION_PASSWORD

# Verify the standby data directory.
docker run --rm \
    -v "$OLD_VOLUME:/var/lib/postgresql/data:ro" \
    "$IMAGE" \
    bash -c '
        test -s /var/lib/postgresql/data/pgdata/PG_VERSION &&
        test -f /var/lib/postgresql/data/pgdata/standby.signal
    '

echo
echo "SUCCESS: Base backup completed."
echo "PG_VERSION and standby.signal verified."
echo "Old Primary data is now prepared as Standby."
echo "Do not start the old container until instructed."
echo "Backup retained at: $BACKUP_FILE"
