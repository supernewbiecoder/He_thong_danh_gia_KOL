
#!/usr/bin/env bash
set -Eeuo pipefail

STANDBY_CONTAINER="module4-postgres-standby"

echo "Checking Standby container..."

if ! docker inspect -f '{{.State.Running}}' "$STANDBY_CONTAINER" 2>/dev/null | grep -q true; then
    echo "ERROR: Standby container is not running."
    exit 1
fi

echo "Checking Standby recovery state..."

RECOVERY=$(docker exec "$STANDBY_CONTAINER" \
    psql -U kol_admin -d kol -tAc \
    "SELECT pg_is_in_recovery();")

if [ "$RECOVERY" != "t" ]; then
    echo "ERROR: Standby is not in recovery mode."
    exit 1
fi

echo "Promoting Standby to Primary..."

docker exec "$STANDBY_CONTAINER" \
    psql -U kol_admin -d kol -v ON_ERROR_STOP=1 \
    -c "SELECT pg_promote(true, 60);"

RECOVERY=$(docker exec "$STANDBY_CONTAINER" \
    psql -U kol_admin -d kol -tAc \
    "SELECT pg_is_in_recovery();")

if [ "$RECOVERY" != "f" ]; then
    echo "ERROR: Promotion could not be confirmed."
    exit 1
fi

echo "SUCCESS: Standby is now the new Primary."