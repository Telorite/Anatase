#!/usr/bin/env bash
# Run only against an ephemeral local DB. No real DSN, credentials, or data.
set -euo pipefail
if [ "$#" -ne 1 ]; then
    echo "usage: $0 LOCAL_ANATASE_IMAGE" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/.." && pwd)"
image="$1"
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
podman image exists "$pg_image"
podman image exists "$image"
name="anatase-turso-catalog-$$"
cleanup() { podman rm -f "$name" >/dev/null 2>&1 || true; }
# Use an isolated network namespace: only the ephemeral migrator shares it.
podman run --pull=never -d --name "$name" --network=none \
    -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=anatase_catalog "$pg_image" >/dev/null
trap cleanup EXIT
ready=0
for _ in $(seq 1 60); do
    if podman exec "$name" pg_isready -h 127.0.0.1 -U postgres -d anatase_catalog >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 1
done
if [ "$ready" != 1 ]; then
    echo "disposable PostgreSQL failed readiness" >&2
    exit 1
fi
podman run --pull=never --rm --network="container:$name" \
    -e DATABASE_URL=postgres://postgres@127.0.0.1:5432/anatase_catalog \
    -e ANATASE_EXPECTED_DATABASE=anatase_catalog \
    --entrypoint /usr/local/bin/migrate "$image" >&2
podman run --pull=never --rm --network="container:$name" \
    -e DATABASE_URL=postgres://postgres@127.0.0.1:5432/anatase_catalog \
    -e ANATASE_EXPECTED_DATABASE=anatase_catalog \
    --entrypoint /usr/local/bin/migrate "$image" --check >&2
podman exec -i "$name" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 \
    -U postgres -d anatase_catalog < "$root/scripts/turso-source-catalog.sql"
