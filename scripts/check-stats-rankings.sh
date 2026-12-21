#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${CARGO_TARGET_DIR:?Set CARGO_TARGET_DIR to local cache}"
id=
trap 'if [[ -n "$id" ]]; then podman rm -f "$id" >/dev/null; fi' EXIT
id=$(podman run --pull=never --detach --publish 127.0.0.1::5432 \
  --env POSTGRES_DB=anatase_stats_probe --env POSTGRES_USER=stats_probe \
  --env POSTGRES_PASSWORD=synthetic-fixture-only docker.io/library/postgres:17.6-alpine)
for _ in {1..60}; do
  if podman exec "$id" pg_isready -h 127.0.0.1 -U stats_probe -d anatase_stats_probe >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[[ ${ready:-} = 1 ]]
endpoint=$(podman port "$id" 5432/tcp)
[[ "$endpoint" =~ ^127\.0\.0\.1:[0-9]+$ ]]
env -i HOME="$HOME" PATH="$PATH" RUST_MIN_STACK=8388608 \
 CARGO_TARGET_DIR="$CARGO_TARGET_DIR" CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" \
 CARGO_PROFILE_DEV_DEBUG=0 \
 ANATASE_TEST_STATS_PG_URL="postgres://stats_probe:synthetic-fixture-only@${endpoint}/anatase_stats_probe" \
 cargo +stable test --offline --locked --test stats_rankings_postgres -- --ignored --nocapture
