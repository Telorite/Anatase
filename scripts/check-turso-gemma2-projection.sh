#!/usr/bin/env bash
# Exact local A -> C e2e; fleet and user databases are never queried.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${CARGO_TARGET_DIR:?Set CARGO_TARGET_DIR to a local build cache}"
: "${MIGRATION_TARGET_DIR:?Set MIGRATION_TARGET_DIR to a separate local build cache}"
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-0}
export RUST_MIN_STACK=${RUST_MIN_STACK:-8388608}
CARGO_TARGET_DIR="$MIGRATION_TARGET_DIR" cargo +stable build --offline --locked --manifest-path tools/turso-migration/Cargo.toml
id=
trap 'if [[ -n "$id" ]]; then podman rm -f "$id" >/dev/null; fi' EXIT
# No network download, no pre-existing DB/volume/configuration, only ephemeral loopback.
id=$(podman run --pull=never --detach --publish 127.0.0.1::5432 \
  --env POSTGRES_DB=anatase_shadow_probe --env POSTGRES_USER=shadow_probe \
  --env POSTGRES_PASSWORD=synthetic-fixture-only localhost/nedobot-postgres-vector:17.6-pgvector0.8.7)
for _ in {1..60}; do
  if podman exec "$id" pg_isready -h 127.0.0.1 -U shadow_probe -d anatase_shadow_probe >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
[[ ${ready:-} = 1 ]] || { echo "Disposable fixture database not ready" >&2; exit 1; }
endpoint=$(podman port "$id" 5432/tcp)
[[ "$endpoint" =~ ^127\.0\.0\.1:[0-9]+$ ]]
env -i HOME="$HOME" PATH="$PATH" RUST_MIN_STACK="$RUST_MIN_STACK" \
  CARGO_TARGET_DIR="$CARGO_TARGET_DIR" CARGO_BUILD_JOBS="$CARGO_BUILD_JOBS" \
  CARGO_PROFILE_DEV_DEBUG="$CARGO_PROFILE_DEV_DEBUG" \
  ANATASE_TEST_MIGRATION_BIN="$MIGRATION_TARGET_DIR/debug/anatase-turso-migration" \
  ANATASE_TEST_SHADOW_PG_URL="postgres://shadow_probe:synthetic-fixture-only@${endpoint}/anatase_shadow_probe" \
  cargo +stable test --offline --locked --features turso-ops,search-turso \
  --test turso_gemma2_projection -- --ignored --nocapture
