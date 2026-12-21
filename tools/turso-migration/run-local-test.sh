#!/bin/sh
set -eu

# Local synthetic proof only. Creates/recreates a dedicated disposable
# database in the repository's local dev PostgreSQL container; it never
# touches production databases, credentials, or data.
cd "$(dirname "$0")"

ROOT=$(CDPATH= cd ../.. && pwd)
TEST_DB=anatase_turso_a_test
CONTAINER=tg-ai-bot-postgres-dev

"$ROOT/scripts/dev_db.sh" start >/dev/null
podman exec "$CONTAINER" psql \
    --username tg_ai_bot_dev \
    --dbname postgres \
    --set ON_ERROR_STOP=1 \
    --command "DROP DATABASE IF EXISTS $TEST_DB WITH (FORCE)" \
    --command "CREATE DATABASE $TEST_DB" >/dev/null

export ANATASE_TURSO_A_TEST_DATABASE_URL="postgres://tg_ai_bot_dev:tg_ai_bot_dev@127.0.0.1:5433/$TEST_DB?sslmode=disable"
export RUSTUP_TOOLCHAIN="${RUSTUP_TOOLCHAIN:-nightly-2026-04-01}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/build_tmp/anatase-turso-a-target}"

cargo test --offline --test local_pg_turso -- \
    --ignored \
    --exact snapshot_import_replay_resume_and_parity_on_local_pg_and_turso \
    --nocapture
