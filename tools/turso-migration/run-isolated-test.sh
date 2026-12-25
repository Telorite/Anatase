#!/bin/sh
set -eu

# Disposable PostgreSQL instance; never reuse an existing database or URL.
cd "$(dirname "$0")"
image="${ANATASE_TEST_PG_IMAGE:-docker.io/pgvector/pgvector:0.8.2-pg16-bookworm}"
container=""
cleanup() {
    if [ -n "$container" ]; then
        podman rm --force "$container" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
container=$(podman run --pull=never --detach \
    --publish 127.0.0.1::5432 \
    --env POSTGRES_DB=anatase_turso_ci \
    --env POSTGRES_USER=anatase_test \
    --env POSTGRES_PASSWORD=synthetic-local-only "$image")
port=$(podman port "$container" 5432/tcp | cut -d: -f2)
case "$port" in
    ''|*[!0-9]*) echo "Expected a unique local port" >&2; exit 1 ;;
esac
attempt=1
while ! podman exec "$container" pg_isready -U anatase_test -d anatase_turso_ci >/dev/null; do
    if [ "$attempt" -ge 30 ]; then
        echo "Disposable PostgreSQL failed startup" >&2; exit 1
    fi
    attempt=$((attempt + 1))
    sleep 1
done
export ANATASE_TURSO_A_TEST_DATABASE_URL="postgres://anatase_test:synthetic-local-only@127.0.0.1:$port/anatase_turso_ci?sslmode=disable"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export RUSTUP_TOOLCHAIN="${RUSTUP_TOOLCHAIN:-stable}"
cargo test --offline --locked --all-targets
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact snapshot_import_replay_resume_and_parity_on_local_pg_and_turso --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact quiesced_sequence_manifest_preserves_allocation_state_and_rejects_drift --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact wal_id_floor_rehearsal_preserves_committed_high_water_but_not_pg_rollback --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact non_pk_identity_native_sequence_preserves_committed_public_keys --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact native_schema_import_replay_resume_and_direct_id_floor --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact bounded_native_cascade_replay_and_action_bearing_direct_final_import --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact streamed_export_uses_v2_digest_validates_before_atomic_publish --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact streamed_native_import_resume_and_complete_membership --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact streamed_sequence_floor_matches_legacy_and_requires_exact_final_reconciliation --nocapture
cargo test --offline --locked --test local_pg_turso -- \
    --ignored --exact numeric_pk_export_fast_native_reconciliation_and_legacy_fallback --nocapture
