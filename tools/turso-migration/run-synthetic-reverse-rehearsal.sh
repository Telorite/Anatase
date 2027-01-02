#!/usr/bin/env bash
# No builds, prod connections, real Telegram or provider calls. Both
# executables must have been built from the reviewed same source SHA.
set -euo pipefail
[ "$#" = 5 ] || { echo "usage: $0 APP_TEST_BIN MIGRATION_TEST_BIN LOCAL_B1327E8B_IMAGE PINNED_V3_ARTIFACT NEW_RESULTS_DIR" >&2; exit 2; }
root="$(cd "$(dirname "$0")" && pwd)"
app="$(realpath "$1")"; test_bin="$(realpath "$2")"; image="$3"; base="$(realpath "$4")"
out="$5"
# Same byte-exact catalog as the historical source object. The checked-in
# copy is available in shallow/public clones; catalog/trigger contract
# comparisons below still decide actual schema correctness.
catalog="$root/../../scripts/turso-source-catalog.sql"
catalog_sha=622f1b06b8bc5ee9bd15d34ed675c035d6414368c2ec967ac27c8aa5ede51ba7
[ -f "$catalog" ] && [ -r "$catalog" ]
[ "$(sha256sum "$catalog" | cut -d' ' -f1)" = "$catalog_sha" ]
app_case=db::native_stage::composition_tests::topword_dispatch::reverse_recovery_export::actual_synthetic_post_ack_reverse_checkpoint
migration_case=turso::reverse_rehearsal::synthetic_post_ack_reverse_reconciliation
test_checker="$root/../../scripts/run_libtest_exact_checked.py"
python3 "$test_checker" list "$app" "$app_case"
python3 "$test_checker" list "$test_bin" "$migration_case"
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
[ "$(podman image inspect "$pg_image" --format '{{.Digest}}')" = sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c ]
[ "$(podman image inspect "$image" --format '{{index .Labels "org.opencontainers.image.revision"}}')" = b1327e8b15720f1be08791275fc4b423c065e346 ]
(cd "$base"; sha256sum --check <<'PIN'
a41d3490f3a72bbfd9308381931139be99de8fb1c16a8aa4aab38443a5cfde2d  composite-voice-v3-source-fixture.sql
90291c1f0752edfc459ac3edd44f4470310c1925bddd08911d3ec5eba28c848f  composite-voice-v3-source-contract.json
86a9e1fafd08075ee509553e1a0ed50024a6a2eebfb811d64e9700b90ef70586  final.jsonl
698b6fa4f9ff963ffb84e1c9596032788905b40b6733e6f1aee71cb73ba3b975  sequences.json
0f4374df58f8ee14ed28639341bc8d47c639e22f95a37a4d02abe8b35c7b161b  composition-voice-v3-receipt.json
PIN
)
umask 077
mkdir "$out"
out="$(realpath "$out")"
cp -- "$catalog" "$out/source-catalog.sql"
[ "$(sha256sum "$out/source-catalog.sql" | cut -d' ' -f1)" = "$catalog_sha" ]
sha256sum "$app" "$test_bin" > "$out/test-binaries.sha256"
container=""
cleanup(){ [ -z "$container" ] || podman rm --force "$container" >/dev/null; }
trap cleanup EXIT
container="$(podman run --pull=never --detach --publish 127.0.0.1::5432 --env POSTGRES_DB=anatase_reverse_probe --env POSTGRES_USER=postgres --env POSTGRES_PASSWORD=synthetic-local-only --env 'POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8' "$pg_image")"
port="$(podman port "$container" 5432/tcp | cut -d: -f2)"
case "$port" in ''|*[!0-9]*) exit 2;; esac
for _ in $(seq 1 60); do
  if podman exec "$container" pg_isready -h 127.0.0.1 -U postgres -d anatase_reverse_probe >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ "${ready:-0}" = 1 ]
[ "$(podman exec "$container" getconf GNU_LIBC_VERSION)" = 'glibc 2.36' ]
[ "$(podman exec "$container" dpkg-query -W -f='${Version}' libc6)" = '2.36-9+deb12u13' ]
podman exec "$container" createdb -U postgres anatase_shadow_probe
for phase in migrate check; do
  args=(); [ "$phase" != check ] || args=(--check)
  podman run --pull=never --rm --network="container:$container" -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/anatase_reverse_probe -e ANATASE_EXPECTED_DATABASE=anatase_reverse_probe --entrypoint /usr/local/bin/migrate "$image" "${args[@]}"
done
psql_file() {
  podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_reverse_probe < "$1"
}
psql_file "$base/composite-voice-v3-source-fixture.sql" > "$out/fixture.log"
# Use source-linked catalog and trigger checks, not just row counts.
[ "$(sha256sum "$out/source-catalog.sql" | cut -d' ' -f1)" = "$catalog_sha" ]
psql_file "$out/source-catalog.sql" > "$out/source-catalog.json"
python "$root/real-schema/check_source_contract.py" "$out/source-catalog.json" "$base/composite-voice-v3-source-contract.json"
psql_file "$root/real-schema/combined_decision_triggers.sql" > "$out/source-triggers.json"
psql_file "$root/real-schema/moderation_reports_triggers.sql" > "$out/source-review-triggers.json"
psql_file "$root/real-schema/unified_source_triggers.sql" > "$out/source-public-trigger-inventory.json"
python "$root/real-schema/check_unified_source_metadata.py" "$out/source-catalog.json" "$out/source-triggers.json" "$out/source-review-triggers.json" --full-trigger-catalog "$out/source-public-trigger-inventory.json" --composite-voice-v3-source-contract "$base/composite-voice-v3-source-contract.json"
env -i HOME="$HOME" PATH="$PATH" TMPDIR="${TMPDIR:-/tmp}" RUST_MIN_STACK=8388608 ANATASE_COMPOSITION_V3_RECEIPT="$base/composition-voice-v3-receipt.json" ANATASE_TEST_SHADOW_PG_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/anatase_shadow_probe" ANATASE_TEST_PG_LIBC='glibc 2.36-9+deb12u13' ANATASE_SYNTHETIC_REVERSE_CHECKPOINT="$out/checkpoint" python3 "$test_checker" run "$app" "$app_case" 2>&1 | tee "$out/checkpoint.log"
grep -q '1 passed; 0 failed' "$out/checkpoint.log"
(cd "$out/checkpoint"; sha256sum before.db after.db checkpoint.json; for wal in before.db-wal after.db-wal; do [ ! -e "$wal" ] || sha256sum "$wal"; done) > "$out/checkpoint.sha256"
env -i HOME="$HOME" PATH="$PATH" TMPDIR="${TMPDIR:-/tmp}" RUST_MIN_STACK=8388608 ANATASE_SYNTHETIC_REVERSE_SOURCE="$base" ANATASE_SYNTHETIC_REVERSE_PG_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/anatase_reverse_probe" ANATASE_SYNTHETIC_REVERSE_CHECKPOINT="$out/checkpoint" python3 "$test_checker" run "$test_bin" "$migration_case" 2>&1 | tee "$out/reconciliation.log"
grep -q '1 passed; 0 failed' "$out/reconciliation.log"
(cd "$out/checkpoint"; sha256sum --check "$out/checkpoint.sha256")
