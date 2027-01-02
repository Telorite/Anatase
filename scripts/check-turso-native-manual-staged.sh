#!/usr/bin/env bash
# Independent source PG16 and verified unified native artifact, synthetic only.
set -euo pipefail
[[ $# == 4 ]] || { echo 'usage: check-turso-native-manual-staged.sh TEST_BINARY MIGRATION_REPO FIXTURE_REV VERIFIED_NATIVE_DB' >&2; exit 2; }
script_dir=$(cd "$(dirname "$0")" && pwd)
bin=$(realpath "$1"); migration=$(realpath "$2"); rev=$(git -C "$migration" rev-parse "$3^{commit}"); artifact=$(realpath "$4")
test -x "$bin"; test -f "$artifact"; test -f "$artifact-wal"
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
pg_digest=sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c
migr_image=localhost/anatase:b1327e8b15720f1be08791275fc4b423c065e346
test "$(podman image inspect "$pg_image" --format '{{.Digest}}')" = "$pg_digest"
test "$(podman image inspect "$migr_image" --format '{{index .Labels "org.opencontainers.image.revision"}}')" = b1327e8b15720f1be08791275fc4b423c065e346
export RUST_MIN_STACK="${RUST_MIN_STACK:-8388608}"
export ANATASE_TEST_MANUAL_UNIFIED_DB="$artifact"
expected=$(sha256sum "$artifact" "$artifact-wal")
ctr=''; cleanup() { if [[ -n "$ctr" ]]; then podman rm -f "$ctr" >/dev/null 2>&1 || true; ctr=''; fi; }
trap cleanup EXIT; trap 'exit 130' INT; trap 'exit 143' TERM
printf 'fixture_rev=%s\n%s\n' "$rev" "$expected"
test_name=telegram::manual_moderation::native_staged::actual_native_manual_moderation_mock_and_undo
python3 "$script_dir/run_libtest_exact_checked.py" list "$bin" "$test_name"
ctr=$(podman run --pull=never --detach --publish 127.0.0.1::5432 -e POSTGRES_DB=manual_native_fixture -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=synthetic-local-only -e 'POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8' "$pg_image")
port=$(podman port "$ctr" 5432/tcp | cut -d: -f2); [[ "$port" =~ ^[0-9]+$ ]]
ready=0; for _ in {1..60}; do if podman exec "$ctr" pg_isready -h 127.0.0.1 -U postgres -d manual_native_fixture >/dev/null 2>&1; then ready=1; break; fi; sleep 1; done; test "$ready" = 1
engine=$(podman exec "$ctr" psql -qAt -U postgres -d manual_native_fixture -c "SELECT current_setting('server_version_num'),datcollate,datctype,datcollversion FROM pg_database WHERE datname=current_database()")
test "$engine" = '160014|en_US.utf8|en_US.utf8|2.36'; printf 'source_engine=%s\n' "$engine"
test "$(podman exec "$ctr" dpkg-query -W -f='${Version}' libc6)" = '2.36-9+deb12u13'
for check in apply check; do
  args=(); [[ "$check" = check ]] && args=(--check)
  podman run --pull=never --rm --network="container:$ctr" -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/manual_native_fixture -e ANATASE_EXPECTED_DATABASE=manual_native_fixture --entrypoint /usr/local/bin/migrate "$migr_image" "${args[@]}"
done
git -C "$migration" show "$rev:tools/turso-migration/real-schema/unified_source_fixture.sql" | podman exec -i "$ctr" psql --no-psqlrc -q -v ON_ERROR_STOP=1 -U postgres -d manual_native_fixture
ANATASE_TEST_MANUAL_UNIFIED_PG_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/manual_native_fixture" python3 "$script_dir/run_libtest_exact_checked.py" run "$bin" "$test_name"
cleanup
test "$(sha256sum "$artifact" "$artifact-wal")" = "$expected"; printf 'imported native artifact unchanged:\n%s\n' "$expected"
