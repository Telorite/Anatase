#!/usr/bin/env bash
# Exact selected native linked-refresh comparator on copied composite fixture.
# Uses only local pinned images and a fresh loopback-only PG16 database.
# Usage: TEST_BINARY VERIFIED_COMPOSITE_RESULT_DIR
set -euo pipefail
[[ $# == 2 ]] || { echo 'usage: check-turso-linked-refresh.sh TEST_BINARY VERIFIED_COMPOSITE_RESULT_DIR' >&2; exit 2; }
bin=$(realpath "$1"); evidence=$(realpath "$2")
artifact="$evidence/final-target.db"
fixture="$evidence/composite-v2-source-fixture.sql"
test -x "$bin"; test -f "$artifact"; test -f "$artifact-wal"
[[ "$(sha256sum "$artifact"|cut -d' ' -f1)" == 6f240bf2b6ae61ab21c4fc4f7ee4eafa249f9de168ea4b36b5d5e315b776d5a6 ]]
[[ "$(sha256sum "$artifact-wal"|cut -d' ' -f1)" == 01ce0b50ab16383b33b8d85aa5971ea36c0c7f1c453bc0ce287de7abd7d44c48 ]]
[[ "$(sha256sum "$fixture"|cut -d' ' -f1)" == 123644e47b0cfe79f7ca366c1a72b4fca4e745893abef404621fc22a30991b7f ]]
expected=$(sha256sum "$artifact" "$artifact-wal")
test_name=db::telegram::linked_refresh_native::actual_imported_linked_refresh_postgres_native_differential
"$bin" --list | grep -Fx "$test_name: test"
sha256sum "$bin" "$fixture"
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
pg_digest=sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c
migr_image=localhost/anatase:b1327e8b15720f1be08791275fc4b423c065e346
test "$(podman image inspect "$pg_image" --format '{{.Digest}}')" = "$pg_digest"
test "$(podman image inspect "$migr_image" --format '{{index .Labels "org.opencontainers.image.revision"}}')" = b1327e8b15720f1be08791275fc4b423c065e346
ctr=''
cleanup() { if [[ -n "$ctr" ]]; then podman rm -f "$ctr" >/dev/null 2>&1 || true; ctr=''; fi; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
ctr=$(podman run --pull=never --detach --publish 127.0.0.1::5432 -e POSTGRES_DB=linked_refresh_fixture -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=synthetic-local-only -e 'POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8' "$pg_image")
port=$(podman port "$ctr" 5432/tcp | cut -d: -f2)
[[ "$port" =~ ^[0-9]+$ ]]
ready=0
for _ in {1..60}; do if podman exec "$ctr" pg_isready -h 127.0.0.1 -U postgres -d linked_refresh_fixture >/dev/null 2>&1; then ready=1; break; fi; sleep 1; done
test "$ready" = 1
engine=$(podman exec "$ctr" psql -qAt -U postgres -d linked_refresh_fixture -c "SELECT current_setting('server_version_num'),datcollate,datctype,datcollversion,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()")
test "$engine" = '160014|en_US.utf8|en_US.utf8|2.36|2.36'
test "$(podman exec "$ctr" dpkg-query -W libc6 | cut -f2)" = '2.36-9+deb12u13'
printf 'source_engine=%s\n' "$engine"
migrate() {
  podman run --pull=never --rm --network="container:$ctr" -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/linked_refresh_fixture -e ANATASE_EXPECTED_DATABASE=linked_refresh_fixture --entrypoint /usr/local/bin/migrate "$migr_image" "$@"
}
migrate
migrate --check
podman exec -i "$ctr" psql --no-psqlrc -q -v ON_ERROR_STOP=1 -U postgres -d linked_refresh_fixture < "$fixture"
RUST_MIN_STACK=8388608 ANATASE_TEST_LINKED_REFRESH_DB="$artifact" ANATASE_TEST_LINKED_REFRESH_PG_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/linked_refresh_fixture" "$bin" "$test_name" --ignored --exact --test-threads=1
test "$(sha256sum "$artifact" "$artifact-wal")" = "$expected"
printf 'imported native artifact unchanged:\n%s\n' "$expected"
