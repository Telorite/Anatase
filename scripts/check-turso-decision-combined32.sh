#!/usr/bin/env bash
# Independent synthetic PG16 oracle for already-built staged native tests.
# Usage: script TEST_BINARY MIGRATION_REPO FIXTURE_REV VERIFIED_NATIVE_DB [--review-worker]
# Never use an existing database or bot credentials.
set -euo pipefail
[[ $# == 4 || ( $# == 5 && "$5" == --review-worker ) ]] || { echo 'usage: check-turso-decision-combined32.sh TEST_BINARY MIGRATION_REPO FIXTURE_REV VERIFIED_NATIVE_DB [--review-worker]' >&2; exit 2; }
script_dir=$(cd "$(dirname "$0")" && pwd)
bin=$(realpath "$1"); migration=$(realpath "$2"); rev=$(git -C "$migration" rev-parse "$3^{commit}"); artifact=$(realpath "$4")
test -x "$bin"; test -f "$artifact"; test -f "$artifact-wal"
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
pg_digest=sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c
migr_image=localhost/anatase:b1327e8b15720f1be08791275fc4b423c065e346
test "$(podman image inspect "$pg_image" --format '{{.Digest}}')" = "$pg_digest"
test "$(podman image inspect "$migr_image" --format '{{index .Labels "org.opencontainers.image.revision"}}')" = b1327e8b15720f1be08791275fc4b423c065e346
fixtures=(source_fixture.sql reaction_source_fixture.sql membership_source_fixture.sql combined_archive_typed_pending_fixture.sql decision_source_fixture.sql audit_action_source_fixture.sql combined_decision_pre_label_fixture.sql spam_label_source_fixture.sql combined_decision_extra_fixture.sql moderation_reports_source_fixture.sql combined_decision_avatar_review_source_fixture.sql)
export RUST_MIN_STACK="${RUST_MIN_STACK:-8388608}"
export ANATASE_TEST_DECISION_COMBINED32_DB="$artifact"
expected=$(sha256sum "$artifact" "$artifact-wal")
ctr=''
cleanup() { if [[ -n "$ctr" ]]; then podman rm -f "$ctr" >/dev/null 2>&1 || true; ctr=''; fi; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'fixture_rev=%s\n%s\n' "$rev" "$expected"
tests=(features::labels::native_staged::actual_combined32_scoped_label_avatar_postgres_differential features::decision_audit::repo::embedded::profile_staged::actual_combined32_profile_review_materialization_postgres_differential)
if [[ "${5:-}" == --review-worker ]]; then tests=(features::spam_review::native_staged::tests::actual_native_review_worker_with_pg_old_reclaim_witness); fi
for test in "${tests[@]}"; do
  python3 "$script_dir/run_libtest_exact_checked.py" list "$bin" "$test"
done
for test in "${tests[@]}"; do
  ctr=$(podman run --pull=never --detach --publish 127.0.0.1::5432 -e POSTGRES_DB=decision_label_fixture -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=synthetic-local-only -e 'POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8' "$pg_image")
  port=$(podman port "$ctr" 5432/tcp | cut -d: -f2)
  [[ "$port" =~ ^[0-9]+$ ]]
  ready=0
  for _ in {1..60}; do if podman exec "$ctr" pg_isready -h 127.0.0.1 -U postgres -d decision_label_fixture >/dev/null 2>&1; then ready=1; break; fi; sleep 1; done
  test "$ready" = 1
  engine=$(podman exec "$ctr" psql -qAt -U postgres -d decision_label_fixture -c "SELECT current_setting('server_version_num'),datcollate,datctype,datcollversion FROM pg_database WHERE datname=current_database()")
  test "$engine" = '160014|en_US.utf8|en_US.utf8|2.36'
  printf 'source_engine=%s\n' "$engine"
  test "$(podman exec "$ctr" dpkg-query -W -f='${Version}' libc6)" = '2.36-9+deb12u13'
  for check in apply check; do
    args=(); [[ "$check" = check ]] && args=(--check)
    podman run --pull=never --rm --network="container:$ctr" -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/decision_label_fixture -e ANATASE_EXPECTED_DATABASE=decision_label_fixture --entrypoint /usr/local/bin/migrate "$migr_image" "${args[@]}"
  done
  for fixture in "${fixtures[@]}"; do
    git -C "$migration" show "$rev:tools/turso-migration/real-schema/$fixture" | podman exec -i "$ctr" psql --no-psqlrc -q -v ON_ERROR_STOP=1 -U postgres -d decision_label_fixture
  done
  ANATASE_TEST_DECISION_COMBINED32_PG_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/decision_label_fixture" python3 "$script_dir/run_libtest_exact_checked.py" run "$bin" "$test"
  cleanup
  # Separate fresh PG per test: source sequence reservations survive rollbacks.
  test "$(sha256sum "$artifact" "$artifact-wal")" = "$expected"
done
printf 'imported native artifact unchanged:\n%s\n' "$expected"
