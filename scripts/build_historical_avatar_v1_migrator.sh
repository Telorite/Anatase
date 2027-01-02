#!/usr/bin/env bash
# Build the immutable pre-avatar-UUID migration epoch for *historical
# disposable test databases only*. Never use this as a runtime fallback.
set -euo pipefail
cache=
if [[ $# == 3 && $1 == --reflink-cache ]]; then
    cache="$(realpath -- "$2")"
    test -d "$cache/debug"
    shift 2
fi
if [[ $# != 1 ]]; then
    echo "usage: $0 [--reflink-cache EXISTING_CARGO_TARGET] NEW_PRIVATE_OUTPUT_DIRECTORY" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/.." && pwd)"
pin=2e0574853ccafc599e31da8d38f0ad5c1a3057b0
# The CI checkout includes history. Refuse a missing or unrelated pinned
# commit rather than silently using the current migrator.
test "$(git -C "$root" rev-parse --verify "$pin^{commit}")" = "$pin"
git -C "$root" merge-base --is-ancestor "$pin" HEAD
umask 077
mkdir "$1"
out="$(cd "$1" && pwd)"
build="$(mktemp -d "$out/build.XXXXXX")"
source="$build/source"
cleanup() {
    if [[ -d "$source" ]]; then
        git -C "$root" worktree remove --force "$source" >/dev/null 2>&1 || true
    fi
    # This directory was created above under a fresh private output.
    rm -rf -- "$build"
}
trap cleanup EXIT
trap "exit 130" INT
trap "exit 143" TERM
git -C "$root" worktree add --detach "$source" "$pin"
test "$(git -C "$source" rev-parse HEAD)" = "$pin"
test ! -e "$source/migrations/20270101120000_spammer_avatar_claim_token.sql"
test -z "$(git -C "$source" status --porcelain --untracked-files=no)"
# Optional local rehearsal: clone build artifacts by filesystem reflink into
# our separate target; no mutation/reuse of the caller target directory. CI
# uses the fresh target path by default.
if [[ -n "$cache" ]]; then
    mkdir "$build/target"
    cp -a --reflink=always -- "$cache/." "$build/target/"
fi
(
    cd "$source"
    CARGO_TARGET_DIR="$build/target" CARGO_PROFILE_DEV_DEBUG=0 \
      cargo build --locked --offline --features turso-ops,search-turso,rules-djs,rules-turso \
        --bin migrate --bin provision_mcp_instance_scope
)
test "$(git -C "$source" rev-parse HEAD)" = "$pin"
test -z "$(git -C "$source" status --porcelain --untracked-files=no)"
install -m 0700 "$build/target/debug/migrate" "$out/migrate"
install -m 0700 "$build/target/debug/provision_mcp_instance_scope" "$out/provision_mcp_instance_scope"
printf '%s\n' "$pin" > "$out/source-revision.txt"
sha256sum "$source/Cargo.lock" | cut -d ' ' -f1 > "$out/cargo-lock.sha256"
(cd "$out" && sha256sum migrate provision_mcp_instance_scope > binaries.sha256)
