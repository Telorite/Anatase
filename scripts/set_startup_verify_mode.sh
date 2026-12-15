#!/usr/bin/env bash
# Idempotently set ANATASE_STARTUP_MIGRATION_MODE=verify in one
# instance .env, preserving every other line and the file mode.
# Used by the release rollout: the shipped binary then verifies the
# schema read-only at startup instead of applying migrations; schema
# changes happen beforehand via the separate `migrate` operator
# binary. Rollback restores the previous .env from the verified
# backup (mode included).
set -euo pipefail

environment_file="${1:?usage: set_startup_verify_mode.sh <environment-file>}"
test -f "$environment_file"
directory="$(dirname -- "$environment_file")"
temporary_file="$(mktemp "$directory/.startup-mode.XXXXXXXX")"
cleanup() {
    rm -f -- "$temporary_file"
}
trap cleanup EXIT

awk '
    /^[[:space:]]*(export[[:space:]]+)?ANATASE_STARTUP_MIGRATION_MODE[[:space:]]*=/ { next }
    { print }
' "$environment_file" > "$temporary_file"
printf '%s\n' 'ANATASE_STARTUP_MIGRATION_MODE=verify' >> "$temporary_file"
chmod --reference="$environment_file" "$temporary_file"
chown --reference="$environment_file" "$temporary_file"
mv -f -- "$temporary_file" "$environment_file"
trap - EXIT

test "$(grep -Ec '^[[:space:]]*(export[[:space:]]+)?ANATASE_STARTUP_MIGRATION_MODE[[:space:]]*=' "$environment_file")" -eq 1
