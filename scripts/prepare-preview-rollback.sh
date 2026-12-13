#!/usr/bin/env bash
# Offline, same cluster. Supply PGHOST/PGPORT/PGUSER, PGDATABASE (source),
# a brand new destination name and both migrate binaries. Freeze writers
# first. This never switches the live connection or edits migration ledgers.
set -euo pipefail
: "${PGDATABASE:?set source database}" "${PGHOST:?set host}" "${PGUSER:?set role}"
: "${PREVIEW_MIGRATE:?path to migrate built at 120f3cc}" "${CURRENT_MIGRATE:?path to current migrate}"
target=${1:?pass an unused database name}
[[ $target =~ ^[a-z][a-z0-9_]{0,62}$ && $target != "$PGDATABASE" ]]
[[ -x $PREVIEW_MIGRATE && -x $CURRENT_MIGRATE ]]
# Refuse to overwrite any existing destination, including a failed attempt.
createdb --template=template0 "$target"
export DATABASE_URL="postgres:///$target"
"$PREVIEW_MIGRATE"
"$CURRENT_MIGRATE"
# Preserve the actual instance scope. The destination contains just the
# initial provisioning row. An incomplete dump never reaches COMMIT.
{
    printf '%s\n' 'BEGIN;' 'SELECT pg_advisory_xact_lock(5567381882901844037::bigint);' \
        'DELETE FROM mcp_private.instance_scope;'
    pg_dump --data-only --no-owner --no-acl --exclude-table=public._sqlx_migrations \
        --exclude-table=public._anatase_poll_migrations --dbname="$PGDATABASE" || exit 1
    printf '%s\n' 'COMMIT;'
} | psql -X -q -v ON_ERROR_STOP=1 --dbname="$target"
"$PREVIEW_MIGRATE"
printf 'Preview migration check passed on %s. Verify the copy before cutover.\n' "$target"
