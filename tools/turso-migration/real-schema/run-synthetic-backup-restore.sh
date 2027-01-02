#!/usr/bin/env bash
# Disposable, network-disabled PG and SQLite fixtures only. Does not accept a DB URL.
set -euo pipefail
umask 077
if [ "$#" -ne 1 ]; then echo "usage: $0 NEW_SYNTHETIC_RESULTS_DIR" >&2; exit 2; fi
root=$(cd "$(dirname "$0")" && pwd)
mkdir -- "$1"
out=$(cd "$1" && pwd)
image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
expected=sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c
podman image exists "$image"
test "$(podman image inspect "$image" --format '{{.Digest}}')" = "$expected"
name="anatase-source-restore-fixture-$$-$RANDOM"
# Test-only trust because no host network/socket or port mapping is provided.
podman run -d --name "$name" --network none --pull never --tmpfs /var/lib/postgresql/data:rw,size=768m --tmpfs /fixture:rw,size=768m \
    -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_INITDB_ARGS='--locale=en_US.utf8 --encoding=UTF8' \
    "$image" -c listen_addresses='' -c timezone=UTC > "$out/container-id"
cleanup() { podman rm -f "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT
for i in $(seq 1 60); do if podman exec "$name" pg_isready -U postgres >/dev/null; then break; fi; sleep 1; done
podman exec "$name" pg_isready -U postgres >/dev/null
podman exec "$name" chown postgres:postgres /fixture
pg() { podman exec -i --user postgres "$name" "$@"; }
psql_source() { pg psql -X -qAt -v ON_ERROR_STOP=1 -d synthetic_restore_fixture "$@"; }
pg psql -X -v ON_ERROR_STOP=1 -d postgres < "$root/synthetic_backup_restore_fixture.sql" > "$out/setup.log"
psql_source < "$root/synthetic_backup_restore_evidence.sql" > "$out/source.json"
# Logical dump of the independently restorable database plus private globals metadata.
pg pg_dump --format=custom --create --dbname=synthetic_restore_fixture > "$out/logical.dump"
pg pg_dumpall --globals-only --no-role-passwords > "$out/globals.sql"
pg pg_restore --list < "$out/logical.dump" > "$out/logical.toc"
# Cluster physical base backup includes WAL required for startup without source access.
# pg_verifybackup verifies the SHA256 manifest before archive use.
pg pg_basebackup --pgdata=/fixture/physical --format=plain --wal-method=stream --checkpoint=fast --manifest-checksums=SHA256 > "$out/basebackup.log"
pg pg_verifybackup /fixture/physical > "$out/physical-verify.log"
pg tar -C /fixture/physical -cf - . > "$out/physical.tar"
# Change live *synthetic* source after backup to distinguish restore point in time.
psql_source -c "INSERT INTO child VALUES(2,2,'after backup');"
# Physical restore into a separate directory and Unix socket, never use source PGDATA.
pg mkdir /fixture/physical-restore /fixture/physical-socket
pg tar -C /fixture/physical-restore -xf - < "$out/physical.tar"
pg pg_verifybackup /fixture/physical-restore > "$out/physical-restored-verify.log"
pg pg_ctl -D /fixture/physical-restore -l /fixture/physical-restore.log -o "-c listen_addresses='' -p 55431 -k /fixture/physical-socket -c timezone=UTC" -w start >/dev/null
pg psql -X -qAt -v ON_ERROR_STOP=1 -h /fixture/physical-socket -p 55431 -d synthetic_restore_fixture < "$root/synthetic_backup_restore_evidence.sql" > "$out/physical-restored.json"
cmp "$out/source.json" "$out/physical-restored.json"
pg pg_ctl -D /fixture/physical-restore -m fast -w stop >/dev/null
# Independent logical restore cluster; input archived SQL is synthetic only.
pg initdb -D /fixture/logical-restore --locale=en_US.utf8 --encoding=UTF8 --auth=trust > "$out/logical-init.log"
pg mkdir /fixture/logical-socket
pg pg_ctl -D /fixture/logical-restore -l /fixture/logical-restore.log -o "-c listen_addresses='' -p 55432 -k /fixture/logical-socket -c timezone=UTC" -w start >/dev/null
# Bootstrap role postgres already exists. Recreate exact one synthetic NOLOGIN role;
# actual production globals restoration needs explicit versioned operator role mapping.
pg psql -X -v ON_ERROR_STOP=1 -h /fixture/logical-socket -p 55432 -d postgres -c 'CREATE ROLE synthetic_restore_reader NOLOGIN' >/dev/null
pg pg_restore --exit-on-error --create -h /fixture/logical-socket -p 55432 -d postgres < "$out/logical.dump"
pg psql -X -qAt -v ON_ERROR_STOP=1 -h /fixture/logical-socket -p 55432 -d synthetic_restore_fixture < "$root/synthetic_backup_restore_evidence.sql" > "$out/logical-restored.json"
cmp "$out/source.json" "$out/logical-restored.json"
pg pg_ctl -D /fixture/logical-restore -m fast -w stop >/dev/null
python "$root/synthetic_sqlite_backup_restore.py" "$out" > "$out/sqlite-evidence.json"
# SHA256 and byte sizes of private synthetic evidence; don't claim source physical capacity.
python - "$out" <<'PY'
import hashlib,json, pathlib,sys
p=pathlib.Path(sys.argv[1]); names=['logical.dump','globals.sql','logical.toc','physical.tar','source.json','physical-restored.json','logical-restored.json','sqlite-backup.db','sqlite-evidence.json']
result={'synthetic_only':True,'native_runtime_supported':False,'artifacts':{}}
for name in names:
    f=p/name
    with f.open('rb') as r: h=hashlib.file_digest(r,'sha256').hexdigest()
    result['artifacts'][name]={'bytes':f.stat().st_size,'sha256':h}
(p/'evidence.json').write_text(json.dumps(result,sort_keys=True,indent=2)+'\n')
print(json.dumps(result,sort_keys=True))
PY
