# Anatase PostgreSQL → Turso migration tool (Stream A)

Local, synthetic-only migration slice. PostgreSQL remains the only
writer; this tool writes only a local embedded Turso shadow database.
It does not change the Anatase production runtime, the PostgreSQL
baseline, or search/read-model code.

## What it proves

- A consistent PostgreSQL snapshot at a stable watermark.
- Logical IDs, primary/unique keys, and foreign keys preserved into
  Turso tables with the same table/column names.
- Resumable, idempotent snapshot import in batches.
- Trigger change-log replay for inserts, updates (including PK
  changes), and scoped deletes with tombstones.
- Interruption and resume for both snapshot import and replay.
- A parity audit over logical keys, counts, canonical row values,
  batch records, tombstones, and `PRAGMA foreign_key_check`.
- A readable dry-run plan that does not open Turso for writing and
  does not install capture.

## Capture boundary (not a CDC claim)

Capture is an explicit opt-in trigger change log in the source
database schema `turso_migration_capture`. It is **not** presented as
confirmed logical-decoding CDC.

Capture v2 reserves the row field `__anatase_capture_v2_sql_nulls` in
both row images. The field lists the SQL NULL columns, so a JSON value
of `null` survives replay. The trigger forces hexadecimal bytea output.
Before upgrading a local rehearsal, reinstall capture and take a fresh
snapshot. Replay stops on ambiguous legacy nullable JSON or non-hex
bytea. Do not advance the checkpoint manually. Live audit compares
the selected tables' journal position as well as row contents.

Snapshot protocol:

1. Verify a capture trigger exists for every selected table.
2. Acquire session advisory lock `727271001`. Capture triggers take
   the same key transaction-locally, so this waits for any writer
   transaction that already entered a captured table.
3. Start `REPEATABLE READ READ ONLY`, read `max(change_seq)` as the
   stable watermark, then release the advisory lock.
4. Export schema and rows from that same RR snapshot.

Writers after the watermark commit with higher `change_seq` values and
are invisible to the RR snapshot; replay delivers them. A writer that
entered before the lock is granted must commit or abort before the
snapshot is taken. The WAL LSN is recorded only as a diagnostic.

Operational prerequisites for any real use (outside this local slice):

- install capture in a controlled maintenance step and be able to roll
  it back;
- every writer to selected tables must pass through the triggers (no
  disabled triggers, `session_replication_role=replica` bypass, direct
  change-log edits/truncation, `TRUNCATE` on selected tables, or
  unobserved DDL). Capture verification is strict: it requires enabled
  AFTER INSERT/UPDATE/DELETE row triggers on the capture function with
  exactly the discovered PK arguments;
- selected tables need primary keys and lowercase
  `[a-z_][a-z0-9_]*` identifiers; generated columns are unsupported;
  FK-referenced tables must be included in the selection. Keep the
  same `--batch-size` when resuming an interrupted import (recorded
  batch checksums bind the batch grouping);
- accept brief writer delay at trigger points while the snapshot lock
  is held (released right after the watermark is fixed), plus
  change-log growth/retention monitoring;
- handle snapshot files as sensitive database exports.

## Snapshot format

NDJSON (`anatase-turso-snapshot-v1`):

- first line: header with `snapshot_id`, `source_schema`,
  `watermark_change_seq`, diagnostic `wal_lsn`, and discovered table
  schemas (columns, PK, uniques, FKs);
- following lines: `{"table": "...", "values": {column: tagged}}`.

Tagged logical values are `null`, `int`, `bool`, `text`, and
`bytes_hex`. Turso storage mapping for this slice:

- integers → `INTEGER` (verbatim Rust logical IDs);
- booleans → `INTEGER` 0/1;
- bytea → `BLOB`;
- timestamps, dates, floats/numerics, json/jsonb, arrays, enums/domains
  and other text-like PG types → canonical `TEXT`.

Non-unique indexes, defaults, and sequence-generator runtime semantics
are not recreated in this slice.

## Engine identity

See `ENGINE.md`. The acceptance engine is the Turso fork
`0.9.0-pre.8` at revision prefix `8e0e396`; the interim green build in
this commit used registry `turso 0.8.4` and is not a same-engine fork
proof. Do not mix engine identities in one build.

## Commands

Set `DATABASE_URL` (never printed by the tool) or pass `--pg-url`.
Repeat `--table` for every selected table, including FK-referenced
tables. For the interim registry build recorded in `ENGINE.md`, use
`RUSTUP_TOOLCHAIN=nightly-2026-04-01` in this environment.

```sh
export DATABASE_URL='postgres://USER:PASSWORD@127.0.0.1:5433/DB?sslmode=disable'

# Dry-run only: schema/counts/watermark plan, no Turso write, no capture install.
cargo run --offline -- plan --table telegram_users --table telegram_messages --batch-size 100

# Explicitly install migration-owned capture objects in the target DB.
cargo run --offline -- install-capture --table telegram_users --table telegram_messages

# Consistent snapshot at the stable watermark.
cargo run --offline -- export --table telegram_users --table telegram_messages --out /tmp/snapshot.jsonl

# Resumable batch import into a local Turso file.
cargo run --offline -- import --snapshot /tmp/snapshot.jsonl --turso-path /tmp/anatase.db --batch-size 100
# Local fault injection hooks (also resume-tested): --fail-after-batches N

# Optional historical scope sidecar: both names must be new files in the
# same existing owner-private directory. The authorized snapshot role must
# already have SELECT on mcp_private.instance_scope.
cargo run --offline -- export-native-ordered-with-scope --table telegram_messages \
    --out private/snapshot.jsonl --scope-out private/scope.json
# Use the full intended table selection, not just this illustrative single table.
# Success reports approval=required: independently review and pin the sidecar
# before verify-historical-scope-rules79; it is not a live scope or owner grant.
# If the second publication races and fails, the valid snapshot may remain;
# only successful completion attests to both outputs. Existing files are never replaced.

# Replay captured changes after the snapshot watermark; PG stays writer.
cargo run --offline -- replay --snapshot /tmp/snapshot.jsonl --turso-path /tmp/anatase.db --batch-size 100
# Local fault injection hook: --fail-after-changes N

# Parity audit of Turso against the snapshot file (before replay).
cargo run --offline -- audit --snapshot /tmp/snapshot.jsonl --turso-path /tmp/anatase.db

# After replay, audit Turso against a fresh PG snapshot at head.
cargo run --offline -- audit-live --snapshot /tmp/snapshot.jsonl --turso-path /tmp/anatase.db
```

## Avatar Claim V2 storage preparation

The current 79-table catalogue has a distinct Avatar Claim V2 schema.
Do not pass it off as the historical Rules V1 catalogue.

- Initialize a new owner-private local pair with `init-unified-ordered-rules-avatar-claim-v2-schema`.
- Use `--domain unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2` for both streamed native schema capture and streamed import.
- After independently captured sequence evidence, run `seed-unified-ordered-rules-avatar-claim-v2-id-floors-streamed` on the quiesced local target (35 serial floors and the named observation allocator).
- Pin the snapshot, manifest, sequence sidecar, seed output, main and WAL using format `anatase-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2-post-floor-pins-v1`; use `audit-post-floor-ordered-rules-avatar-claim-v2` for the immutable storage audit.

All these commands remain storage-only. Their receipts report
`writable_target_supported=false`. The distinct read-only
`diagnose-fallback-pg-rules79-avatar-claim-v2` and
`diagnose-reverse-rules79-avatar-claim-v2` use the V2 baseline and independently
pinned same-snapshot historical scope, exact local fallback identity or
quiesced pinned after-image. They return historical/delta aggregates only.
Neither V1 nor V2 diagnostics establish current authority, serving startup,
production cutover, or permission to apply a rollback.

## Local integration proof

```sh
tools/turso-migration/run-local-test.sh
```

The harness recreates only `anatase_turso_a_test` in the repository's
local dev PostgreSQL container and runs the ignored integration test
explicitly. The test seeds synthetic Anatase-shaped tables, races a
blocked writer against snapshot export, interrupts and resumes import
and replay, replays twice, and compares Turso against literal expected
rows plus PG counts, FK checks, and tombstones.

## Known limitations / next joints

- Export currently materializes the selected snapshot in memory before
  writing the file; streaming export is the next scale step.
- Tables without a primary key, generated columns, FKs to unselected
  tables, and FK cycles fail closed in this slice.
- Native PG runtime types are intentionally canonicalized to the
  logical TEXT/INTEGER/BLOB mapping above; runtime/search streams must
  code against that contract or agree a versioned revision.
- Logical-decoding CDC (replication slot/`pgoutput` or similar) is a
  separate decision requiring `wal_level=logical`, replication
  privileges, slot lifecycle, retention, and a parser; it is not
  claimed here.
- No production snapshot exists in this work and no cutover readiness
  follows from the synthetic proof.
