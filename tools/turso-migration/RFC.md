# RFC: snapshot + trigger change-log import to Turso (Stream A slice)

Status: local synthetic slice implemented; production use not authorized
by this document.

## Context

The overall project is to replace PostgreSQL with Turso in Anatase.
Streams must not edit the same files. This stream owns only the
snapshot/import boundary: a separate migration tool, its tests, and
this RFC. PostgreSQL remains the sole writer until a separate,
explicit cutover decision exists. There is no confirmed common
production snapshot in scope, so nothing here proves production
cutover readiness.

## Decision for this slice

Use an opt-in PostgreSQL trigger change log as the local capture
mechanism, with a stable `change_seq` watermark.

- `install-capture` creates migration-owned schema/table/function and
  one trigger per selected table.
- Each captured row change appends old/new row JSON and PK images to
  `turso_migration_capture.change_log` in the same transaction as the
  data change.
- Capture triggers first take transaction-local advisory lock
  `727271001`. This serializes captured writers with respect to the
  snapshot lock. Identity-sequence gaps from aborted transactions are
  harmless: aborted seq values never become visible, and no later
  visible seq can overtake an in-flight captured writer because that
  writer holds the advisory lock until commit/abort.
- Snapshot export acquires the same key as a session lock, then starts
  a REPEATABLE READ READ ONLY transaction, reads `max(change_seq)`, and
  releases the session lock. Schema + rows are exported from that RR
  snapshot. The watermark is therefore the boundary between rows in
  the snapshot and changes delivered by replay.

## Alternatives considered

### Logical decoding / replication slot

`pgoutput` is a binary protocol and needs a replication-client parser,
slot lifecycle, retention management, and `wal_level=logical` plus
replication privileges. The available local dev PostgreSQL reports
`wal_level=replica`. `test_decoding` exists in the image but its text
output is plugin-specific and fragile for typed values. This slice
does not claim CDC; a future slot-based design can reuse the same
snapshot format, watermark discipline, Turso importer, replay
applier, and audit.

### Repeated full-snapshot diff

Re-exporting and diffing whole tables can converge state tables, but
it can miss insert-then-delete history between polls and cannot by
itself prove an ordered, gap-free change boundary for audit/event
tables. It was rejected as the primary mechanism for this slice.

### Writer quiesce only

Pausing all writers for a full export is operationally simple but has
a long stall and still needs a durable resume/replay story for changes
after restart. The advisory-lock protocol limits the stall to
snapshot establishment; writers then continue and are captured above
the watermark.

## Formats and target contract

Snapshot files are NDJSON v1 (see `README.md`). The Turso target keeps
logical table/column names, PKs, unique constraints, and deferrable
FKs. Integers are stored verbatim; booleans as 0/1 integers; bytea as
blobs; timestamps/floats/numerics/json/arrays/domains as canonical
text. This is the local boundary other streams should code against
until a versioned schema revision replaces it.

## Safety properties pursued

- Snapshot ↔ watermark: no captured change at or below the watermark
  is missing from the RR snapshot; no captured change above it is
  included in that snapshot.
- Import batches commit with batch records `(snapshot_id, batch_no,
  checksum)`; resume verifies and skips recorded batches.
- Replay applies each `change_seq` once per Turso database, records
  applied seqs in the same Turso transaction, and maintains scoped
  tombstones for deletes/PK moves.
- Audit compares Turso with the snapshot by PK set and canonical row
  values, checks batch-row sums, tombstone absence, and FK integrity.

## Operational prerequisites (explicit)

1. Disposable/local DB for this slice; production snapshot handling is
   a separate authorized operation with privacy controls.
2. Capture installation is a schema change on the source: schedule it,
   monitor change-log growth, and define retention/removal/rollback.
3. No bypass of triggers for selected tables (disabled triggers,
   replica role, manual log edits, `TRUNCATE`) during the capture
   window. Verification requires enabled AFTER row triggers on the
   capture function with exactly the discovered PK arguments.
4. Primary keys required; generated columns and FK cycles unsupported
   in this slice; include FK-referenced tables in the selection.
5. Writers may briefly wait on the capture advisory lock; measure that
   stall before any operational use.
6. Snapshot files and Turso shadow files are sensitive exports even
   when synthetic in this slice.

## Cutover non-goals

This RFC does not choose the runtime backend, query layer, search
design, sequence-generator semantics, index strategy, backup/restore,
or cutover/rollback procedure. Those are separate stream decisions
that must consume or revise this boundary explicitly.

## Open next steps

- Re-run this slice on the exact acceptance engine (fork
  `0.9.0-pre.8` revision `8e0e396`) once its source/lock entry is
  available in the worktree; record that single identity for any
  benchmark or compatibility claim. See `ENGINE.md`.
- Streaming snapshot export for large tables.
- Broader PG type matrix (domains, arrays of composites, ranges,
  geometric types, generated columns) with fail-closed tests.
- Optional logical-slot capture mode behind the same importer/audit
  contracts, only after local `wal_level=logical` proof.
- Retention/compaction policy for tombstones and applied-change
  records in a long-lived shadow.
