# Engine identity for Stream A

## Required acceptance identity (maintainer-provided)

- Engine: Turso fork `Mar2ianen/turso`
- Package version: `turso 0.9.0-pre.8`
- Exact revision prefix: `8e0e396`
- This is **not** the official crates.io registry build. Do not mix
  this identity with registry prereleases in one build or assume that
  database files/APIs are interchangeable without a reopen/audit check
  on the exact engine.

Local verification for this slice did not find a
`git+https://github.com/Mar2ianen/turso#8e0e396...` entry in the
Cargo.lock files or cargo git cache available in the checked Anatase
worktrees. A locally observed fork checkout exists at the same
`0.9.0-pre.8` version on a `t06-vector` branch, but revision `8e0e396`
was not present in its fetched refs and its HEAD is different; it was
therefore **not** used as a path dependency or silently substituted.
Until the exact fork source/lock entry is available to this worktree,
same-engine acceptance against the fork is `BLOCKED`, not PASS.

## Current interim build identity in this commit

The code in this commit was compiled and tested against:

- `turso = "=0.8.4"` from crates.io
  (`source = "registry+https://github.com/rust-lang/crates.io-index"`,
  checksum `b2132e5db79a10266c0f9d76ca89433c4b417848c7a0935ae50c613f68118c85`
  in `Cargo.lock`)
- direct dependency features: `default-features = false` (no direct
  `fts`/`mimalloc` edge; the first interim commit used crate defaults,
  then the feature-minimized build was verified separately below).
- toolchain used for the green run: `nightly-2026-04-01`. The default
  stable toolchain in this environment failed inside `turso_core`
  0.8.4 (allocator `DynVec` API), so toolchain is part of the recorded
  build identity for this interim proof.

This registry build proves the migration logic against one fixed
published engine. It does **not** prove acceptance on the fork above.

## Minimal published-upstream capability statement

Capabilities actually used by Stream A:

- embedded local database open (`Builder::new_local`);
- prepared execute/query with positional parameters;
- immediate transactions and commit/rollback on drop;
- `busy_timeout`;
- SQLite/Turso DDL with PK/UK/deferrable FKs;
- `PRAGMA foreign_keys` and `PRAGMA foreign_key_check`.

No FTS, vector search, sync/network, TLS, or SIMD capability is used
by the migration importer/replayer/audit. The minimal published
feature set verified for this slice is therefore `turso 0.8.4` with
`default-features = false` at this tool's direct dependency
(removing `fts`/`mimalloc` from the direct edge): the unit tests and
the disposable local PG/Turso integration test pass under that
feature set on `nightly-2026-04-01`. The fork's
`0.9.0-pre.8` binding defaults are broader (`mimalloc`, `fts`,
`simd`, `tls-aws-lc`), but Stream A does not need those capabilities
for snapshot import/replay.

Missing/unverified capability, explicitly: equivalence with fork
`8e0e396` (API details, allocator/toolchain compatibility, on-disk
format behavior, and any fork-only fixes) is unverified. Switching
the pin to the fork, to registry `0.9.0-pre.10`, or to a minimized
feature set must be a separate recorded change with tests rerun on
that single engine identity.

## PostgreSQL base reference

The maintainer-provided exact PG base for the wider project is
`6cc72bf28b3bd6ef5e8e762346060b1343324e04` (local, unpushed). That
object was not present in the object stores checked for this slice, so
it is cited here only as an external reference. This worktree was
created from the verified available base
`1afac607514dacbae548578f2e347424503d7439`; no live checkout was used.
