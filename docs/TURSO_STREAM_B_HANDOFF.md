# Turso stream B handoff — operational storage vertical (local, unpublished)

## Coordinates

- Development branch `feat/turso-operational-storage`, based on Anatase `1852fa5e`.
- Telorite dependency (factual, from Anatase `Cargo.toml:143`):
  git rev `3688ffeaba08c06f14ee4eaca7e0ed9f9f485ece`.
  The stable tag `v0.21.0` additionally verified locally as
  `f32101e8bab662798100ce1bdf9feb700d7b5c67` (fetched tag object
  only; no checkout taken).
- `1afac607…` is an Anatase commit in a separate checkout ("docs(port): final registry
  swap…", switching that clone to crates.io telorite 0.21.0).
  It is **not** in this repo's object store and was not used as
  a checkout base. The stated PG base `6cc72bf2…` was likewise
  not found in the checked local repositories — recorded as a
  user-stated local-unpushed commit, not referenced as code.
- No production snapshot is claimed: there is no confirmed
  common production snapshot, and nothing here evidences
  production cutover readiness. Synthetic local data only.

## Engine identity (exactly one per build)

- Testing fork (user-stated): Turso `0.9.0-pre.8`, git rev
  `8e0e396` — **not** the official registry release. It was
  not found in any local `Cargo.lock`, cargo git checkout, or
  branch lock examined (Anatase locks have no `turso` package
  at all; stream A/C branches in anatase-work likewise), so it
  could not be reproduced or mixed in locally.
- This build: **registry `turso = "=0.9.0-pre.10"`,
  `default-features = false`** — the same exact pin
  teloxide-storage itself uses at the Anatase teloxide rev
  (`crates/teloxide-storage/Cargo.toml:113` at `3688ffe` and
  at `v0.21.0`). One identity in this build's lock; no fork
  and registry engines are ever mixed. Existing lock entries
  are untouched (additions only; dual-version additions are
  transitive deps of turso, no package version changed).
- Minimal *published upstream* covering the WAL-mode API this
  adapter uses (`Builder::new_local` + `build`,
  `experimental_multiprocess_wal(false)`, `connect`,
  `busy_timeout`, query/execute with params, `RETURNING`,
  row `get`/`get_value`): **turso 0.8.4** (API-verified from
  the cached registry sources). It was not chosen because
  teloxide-storage's proven patterns pin pre.10 and
  MVCC/conflict surfaces differ between versions. If the fork
  becomes available, switching is a one-line dep change plus
  suite rerun; results here must not be quoted for the fork.

## What landed (files)

| File | Change |
|---|---|
| `src/db/turso_ops.rs` | New opt-in adapter: `OpsStore` trait, `TursoOpsStore` (WAL, BEGIN IMMEDIATE tx behind in-process gate, busy_timeout 5s, whole-tx conflict retry), `OpsBackend` selection (default Postgres), capabilities/Unsupported boundaries |
| `src/bin/turso_ops_smoke.rs` | Runtime entry point (`turso-ops` feature): ingest → claim → ack phases across processes + restart verify |
| `tests/turso_ops_vertical.rs` | 5 integration tests (below) |
| `src/db/mod.rs` | `#[cfg(feature = "turso-ops")] pub mod turso_ops;` only |
| `Cargo.toml` / `Cargo.lock` | `turso-ops` feature + optional `turso` dep + smoke bin target; lock additions only |

PostgreSQL remains the default runtime: `DATABASE_URL` path,
`build_pool`, migrations, and every existing PG repository are
untouched. The vertical is **not** wired into `AppState`/main
dispatch yet (next joint below).

## Contract (for migration stream A and search/MCP stream C)

Schema (created `IF NOT EXISTS` at open):

- `ops_inbox(event_key TEXT PK, chat_id, message_id, payload, received_at_ms)`
- `ops_outbox(id AUTOINCREMENT PK, event_key, kind, payload, state
  pending|leased|done, lease_owner, lease_gen, lease_expires_at_ms,
  attempts, created_at_ms, done_at_ms, UNIQUE(event_key,kind))`
- `ops_trail(id AUTOINCREMENT PK, event_key, actor, action, detail, at_ms)`

Semantics:

- `ingest(event)`: ONE tx — inbox insert
  (`ON CONFLICT(event_key) DO NOTHING RETURNING`), outbox rows,
  trail `ingested`. Duplicate delivery returns
  `duplicate=true` and writes nothing new (idempotent effect).
  Any outbox UNIQUE violation rolls back the whole tx
  (pinned by test). Delivery is at-least-once; exactly-once
  is **not** claimed anywhere.
- `claim_next(worker, ttl_ms, now_ms)`: one tx, FIFO by id;
  claimable = `pending` or `leased` with expired lease
  (caller-injected `now_ms`, strict `<` expiry semantics:
  ack requires `now < expires`). CAS on `lease_gen` gives
  fencing; `attempts` increments per claim.
- `ack(lease, now_ms)`: same tx writes trail `acked` only on
  the first successful transition. Wrong owner/gen, expired,
  or reclaimed lease ⇒ `StaleLease` (nothing applied).
  Re-ack by the same owner/gen after done ⇒ `AlreadyDone`
  (idempotent, no second trail row).
- `capabilities()`: `{atomic_multi_write: true, leases: true,
  cas: true, mvcc: false}`. `open_mvcc` ⇒ explicit
  `Unsupported`. Selecting the default Postgres backend
  through `ops_backend_from_value` returns
  `PostgresDefault` (the existing PG runtime paths remain the
  production default; the ops vertical itself is Turso-only
  in this slice).
- Time is always injected; the store never reads the wall
  clock. Single-process assumption: in-process gate +
  `experimental_multiprocess_wal(false)`; two processes on one
  file are unsupported and untested.

## Verification (executed)

```
cargo test --offline --features turso-ops --test turso_ops_vertical
# 6 passed: happy path + restart persistence, duplicate ingest
# idempotent, rollback on outbox-unique violation (inbox absent),
# concurrent claimants exactly-one + stale ack after reclaim,
# ack at expiry boundary stale, ack rejections (unknown id =
# NotFound, wrong owner, done-by-other), reclaim boundary at
# exactly expires, lease surviving restart, selection default
# + MVCC unsupported

cargo clippy --offline --features turso-ops --lib --bin turso_ops_smoke --test turso_ops_vertical -- -D warnings
# clean

cargo check --offline   # default features (PG default build)
# ok

cargo run --offline --features turso-ops --bin turso_ops_smoke -- --path=/tmp/anatase-turso-smoke.db --phase=ingest
cargo run --offline --features turso-ops --bin turso_ops_smoke -- --path=... --phase=claim-ack
cargo run --offline --features turso-ops --bin turso_ops_smoke -- --path=... --phase=verify
# cross-process: ingest (2 pending) -> claim+ack (1 done) -> verify
# shows done=1 pending=1 with full trail after reopen
```

Full default test suite: **NOT RUN** (change is cfg-gated
additive; default-features compile verified). PG live tests:
not run (no PG touched; disposable PG was not needed).

Independent review (read-only) found and this commit fixes:
ack of a nonexistent outbox id returned false-success
`AlreadyDone` (now `NotFound`; `AlreadyDone` reserved for the
same lease's completed ack), ack trail key taken from the DB
row (not caller-supplied), typed in-tx errors replacing the
`STALELEASE` string sentinel, ingest validation
(empty/dup kinds, empty actor), claim CAS predicate mirroring
the SELECT, single-process limits stated in module docs.
Reviewer's own test rerun was disk-quota blocked in its
sandbox; counts above are from this worktree's runs.

## Limitations / next joints

1. Main-runtime wiring: `AppState.pool` is still `PgPool`
   everywhere; selecting Turso in `app.rs` behind
   `ANATASE_OPS_BACKEND=turso` and routing ingest/claim/ack
   call sites is the next joint (needs stream A decision on
   whether `ops_*` schema replaces or shadows PG tables —
   this slice intentionally does not migrate existing tables).
2. Fork engine `0.9.0-pre.8 @8e0e396`: swap the one-line pin
   when its source is available locally, rerun this suite;
   do not mix identities in one lockfile.
3. No purge/retention on ops tables yet; trail grows unbounded.
4. No multi-process lease safety; MVCC unsupported by design here.
5. Migration CLI (stream A) must map PG `telegram_messages` /
   job tables to this schema (or the repo functions onto it)
   and handle `wal_purges`-style watermark equivalents —
   none exists in the ops schema yet.
6. Search/MCP (stream C) can read via `trail()`/`stats()` or
   raw SQL on the same file under the single-writer caveat.
