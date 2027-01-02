# Joined Turso experiment (not a deployment or backend switch)

Baseline: local PostgreSQL release preview ae3e3be700fc06e0a3386754597e26315d5a962e. Historical stream handoffs refer to the engines their authors could run. For this integration the current engine identity is Mar2ianen/turso 0.9.0-pre.8 at 5bfb7a138fff418258804e44560bb6986c2190dc. The earlier historical fixtures were generated with 8e0e39645899bf6ab90de758d280c651f2b07e80; The earlier endpoint-independent norm-guard optimization was pinned at aae9ee3b2ecade908fa1483468fdc887c91b8ca9. The current revision also corrects mathematically proved collinear float32 endpoints across SIMD kernels; the historical fixture provenance is unchanged. Run scripts/check-turso-lanes-engine.sh after dependencies are cached: one engine per root combined, migration-tool, and existing embedded-lab graphs. The lab's compatibility shim re-exports this engine; it does not introduce another Turso core. The default Anatase runtime dependency graph does not include Turso; its app routes are still PostgreSQL.

Original branch histories represented by the imported commits:
- A, tool and tests: 1afac607..46d5fb19f5a781c796f7b3017b2ae832b1afe46c.
- B, opt-in operations store and smoke CLI: 1852fa5e..6491ecb980b39b64f80a31d22ba069c1c40d037a.
- C, opt-in search read model and MCP-shaped boundary: 1afac607..fdd4f4746a841b95d8d47a6d179dcc3d4d36b7dd.

## What joins, and what does not

The three lanes share the exact engine, not a production database or automatic wiring. A projects a selected PG snapshot and committed trigger changes into a Turso shadow. B exercises one atomic operational vertical in a separate Turso file (inbox + outbox + audit, fenced claim/ack, WAL/BEGIN IMMEDIATE, no MVCC claim). C reads and indexes a separate projection from explicitly passed IndexDoc inputs. An exporter→IndexDoc projection and a runtime adapter feeding B are separate integration steps; no staging/production writers, routing, provider calls, or MCP API registration change.

C uses Turso native FTS with ru_stem and fails opening when the pin cannot create it. This is not SQLite FTS5, not a silent fallback scanner, and not a reproduction of PostgreSQL rank weights. Scope and tombstones (deleted/spam-marked/default-forwarded) are SQL predicates before the local candidate caps; index input is synthetic. Literal and vector scan/materialization remain bounded. FTS limits/results and RRF differ from PG; no production retrieval parity claims for attached voice transcripts, forward inclusion, broad media/date/reply filter matrix, cursor/replies pagination, stale captures, or large-volume ranking. No actual user dataset is used.

A refuses parity drift/partial failure per its migration/replay test. B is no authorization to resend an ambiguous Telegram action. C is no authorization to expose a public MCP tool or widen existing scope. Full runtime cutover remains blocked until there is an integrated production-shaped A→B/C pipeline, same-snapshot PostgreSQL/Turso quality gates, reviewed reconciliation/rollback and explicit deployment approval.

## Reproduce locally (without real credentials)

- All three graphs: scripts/check-turso-lanes-engine.sh.
- A: cargo test --offline --locked --manifest-path tools/turso-migration/Cargo.toml, then run its ignored local_pg_turso integration against a newly created disposable PG16 container bound only to 127.0.0.1. Supply only ANATASE_TURSO_A_TEST_DATABASE_URL for that disposable fixture. Never point the capture/install/export commands at existing or production databases.
- B/C together: cargo test --offline --locked --features turso-ops,search-turso --lib features::search_turso; cargo test --offline --locked --features turso-ops,search-turso --test turso_ops_vertical. B smoker can run three separate processes with a new scratch filename: cargo run --offline --locked --features turso-ops,search-turso --bin turso_ops_smoke -- --path=/path/to/new/scratch.db --phase=ingest (then claim-ack and verify).
- Default PostgreSQL graph: cargo check --offline --locked --workspace --all-targets. Previously verified exact PG runtime integration and rollback evidence apply only when Pg routes and main migrations match the baseline; recheck candidate before release.
- Keep CARGO_PROFILE_DEV_DEBUG=0, CARGO_BUILD_JOBS=2 and CARGO_TARGET_DIR on non-tmpfs storage for combined tests; set RUST_MIN_STACK=8388608. No smoke requires outbound provider/Telegram traffic.

## Local, production-shaped A → C gate

`scripts/check-turso-shadow-search.sh` (set separate `CARGO_TARGET_DIR` and
`MIGRATION_TARGET_DIR` absolute paths; requires a locally cached
`postgres:17.6-alpine` image and the locked Cargo cache). It starts a new
loopback-only synthetic PostgreSQL container, uses A's actual CLI to capture,
export, import, audit, replay, and audit the pinned fork's persisted shadow,
then runs C's normal MCP-shaped search function against a reopened native
`ru_stem` file. No production config, application/runtime registration or
network services beyond the disposable loopback PG are involved.

The bridge reads the same Telegram IDs and supported text/profile fields as
the PostgreSQL model, not the database surrogate ID. It validates expected
snapshot identity and exact committed capture sequence in a single read
transaction. The caller must quiesce A and independently pass its audit
first; identity/sequence alone do not prove a complete import. It caps the
local generation at 10,000 rows, requires text, supported user identity and
valid imported types, and refuses unsupported or missing facts rather than
fabricating authors or showing unmoderated rows. The caller receives a new
generation path only after validation and successful writes; older paths are
not touched or promoted. The test checks scope (including the same message
ID in two chats), reply ID, original text, 64-bit author ID, timestamp,
author rename, delete/spam/manual+automatic forward suppression, and stale
or invalid generation refusal without publishing output.

The edit and physical delete are replayed by **A**. **C** rebuilds a fresh
bounded generation from that persisted result, not a cursor-based index
replay or live swap. An unsupported sender, missing profile or non-text
record prevents a generation. The gate does not imply parity for profile
fallbacks, voice/transcripts, media/entities, richer filter/date boundaries,
embeddings, or ranking. C has not been installed in the runtime or registered
as a public MCP tool.

B's tested boundary is the new `OpsStore` interface and
`turso_ops_smoke`: no callers in production `src/app.rs`, no bridge for
existing Telegram inbox/poll workers or ambiguous sends/lease ownership in
production outboxes. PostgreSQL remains the production writer. Keep B behind
an explicit adapter and test those contracts individually before any swap.

## Per-instance ready manifest and actual bot boot gate

Use a distinct A shadow database **and** generation parent directory for
each instance. Reuse an instance's source only after its writer is quiesced
and A's independent parity audit has passed. The preparation step does not
install PG capture, connect to PG, replay, migrate the application or change
the live database. Separate wrapper steps with explicit source authority are
required for any PG work; existing generation files are never replaced.

Build with `--features search-turso` and use:
```text
turso_shadow_prepare prepare /absolute/sources.json /absolute/ready.json
turso_shadow_prepare check /absolute/ready.json instance-a -10012345
```

Source manifest (repeat the entry for each instance, with unique existing
absolute paths; `snapshot_id` and `capture_seq` must match the audit):

```json
[
  {
    "pin": {
      "instance_id": "instance-a",
      "scope_chat_id": -10012345,
      "snapshot_id": "64 hexadecimal characters from A's audit",
      "capture_seq": 42
    },
    "audited_file": "/srv/shadows/instance-a/source.db",
    "output_parent": "/srv/shadows/instance-a/index-generations"
  }
]
```

The tool checks source identity (including inode aliases) and refuses
duplicate instance IDs or reused source/parent paths. It builds and probes a
fresh index per instance and writes a new ready manifest only when every
generation is ready. It never replaces an existing manifest. On an error
before publication, earlier unique outputs may remain but are unreferenced
and safe to remove when no process is using them. The file pins instance,
chat scope, snapshot ID and capture sequence. Store both file and manifest
as private operator-managed artifacts; the generation is not a public cache.

To opt in on the actual bot, set `ANATASE_TURSO_SHADOW_MANIFEST` to an
absolute ready path. The boot check selects the matching configured
instance and primary chat, verifies the full generation pin, and performs a
native lexical read through a **read-only** connection before starting any
Telegram work. A rejected generation stops only the explicitly opted-in
instance and does not change its PostgreSQL database or Telegram polling
state. An unavailable sibling file does not prevent the valid instance
from opening its own generation. Removing the opt-in restores the prior PG
boot path. The bot rejects `ANATASE_OPS_BACKEND=turso`: this narrow shadow
operation does not change polling, writers, user-visible results, outbox,
or PostgreSQL/MCP authority.

Reproduce the 3-instance app rehearsal with a locally cached
`localhost/nedobot-postgres-vector:17.6-pgvector0.8.7` Podman image:

```sh
export CARGO_TARGET_DIR=/absolute/path/to/anatase-build-cache
export MIGRATION_TARGET_DIR=/absolute/path/to/migration-build-cache
CARGO_TARGET_DIR="$MIGRATION_TARGET_DIR" cargo +stable build --offline --locked --manifest-path tools/turso-migration/Cargo.toml
cargo +stable build --offline --locked --features search-turso,turso-ops --bin tg_ai_bot_teloxide --bin migrate --bin turso_shadow_prepare
python3 scripts/check-turso-shadow-manifest.py
```

This starts a newly allocated cluster with three newly migrated PostgreSQL
databases. Each chat, message and user ID is the same across all three;
payload text is deliberately different. The fixture verifies per-instance
archives from the normal Telegram polling and PG archive workers with the
shadow boot check enabled. Negative controls cover repeated source inodes,
swapped instance generations, a stale pin, a wrong scope, a missing sibling,
and stopping an incorrectly configured bot before the first Telegram call.

## Optional offline Gemma2 generation

The normal `turso_shadow_prepare` manifest remains lexical-only. For the
independent vector acceptance lane use the explicit
`projection::build_gemma2_shadow_generation(..., expected_model)` entry
point with an audited A shadow that includes
`telegram_message_embeddings_gemma2`. The output is physically limited
to the requested chat and records `offline_gemma2_model`. A ready model
mismatch or invalid vector refuses the generation; a missing or pending
vector stays lexical-only. The ordinary runtime boot manifest does not
activate or serve this generation, and no data leaves the local fixture.

`scripts/check-turso-gemma2-projection.sh` (same cache variables and same
PG17.6/pgvector image as the three-instance rehearsal) verifies the real
PostgreSQL pgvector → A CLI → Turso C projection. It checks all 512 f32 bits
including signed zero, present/pending semantics, model and scope rejection,
and native exact cosine distance. This does not migrate native PostgreSQL
ANN indexes, provide ANN in Turso, prove search-ranking parity, or switch
the application's database or query routing.
