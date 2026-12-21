# Turso stream C handoff — search read-model + MCP boundary

Branch `spike/turso-stream-c-search` @ `e6809e3b…` on base
`1afac607…` (stable Telorite 0.21.0 port tip). Local only:
no push, no deploy, no live bot, synthetic data only.
PostgreSQL baseline and capture/write path untouched;
module is behind feature `search-turso` (off by default).

## What landed

- `src/features/search_turso/mod.rs`: Turso-backed index
  (docs + meta watermark; FTS5 attempt with explicit
  Rust token-scan fallback), `index_batch` (bounded
  batches, source_seq-guarded upserts, tombstones,
  monotonic watermark, idempotent re-index),
  `search_messages` mirroring
  `ChatReadApi::search_messages` DTOs/scope-at-construction,
  RRF fusion (k=60, logical-key tie-break) for Hybrid,
  MCP handler `handle_mcp_search` (boundary only — see below).
- `Cargo.toml`: `search-turso = ["dep:turso"]`,
  `turso = "=0.9.0-pre.10"` (see Engine reality).
- `src/features/mod.rs`: one cfg-gated line.

## Engine reality (verified, not assumed)

- turso **0.8.4 does not compile** on this toolchain
  (FTS directory allocator type error in turso_core).
- turso **0.9.0-pre.10** (pre-release, exact-pinned)
  compiles and runs; its FTS5 `CREATE VIRTUAL TABLE`
  currently fails in this build, so `lexical_mode` is
  `FallbackScan` (observable pub field; open() warns).
  The fallback path is the tested lexical implementation;
  FTS5 code path exists but is **not claimed working**
  until the engine build supports it.
- Russian folding: fallback fold maps `ё|Ё → е` +
  lowercase; verified empirically (ёлка doc matches елка
  query). No stemming in fallback (token equality);
  PG `russian` tsvector stems — ranking parity with PG
  is therefore *not* claimed beyond the synthetic
  golden corpus in tests.

## Contracts honoured

- Logical identity `(chat_id, message_id)` as
  `"{chat_id}:{message_id}"` key; `source_id` output
  keeps the existing `"chat:{message_id}"` format.
- Scope fixed at construction (discussion chat);
  cross-chat documents never returned (tested);
  ingestion may contain other chats in the same file —
  the file is the boundary, documented in module docs.
- Tombstones: deleted docs absent from every path
  (FTS join, fallback, vector, literal); stale
  (lower-seq) writes cannot poison docs or FTS
  (rows-affected guard) nor regress the watermark
  (monotonic SQL); equal-seq is last-writer-wins.
- Unsupported request filters (media/forward flags)
  fail closed with an error naming the field instead of
  being silently ignored; WholeWord/FullText/AnyTerms
  semantics differ from PG's weighted blend — documented
  divergence, ranking is RRF by design here.
- Backpressure: `index_batch(max_batch)` applies at most
  max_batch docs and returns `remaining`; re-running the
  same batch is a no-op state-wise (watermark + results
  identical, tested). Batches are not transactional:
  mid-batch failure leaves earlier docs applied;
  retry converges (idempotent upserts + monotonic
  watermark) — stated boundary, not hidden.

## MCP wiring (integrator step, deliberately not done here)

`handle_mcp_search(&model, query, embedding, limit, offset)`
is tested directly. Registration in the shared MCP
server (`src/mcp/server.rs` `#[tool]` + `ChatTools` field
+ `CHAT_TOOL_NAMES` entry per the three-layer pattern)
was left untouched to avoid colliding with parallel
streams editing shared files; the handler signature is
the contract for that wiring.

## Verification (this branch)

```
cargo test --offline --features search-turso --lib search_turso   # 10 passed
cargo test --offline --features search-turso --lib                # 957 passed (947 baseline + 10 module tests)
cargo check --offline --locked --all-targets                      # PASS (default features unaffected)
```

Independent review (subagent): scope/ACL return paths,
source_id format, MCP no-widening, feature wiring — PASS;
its confirmed defects (FTS stale guard, Literal keys,
watermark monotonicity, ignored filters) were fixed and
regression-tested before commit.

## Next joints for other streams

- Stream A/B (storage/write path): Turso file format and
  `IndexDoc.source_seq` contract are the handoff surface;
  capture-side changes should feed `index_batch` only.
- Switching the engine to stable turso when FTS5 works:
  flip the pin, `lexical_mode` should report `Fts5`;
  fallback tests must then be re-run in FTS mode.
- MCP registration (above) + AuthenticatedSubject wiring
  in `mcp/tools/mod.rs` decide() call.
