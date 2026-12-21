# PR 12 regression review

The comparison uses main at f8bf10f9d264c70589cedfefd5726c15bec9cda4 and the original proposal at f1043710590746a0168dc72e84fb3edc5010cd50. PostgreSQL remains the production store. RMCP's accepted 400 response is intentional.

| Regression or risk | Change | Evidence |
|---|---|---|
| User-stat aliases bypassed archival | Shared delivery boundary with scoped writer and authenticated identity | Real dispatch against a local Bot API fixture and PostgreSQL covers Rich, HTML, rejected Rich followed by HTML and an ephemeral response without an ephemeral ID |
| Each ranking page waited for storage | Drain concurrently even on later rejection | Hold the only pool connection until all sends finish. Check duplicate ID, newer edit, stale original, date_time entity and earlier pages |
| Storage failure could affect delivery | Retry only storage | Closed pool test checks the exact send count and original transport error |
| Manual reruns bypassed bot identity setup | Verify getMe in both operator jobs | Delivery inventory and identity mismatch tests |
| Command crate only forwarded operations | Move grammar, target precedence and dispatch into commands. Distinguish SQL failure from unknown thread | Cargo graph, source and wiring mutations, compile-fail tests and a closed-pool diagnostic test |
| Undo fetched every restriction fact | Two grouped reads after the row lock with early exits. The fork decides the transition | Concurrent warning undo, replay, competing restriction and measured comparison below |
| Full in-memory snapshot and textual vector conversion | External merge, binary vector binds and ordered field reconciliation | Reopen with rebuilt spool, changed digest, altered embedding, textual vector32 oracle and independent sorted map |
| Last 64 messages truncated the author window | Author expiration index, stable watermark, versioned restore | 5000-author burst, exact boundary, late replay and generated full-history comparisons |
| Disabled reports queried feature tables and rendered false zeros | Gate comment and moderation reads. Nullable observations preserve numeric zero | Incompatible temporary tables cause enabled queries to fail while disabled reports succeed |
| Dates lost absolute time or were escaped | Teloxide time tokens for first/last message, observation and restriction expiry | Cross-renderer assertions and stored Telegram entity round trip |
| Random dense fixtures collided and service event fixtures drifted | Allocate IDs without replacement within a process. Include GiftUpgradeSent and complete UniqueGift | CI PostgreSQL selection, including the 501-row case and privacy inventory |

## Delivery coverage

| Path | Final confirmation |
|---|---|
| Chat, ranking and user statistics, service and moderation replies, greetings, utilities and explicit entities | service_messages delivery wrapper. Rich, HTML and plain fallbacks share a single confirmation |
| Ask success, failure and document fallback | Terminal drafter finish or document delivery. Reply metadata travels with the acknowledgement |
| Automatic comments, including retries | Claimed job and HTML reply port |
| Voice | Final text edit, Rich or HTML reply, preview replacement and document port. Initial progress is excluded |
| Ping | Final edit or usage reply. Drafter updates are excluded. Dedicated bounded best-effort archive lane never holds up the next same-chat health command; full/closed queue and timed-out storage are reported |
| Spam review | New card, edit and plain fallback. Chat and bot identity checks still apply |
| Report callbacks | Confirmed text and keyboard edits pass through the same filter. Direct admin notifications are private. Callback acknowledgements have no Message |
| Captcha, private and ephemeral | No public writes. Check both the requested audience and response metadata |
| Standalone development smoke command | Explicitly outside the running application and its database |

Run scripts/check_delivery.py, scripts/check_engine.py and scripts/check_presentation.py with Python 3. Source checks detect known direct bypasses but cannot classify every possible macro. Mock payloads do not establish live Telegram client rendering. Ordinary delivery uses a joined 32-slot queue. Health replies alone enter a separate 32-slot supervised queue without waiting; each write has a two-second total budget and shutdown drains within the supervisor bound. Process death before commit still requires reconciliation. Same-second edits have Telegram timestamp granularity.

## Undo benchmark

Run python3 scripts/bench_undo.py with TEST_DATABASE_URL set to a fresh migrated disposable PostgreSQL 16 database with pg_stat_statements loaded and installed. The script compiles both implementations in a temporary copy against the same dependencies. It alternates 10 warmups and 100 measured warnings per implementation. The query count includes BEGIN and COMMIT. The client interval from advisory-lock acknowledgement through commit acknowledgement approximates lock hold time. Use an otherwise idle database.

| Operation | SQL commands | Median µs | p95 µs |
|---|---:|---:|---:|
| Base warning undo | 9 | 4714 | 5337 |
| Candidate warning undo | 8 | 4731 | 5656 |
| Base replay | 7 | 4486 | 5053 |
| Candidate replay | 6 | 4454 | 4996 |

There is one fewer command per case. The first-undo p95 increased in this sample. No timing improvement is established. Other branches have functional coverage only.

## Turso scale (historical inline baseline)

See [integration measurements](../testing/turso/results/README.md) for the paired runs. The following numbers use the previous pin 0a340583.

[Reproduction](../testing/turso/README.md) uses the pinned native fork, release mode, sorted synthetic Russian text, 2,260,000 rows, batch 4096 and one reader. Spooling took 0.364 s with peak RSS 23,316 KiB at that point. Total import including spool and reconciliation took 8922.094 s (253.3 rows/s). Peak process RSS reached 361,252 KiB, up from 77,712 KiB at 524,288 rows and 86,536 KiB at 1,048,576 rows. The archive directory occupied 476,993,512 bytes excluding temporary runs. A bounded source does not imply constant total engine RSS.

| Mode | First µs | Warm p50 µs | p95 µs | p99 µs |
|---|---:|---:|---:|---:|
| Literal | 560686 | 494639 | 517612 | 531473 |
| FTS | 39028 | 36930 | 37970 | 39141 |

Each mode checked IDs on the first and 30 subsequent reads. No cache flush. The scale run excluded embeddings. Vector correctness is tested on small fixtures. Neither retrieval parity nor production readiness follows from these numbers.

## Shadow evaluation

Run cargo test --locked --lib engine::activity -- --nocapture. The synthetic stream trains on four weeks and evaluates the following two weeks before updating each estimate. The gap score covers 2694 arrivals. The residual wait score covers 17466 minute ticks without an arrival, including overnight, weekend and outage periods.

| Predictor | Gap MAE s | Residual wait MAE s |
|---|---:|---:|
| Shadow model | 138.98 | 1136.18 |
| Nonseasonal EMA | 201.39 | 1309.11 |
| Rolling median of 31 | 154.61 | 1302.58 |
| Historical hour of week | 141.76 | 1008.62 |

Historical profiles performed better during silence. The model stays disconnected from scheduling. The 40-minute minimum silence deadline is an experimental cooldown, separate from the one-second observation floor. Stable event timestamps are required. The model ignores late events behind its watermark and rejects forecasts before the latest accepted event, including bot events. Version 1 snapshots lack complete author history and require replay.

## Validation

Use the repository CI workflow for the feature matrix and fuzz seeds. With a migrated disposable TEST_DATABASE_URL run the following in addition to the workspace tests.

    cargo test --locked --lib telegram::archive::tests:: -- --ignored --test-threads=1
    cargo test --locked --test manual_moderation -- --ignored
    cargo test --locked --test postgres_migrations -- --ignored
    cargo test --locked -p anatase-commands --all-features
    sh scripts/test_feature_matrix.sh
    (cd testing/turso && cargo +stable test --release --locked --all-targets)

## Second review against 120f3cc

| Finding | Current behavior | Verification |
|---|---|---|
| 1. Stalled archive | The writer shares two seconds of DB time across all messages and retries in a scope. Each unsaved confirmation logs chat and message IDs. | A TCP listener stalls the PostgreSQL handshake across 40 confirmations. The commit fence fails within a single budget. |
| 2. Completion race | First comment waits for storage acknowledgement before finalizing. Failure enters delivery_unknown. Ask records delivered_archive_failed. Neither outcome retries Telegram. | Delivery checker mutates the fence. Archive tests cover failed writes and ordered commits. |
| 3. Spam review | Temporary cards bypass public history. After confirmed deletion the callback marks any existing row deleted. | Inventory checks send, edit and delete sites, audience propagation and the callback tombstone. |
| 4. Returns | As requested in issue 4, count people returning at least once on days 1 through N. Only include cohorts with first day + N strictly before today. | For 2 of 2 and 10 of 100 the pooled result is 12/102. The former mean of exact-day rates would be 55% if all returns fell on day N. These series cannot be spliced. |
| 5. Thread lookup | A failed lookup answers /forget with the safe no-change message. | A closed SQLx pool exercises the conversation handler. |
| 6. Diagnostics | Each failure replaces the invocation cause. Log SQLSTATE and available table, column and constraint identifiers. Raw server details may contain user data and stay private. | Two different errors on one invocation and a safe public error. |
| 7. Lock duration | Commit metadata separately with a two-second lock timeout. Build the identity index concurrently. Replay history afterwards, retaining previous text. | Disposable PostgreSQL, legacy closed key and repeated replay. The full scans still cost I/O. |
| 8. Rollback | Fresh installs keep poll migrations in a separate ledger. Validate the original SQLx checksum on preview installs. | Exercise both paths below. |
| 9. Early poll events | Serialize by poll identity or chat and parent ID. Stage unmatched events in a private inbox and consume in the parent transaction. Retry storage twice. | Deliver close, answer, duplicate and option before the parent. Reconnect and verify the snapshot, private answer and empty inbox. |
| 10. Missing grant | Grant the view during late role bootstrap. If hydration fails, log it and return the underlying messages. | Read under nedobot_mcp_ro before, during and after a SELECT revocation on the disposable database. |

Run the PostgreSQL job from .github/workflows/ci.yml on disposable databases.
For the migration compatibility check build the migrate binary with
`cargo build --locked --bin migrate` at each revision in separate target
directories. Run current, f8bf10f and current on one empty database, then
120f3cc and current on another. Never remove SQLx history. The old guard
still rejects databases which already ran the preview migration.
The current migration runner checks the actual index on every start.

## Third review against f13b8975

| Risk | Change and regression test |
|---|---|
| Invalid or missing identity index after a successful ledger entry | Concurrently reindex an invalid index or recreate a missing one. In disposable_poll_index_recovers_after_interrupted_concurrent_build a writer and a statement timeout interrupt the real build. Check the invalid state, then run two migrators concurrently and verify another restart. Blocking advisory waits can hold back concurrent index creation, so the second migrator polls outside a transaction. |
| Malformed inbox data | Replay each event inside a savepoint. Keep bad rows private with rejected_at until expiry. Retry transient storage failures with the parent. Verify that a bad payload does not prevent a later valid answer or close. |
| Forward before original and mixed versions | Forwarded, spam and deleted copies cannot consume an update. A supervised worker checks eligible parents each minute, drains missed events and removes up to 128 expired entries per pass. The test reconnects and simulates a writer that omitted replay. |
| Optional MCP fields | Explicit grants cover the options and status views. Test revoking the status or Rich view separately. Message reads still work. Explicit Rich-only requests report their own failure. |
| Incoming edits | Persist the revision, edit history and derived changes under one row lock. Replay concurrent stale and duplicate edits followed by the original. Check the final text, URL evidence and one history row. Missing edit time is rejected. Incoming edits with equal timestamps keep the first accepted version. |
| Expired moderation operation | A new batch checks for expired operations in the same chat and invokes existing recovery in a separate transaction. The test checks the action, operation and single audit event. Actual Telegram outcome remains unknown until reconciled. |
| Archive and jobs | Count unsaved confirmations in worker health. Check visibility through a new query after a successful commit fence. Voice waits for commit before success. Bound recording an uncertain delivery for comments and voice. |
| Failed card deletion | A second authorized callback can delete the matching decided card. The fake Telegram endpoint rejects the first deletion. Check the unchanged decision and absence of a tombstone until the second attempt succeeds. |
| Time and populations | Use the same 60 reporting days for cohort admission regardless of report period. Show period authors and current members as separate counts. Empty top words display zero. |
| User-facing failures | A failed /forget mutation reports an unconfirmed outcome. ANATASE_EXPECTED_BOT_ID optionally pins both the main process and operator jobs. |

### Rollback to the preview

Direct startup of 120f3cc on the split schema would reapply its DDL.
Use [prepare-preview-rollback.sh](../scripts/prepare-preview-rollback.sh)
offline with PostgreSQL client tools on the same cluster. Build both migrate
binaries separately. Set PGHOST, PGPORT, PGUSER and PGDATABASE for the source.
Use the normal PostgreSQL authentication environment. Stop writers and keep
both applications disconnected from the destination until verified.

```sh
PREVIEW_MIGRATE=/path/to/120f3cc/migrate CURRENT_MIGRATE=/path/to/current/migrate \
  scripts/prepare-preview-rollback.sh unused_preview_database
```

The script creates an empty database, applies preview and current migrations
in that order, copies application data including instance scope, and reruns the
preview migrator. It leaves the source and both SQLx histories intact. It
requires free space for another database and a role allowed to create it.
Foreign keys and provisioning checks remain enforced. If restoration fails,
do not cut over. Inspect the error and retry with a new destination. Verify
scope, grants and data before any manual connection switch. The preview
does not process the new inbox. This path was exercised on synthetic data.

The archive queue is process-local. A crash before commit or a database outage
lasting beyond the retries can lose events. Telegram offsets and SQL commits
are independent. Inbox entries expire for replay after 24 hours. Historical
spam cards already exposed by a preview deployment need separate review.

## Fourth review against 75979344

| Finding | Fix |
|---|---|
| First-comment `delivery_unknown` recording unbounded on DB stall | Both delivery-unknown paths share the two-second budget; expiry falls back to the sending lease sweep. |
| Transient poll replay error rolled back the parent message | Transient storage failures (connection, deadlock, serialization, timeout, pool) now defer the remaining inbox to the maintainer instead of aborting the parent transaction; deterministic payload errors still quarantine per event. |
| Edits without `edit_date` were dropped entirely | Accepted via the non-revision path again (the upsert still refuses stale overwrites); the missing timestamp is logged. Edit-before-original backfills the single missing history transition once; duplicate transitions are deduplicated under the row lock. |
| Voice retry budget burned by claims, DB errors mislabeled as stage failures | Separate `failure_count` (migration `20261213170000`) drives the retry ordinal; phase/result DB errors map to a storage outcome that leaves the job claimed for reclaim. Media and post-image downloads are time-bounded. |
| Ask heartbeat cancelled generation on one transient renew error; memory purge on the read path | Renew retries across ticks (lease outlives several failures); `load_recent` no longer purges (the hourly worker owns cleanup, selection already filters expiry). |
| Senderless messages leaked through context/thread/media; deleted/spam replies leaked through interactions | Same public-sender predicate as search/recent in message context, reply thread, interactions' replied join and both media paths; context window binds use bigint (no i32 edge overflow). Reply threads report `truncated`. |
| Ingest error swallowed after the first failure | Ingest retries three times with backoff, then returns an error instead of silently consuming the update. |
| Health lane polluted the outgoing-archive counter; PollInbox never reported health | Health records report only through HealthArchive; the poll maintainer reports its outcome/duration per pass. |
| Spam-review tombstone unreachable after delete-ok/tombstone-fail | A retry treats Telegram's `message to delete not found` as deleted and still writes the tombstone; a failed callback acknowledgement no longer reclassifies a completed decision. |
| Expired-operation recovery failure blocked all new moderation batches | Recovery is best-effort per batch (logged), while the prepare-time processing guard still protects the stuck target itself. |
| Expected-bot-id mismatch had no diagnostics; migrator lock wait was silent | Both IDs are logged on mismatch (never the token); the migrator logs while waiting for a concurrent migrator. |
| Duplicated fork logic | Returns now delegate to `teloxide_statistics::engagement::cumulative_returns` from the pinned fork; undo execution runs through the fork's `execute_undo_claimed` with `PgUndoStore`/`UndoTelegram` adapters. Observed-at rendering uses the configured render timezone instead of a hardcoded Moscow context. |

| Ask alias collisions and lease TOCTOU | Continuation prompts spell out the alias -> URL mapping (author URLs share the source_N pool) and state that memory-turn aliases are per-turn; a heartbeat failure after the pre-delivery fence no longer cancels the in-flight send. Malformed observed URLs are filtered at collection instead of sinking rendering. |
| Retrieval and flood shadow blind spots | Lexical candidates now order by `lexical_score` (not just freshness), literal variants are deduplicated, and an embedding outage degrades shadow retrieval to lexical-only instead of aborting it. The embedding retry policy gained a long tail so a multi-minute provider outage no longer buries messages permanently. Flood projection truncates tokens to the core bounds and enforces the total window budget, newest first. |

Remaining limitations: enrichments still load poll/Rich projections in
separate queries, so a concurrent edit between them can mix revisions in
one response. Direct startup of the preview binary on the split schema
still requires the scripted transfer above, and that script needs
`pg_dump`/`psql` of a major version not newer than the server.

## Fifth review against 2cfe9d7

| Finding | Fix |
|---|---|
| Voice failure edit ran after the terminal transition | Failure path now edits first, fenced by the archive commit, and only then records the retry/terminal transition (bounded). |
| Poll replay quarantined lock timeouts (55P03 missing) and rollback errors masked the cause | Three-class taxonomy: Transient (incl. 55P03) and InfrastructureUnknown defer to the maintainer without quarantine; InvalidPayload (22/23, serde) quarantines one event. Savepoint rollback failure is diagnosed separately and also defers. |
| Corrupt poll inbox target could abort the maintainer (`::integer` overflow) | Option targets are range-guarded by length in the keys CTE before any cast; message ids compare as bigint. Regression test inserts out-of-range targets and expects a clean pass. |
| `thread.truncated` missed descendants beyond the depth cap | Truncation is computed in the same statement as the rows (outside-thread relatives plus a pre-LIMIT window count), covering depth, width, ancestor and row caps with no second-query race. Regression test covers the depth-cut chain and a complete sub-chain. |
| Unknown spam-review decision tokens ran the authorization path with an empty decision | Unknown tokens classify as unsupported callbacks directly. |

## Sixth review (operator binaries, privacy, memory/enrichment)

| Finding | Fix |
|---|---|
| Operator binaries ignored `ENV_FILE` (wrong `.env` / wrong database risk) | Shared `app::load_env_file()` honouring `ENV_FILE` is used by all binaries; an explicit file that fails to load is fatal, as in the main process. |
| `dev_bot_smoke_send` targeted the production discussion chat from the example profile | The target chat is now a required explicit `--chat-id`. |
| `apply_review_labels` wrote destructively by default with arbitrary ids | Writes require `--confirm-write`; chat must be configured and the operator must be owner/reviewer, validated even for dry runs. `import_telegram_export` requires `--allow-chat-mismatch` for a chat id differing from the export root, and rebuild preserves `is_admin` when no member snapshot exists. |
| Config accepted NaN half-lives, zero token budgets, non-finite temperatures and min-score | Startup validation rejects non-finite/non-positive values where they are meaningless; `validate_instance_config` also checks `TELOXIDE_TOKEN`/`DATABASE_URL` presence and proxy construction. Probe/smoke binaries use the configured ask route. |
| Audit redaction leaked bare invite tokens, domains, e-mails and `tg://` links | `redact_urls` covers any scheme, e-mail shapes, bare hosts and host/path tokens; notes PII filter joins digit groups across separators (phones/cards). |
| `/qr` published decoded payloads publicly | QR command replies are always ephemeral in groups. |
| Report resolution and corpus label were not atomic; delivery marks had no lease fence; `record_not_spam` left stale public counters | Resolution + label commit in one transaction; delivery marks fence on `attempt_count`; not-spam recomputes public counters from remaining marks. |
| Stale member/personal-channel snapshots fed risk scoring and moderator trust | Snapshot joins and trusted/admin checks require observed within 30 days; stale personal-channel fields are dropped from features. |
| Captcha card could be resent after a lost record response | Recording the sent card retries locally (bounded) and enforces the state fence. |
| Fork `strip_links` panics on expanding-lowercase characters (poisoned generations); identity homoglyph map missed k/t/h/i/j/s/I/J/S | Anatase-side stabilized `strip_links_safe` at both call sites (with regression test); identity normalization extends the fork map with the missing confusables. |
| Embedding failure discarded paid memory generations; truncated chat completions accepted as final | Validated summaries are persisted and embedding retried alone; `chat()` rejects max-tokens stop reasons like `generate()`. avatar temp files are unique per download; flood shadow skips undeserializable rows instead of losing the window. (A deferral of audit materialization while a profile refresh is still pending was tried here and reverted: the reconciler cannot trigger a refresh, so one-shot users' durable intents burned all attempts and were lost instead of producing a degraded audit. Gating materialization on an actual refresh needs the reconciler to enqueue refresh jobs first — separate follow-up.) |
