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
After an interrupted concurrent build, inspect pg_index.indisvalid for
telegram_poll_identity. If invalid, rebuild it with REINDEX INDEX CONCURRENTLY
before retrying startup.

ANATASE_EXPECTED_BOT_ID optionally pins the operator job identity independently
of getMe. A full health lane counts a failure and logs the unsaved message.
The archive queue is process-local. A crash before commit or a database outage
lasting beyond the retries can lose events. Telegram offsets and SQL commits
are independent. Inbox entries expire for replay after 24 hours. Physical
cleanup runs in bounded batches on subsequent staging writes. Historical
spam cards already exposed by a preview deployment need separate review.
