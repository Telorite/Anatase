# Command and delivery inventory

The trusted Telegram adapter binds the incoming chat, sender and reply to one instance's configured pool. No command method takes an override for the chat or instance. Group statistics use the message chat and private statistics use the configured discussion. A disabled statistics capability returns before a SQL read or profile refresh. The actor is distinct from a requested subject. Authorization stays at execution even for hidden commands.

The two isolated packages are checked by `python3 scripts/check_engine.py`. A compile-fail example exercises scope substitution. The Cargo graph constrains imports and supplies no native-code sandbox. The application still hosts the concrete engine and adapters in the root package. The commands crate owns statistics grammar, target precedence, dispatch and forget outcome selection. Each invocation retains its typed error chain and logs a redacted diagnostic class, operation and SQLSTATE where available. Telegram handlers remain trusted adapters.

| Commands | Input and effects | Current boundary |
|---|---|---|
| /stats_day /stats_week /stats_month /status | Output flags, optional period for status. Scoped period facts and best-effort member count | Statistics |
| /topmsg /bottommsg /topreact | Output flags, refresh presentation profiles, ranked facts, paginated reactions | Rankings |
| /topword | One alphanumeric word up to 64 characters, output flags. Invalid input returns usage | Rankings |
| /userstats /userstatus | ID or username, otherwise reply then sender. Best-effort refresh and avatar | UserStatistics |
| /me | Explicit target wins, otherwise sender even on reply | UserStatistics |
| /forget | ask feature, enabled chat or allowlisted DM, profile and thread. Mutates scoped memory | Conversation |
| /help /ping /db /memory | Runtime visibility, optional full or probe, database check, notes | Adapter and existing services. Keep ping independent of database availability |
| /emoji_ids /emoji /qr | Reply inspection, emoji and moderation features for the latter two | Media and diagnostic paths still use Telegram |
| /format_test | auto-comment preview | Existing generation adapter |
| /transcribe | voice feature, reply and eligible audience | Existing media and provider pipeline |
| /ask /chat_note /user_note | ask feature, question or note content, user note requires reply | Provider streaming and note writes still coupled to adapter |
| /report /notspam | moderation, reply, optional reason and reviewer gate | Existing review workflow |
| /mute /ban /warn /unmute /unban /unwarn | manual-moderation, live target and authority checks, reason or duration, warning selection | Shared targets and warning executor. Other effects remain in the adapter |
| /warns /modlog /undo /channelops | manual-moderation, scoped history, undo or channel operation | Fork decides undo claims. Transactions, authorization and Telegram effects remain local |

Command parsing uses BotCommands. Addressed fallback commands require a matching primary or active username from preflight. The UserStatus variant remains separate to preserve both public names. Stats output accepts -r or --rich, -p or --plain or --poor, and -e for ephemeral delivery. Plain wins conflicts. Missing audience stops the report before execution. The current help filter is still line-based. Adopt the fork catalog after T02 has an accepted pin and compare descriptions and menu separately.

## Delivery and readers

Each update or delivery job owns a bounded queue and a concurrent writer. Only authenticated confirmations for the expected public managed chat with ingestion enabled are stored. Both sides are joined even after a later page fails. Storage alone is retried once. Exhaustion and cancellation emit identifiers for reconciliation. A process crash can lose uncommitted confirmations. See [coverage and limitations](pr12-regressions.md).

The existing in-process ChatReadApi remains responsible for public visibility, history, context, thread, media and semantic reads. MCP request validation limits batches to six queries and clamps each to five results. Single queries have a 50-result ceiling, an offset ceiling of 10000 and normalized text up to 240 scalar values. Search errors expose static classes. Provider progress, other HTTP endpoints, callbacks and public MCP still need isolated capability adapters. Do not copy Telegram authorization policy into command metadata.

## Reporting semantics

| Fact | Population and interpretation | Check or remaining caveat |
|---|---|---|
| Human messages and activity | Discussion messages with a user, excluding service, channel and known bot authors. Authors count once per reporting day | Missing profiles default to human under the existing SQL filter |
| D+1, D+7, D+30 | First eligible retained day per author. Admit authors first seen since 60 days before the period start. Count one return on any later day up to N inclusive. Include only completed horizons before the current 05:00 Moscow day | Shared PG/Turso boundary fixture and independent daily oracle. Missing earlier history can shift D0. Denominators differ |
| Links, replies and media | Human messages bearing the property, at most once per message per property | A link, reply and image may overlap |
| Reaction additions | Added identities from event updates | Do not subtract removals or add latest count snapshots |
| Reaction snapshots | Latest counts on selected comments, separate from updates in the period | Emoji valence is a heuristic |
| Bot comments | Eligible sends and direct replies. Later chat activity is descriptive, includes unrelated threads | Disabled sections skip comment queries. An incomplete interval has no estimate. An observed zero is a value |
| Membership | Present-state transitions, joins and leaves. Live member totals are best effort | A live denominator may differ from historical populations |
| Engagement, concentration, dialogue | Existing definitions retained pending independent audits | Avoid causal claims and comparisons of partial and complete windows |

The output inventory in rendering-inventory.tsv records call sites to revisit after T01. Chat returns and comment sections share composition. The observation instant stays UTC through the report DTO, with an explicit UTC fallback. Existing Rich and HTML templates, diagnostic text, user profile, modlog, health, Ask, service and export adapters still require a parity review before removal. A duration is not an absolute timestamp.

Regenerate the candidate inventory with `python3 scripts/check_presentation.py --inventory`. It includes test fixtures and timestamp decoding as review leads. This is a conservative text scan. Dynamic formatting and calls through other wrappers may be missed. The enforced prohibition applies only to the engine-api and commands source trees. Legacy adapters remain outside that gate until replacement.

## Shadow activity model

The existing first-comment pipeline responds to posts and uses its own generation, eligibility and scheduling policy. Its response is not a forecast of the next human message. The experiment has no connection to the production scheduler. Forecast the next interval in seconds and score absolute error before consuming the next event. The walk-forward comparison includes a nonseasonal EMA, a rolling median and a historical weekday/hour mean.

For each instance and chat, accept only events after the (second, event ID) watermark. The source must preserve stable event timestamps and deduplicate rewrites. A bot updates only its own marker and the watermark. Version 2 retains the latest timestamp per distinct human in (now − 3600, now] and 168 hourly estimates. A rebuilt expiration index keeps one entry per active author. The 1-second floor matches Telegram resolution and prevents a zero interval for concurrent arrivals. The upper cap is 24 hours. Update the moving average with weight 1/8. After eight gaps use the global estimate, averaged with a weekly slot after four observations there. Before then predict one hour.

Cold denotes insufficient support. Active needs at least two recent authors and elapsed time within the predicted gap. Quiet covers other learned periods before the deadline. Silent begins at three predicted intervals after the last human event, clamped to 40–400 minutes. These bounds are experimental. Read the next deadline on demand and revise it on new events. The versioned JSON snapshot is caller-managed. No polling, production writes, model-driven replies or sanctions run here.
