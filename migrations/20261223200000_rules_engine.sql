-- Additive schema for the declarative/scripted rules engine (feature `rules`).
-- Production backend in Anatase is PostgreSQL; switching to Turso remains
-- a separate governance decision (#196).
--
-- Scope isolation: every table keys by (bot_id, chat_id, ...).
-- Before attempting an external send, the worker fences its attempt as
-- 'unknown' and never blindly retried.

create table if not exists public.rule_revisions (
    bot_id bigint not null,
    chat_id bigint not null,
    revision_id bigint not null,
    content_hash text not null,
    snapshot_json jsonb not null,
    accepted_at timestamptz not null default now(),
    is_pinned boolean not null default false,
    is_active boolean not null default false,
    primary key (bot_id, chat_id, revision_id)
);
create unique index if not exists rule_revisions_active_idx
    on public.rule_revisions (bot_id, chat_id)
    where is_active;

create table if not exists public.rule_scope_state (
    bot_id bigint not null,
    chat_id bigint not null,
    rule_id text not null,
    state_key text not null,
    value_json jsonb,
    version bigint not null default 1,
    updated_at timestamptz not null default now(),
    primary key (bot_id, chat_id, rule_id, state_key)
);

-- Event-level progress: tracks pinned revision and stop-after-commit so a
-- redelivered event never re-opens subsequent rules after a completed stop.
create table if not exists public.rule_event_progress (
    bot_id bigint not null,
    chat_id bigint not null,
    event_id text not null,
    revision_id bigint not null,
    stopped_by_rule_id text,
    status text not null check (status in ('running', 'completed', 'halted')),
    updated_at timestamptz not null default now(),
    primary key (bot_id, chat_id, event_id)
);

-- Per-rule delivery dedup keyed by (bot_id, chat_id, event_id, rule_id).
create table if not exists public.rule_event_dedup (
    bot_id bigint not null,
    chat_id bigint not null,
    event_id text not null,
    rule_id text not null,
    revision_id bigint not null,
    outcome text not null,
    committed_at timestamptz not null default now(),
    primary key (bot_id, chat_id, event_id, rule_id)
);

-- Append-only reward ledger with business uniqueness keys and explicit
-- compensating entries (negative delta, references original entry).
create table if not exists public.rule_rewards (
    id bigserial primary key,
    bot_id bigint not null,
    chat_id bigint not null,
    rule_id text not null,
    user_id text not null,
    delta bigint not null,
    business_key text not null,
    reason text not null,
    compensates_id bigint references public.rule_rewards (id),
    created_at timestamptz not null default now(),
    unique (bot_id, chat_id, business_key)
);
create index if not exists rule_rewards_user_idx
    on public.rule_rewards (bot_id, chat_id, user_id);

-- Named delayed timers with generation fencing for cancellation/restart.
create table if not exists public.rule_timers (
    bot_id bigint not null,
    chat_id bigint not null,
    rule_id text not null,
    job_key text not null,
    generation bigint not null default 1,
    rule_revision bigint not null,
    due_at bigint not null,
    payload_json jsonb not null,
    status text not null check (status in ('pending', 'fired', 'cancelled')),
    updated_at timestamptz not null default now(),
    primary key (bot_id, chat_id, rule_id, job_key)
);
create index if not exists rule_timers_due_idx
    on public.rule_timers (due_at)
    where status = 'pending';

-- Fenced outbox for external Telegram effects.
create table if not exists public.rule_outbox (
    id bigserial primary key,
    bot_id bigint not null,
    chat_id bigint not null,
    rule_id text not null,
    revision_id bigint not null,
    event_id text not null,
    action_index integer not null,
    idempotency_key text not null,
    effect_kind text not null,
    payload_json jsonb not null,
    timer_job_key text,
    timer_generation bigint,
    status text not null default 'pending'
        check (status in ('pending', 'sent', 'rejected', 'unknown', 'cancelled', 'retry_wait')),
    attempts integer not null default 0,
    next_attempt_at bigint not null default 0,
    last_error_kind text,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (bot_id, chat_id, idempotency_key)
);
create index if not exists rule_outbox_pending_idx
    on public.rule_outbox (next_attempt_at, id)
    where status in ('pending', 'retry_wait');
create index if not exists rule_outbox_event_idx
    on public.rule_outbox (bot_id, chat_id, event_id, id);

-- Authoritative per-reaction-actor set for unique-liker rewards (T10).
create table if not exists public.rule_message_likes (
    bot_id bigint not null,
    chat_id bigint not null,
    message_id bigint not null,
    user_id text not null,
    created_at timestamptz not null default now(),
    primary key (bot_id, chat_id, message_id, user_id)
);

-- Authoritative message event log for exact 24h flood window (T10).
-- Keyed by (bot_id, chat_id, message_id) so edits and duplicates never
-- double-count a message.
create table if not exists public.rule_flood_events (
    bot_id bigint not null,
    chat_id bigint not null,
    user_id text not null,
    message_id bigint not null,
    occurred_at bigint not null,
    primary key (bot_id, chat_id, message_id)
);
create index if not exists rule_flood_events_window_idx
    on public.rule_flood_events (bot_id, chat_id, user_id, occurred_at);

-- First observable non-empty text claim per (bot, chat, user) (T10).
create table if not exists public.rule_first_text_claims (
    bot_id bigint not null,
    chat_id bigint not null,
    user_id text not null,
    message_id bigint not null,
    claimed_at bigint not null,
    primary key (bot_id, chat_id, user_id)
);

-- Append-only execution trace / audit journal (T11).
create table if not exists public.rule_audit_log (
    id bigserial primary key,
    bot_id bigint not null,
    chat_id bigint not null,
    event_id text not null,
    rule_id text not null,
    revision_id bigint not null,
    outcome text not null,
    reason text,
    trace_json jsonb not null,
    fuel_used bigint,
    duration_us bigint,
    created_at timestamptz not null default now()
);
create index if not exists rule_audit_log_lookup_idx
    on public.rule_audit_log (bot_id, chat_id, event_id);

create table if not exists public.rule_reaction_events (
    bot_id bigint not null, chat_id bigint not null, event_id text not null,
    primary key(bot_id, chat_id, event_id)
);
