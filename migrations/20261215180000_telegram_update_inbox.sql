-- Durable ingress for Telegram updates: every message/reaction/
-- chat-member update is recorded under (bot_id, update_id) BEFORE
-- handler processing, but only for chats the instance manages (the
-- gate runs after the managed-chat checks). Telegram's polling
-- offset advances when an update is yielded, not when its handler
-- succeeds, so without this table a crash between yield and DB
-- commit loses the update forever. Rows start 'pending', become
-- 'done' only after handler success, and are replayed at startup in
-- update_id order; rows that keep failing are dead-lettered to
-- 'dead' after 10 attempts. Redelivery of an already-done update is
-- a no-op: DB effects are exactly-once for the covered kinds
-- (idempotent upserts; chat-member event inserts are
-- existence-guarded below). External sends inside handlers
-- (ask/voice/comment/greeting) are at-least-once in the window
-- between sending and mark-done. If PostgreSQL itself is down when
-- the update arrives, recording fails and the update can still be
-- lost: durable ingress covers crash-after-record, not
-- DB-unavailable-at-record. Poll updates already have their own
-- durable inbox; callback queries and bot-membership changes are
-- not covered here.
create table if not exists public.telegram_update_inbox (
    bot_id bigint not null,
    update_id bigint not null,
    kind text not null
        check (kind in ('message', 'edited_message', 'message_reaction',
                        'message_reaction_count', 'chat_member')),
    payload jsonb not null,
    status text not null default 'pending'
        check (status in ('pending', 'done', 'dead')),
    attempts integer not null default 0,
    last_error text,
    received_at timestamptz not null default now(),
    processed_at timestamptz,
    primary key (bot_id, update_id)
);
create index if not exists telegram_update_inbox_pending_idx
    on public.telegram_update_inbox (bot_id, update_id)
    where status = 'pending';

-- Lookup support for the chat-member event existence guard in
-- save_chat_member_event (replay reprocessing must not duplicate
-- event rows). Non-unique on purpose: pre-existing duplicate rows
-- in production must not fail this migration; the guard in code
-- prevents new duplicates.
create index if not exists telegram_chat_member_events_dedup_idx
    on public.telegram_chat_member_events (chat_id, telegram_user_id, event_at);
