create table if not exists rule_revisions (
                bot_id integer not null, chat_id integer not null, revision_id integer not null,
                content_hash text not null, snapshot_json text not null check(json_valid(snapshot_json)),
                accepted_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                is_pinned integer not null default 0, is_active integer not null default 0,
                primary key (bot_id, chat_id, revision_id));
create unique index if not exists rule_active on rule_revisions(bot_id,chat_id) where is_active=1;
create table if not exists rule_scope_state (
                bot_id integer not null, chat_id integer not null, rule_id text not null,
                state_key text not null, value_json text check(value_json is null or json_valid(value_json)), version integer not null default 1,
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, rule_id, state_key));
create table if not exists rule_event_progress (
                bot_id integer not null, chat_id integer not null, event_id text not null,
                revision_id integer not null, stopped_by_rule_id text,
                status text not null check (status in ('running','completed','halted')),
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, event_id));
create table if not exists rule_event_dedup (
                bot_id integer not null, chat_id integer not null, event_id text not null,
                rule_id text not null, revision_id integer not null, outcome text not null,
                committed_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, event_id, rule_id));
create table if not exists rule_rewards (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                rule_id text not null, user_id text not null, delta integer not null,
                business_key text not null, reason text not null, compensates_id integer references rule_rewards(id),
                created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                unique (bot_id, chat_id, business_key));
create table if not exists rule_timers (
                bot_id integer not null, chat_id integer not null, rule_id text not null,
                job_key text not null, generation integer not null default 1,
                rule_revision integer not null, due_at integer not null, payload_json text not null check(json_valid(payload_json)),
                status text not null check (status in ('pending','fired','cancelled')),
                updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                primary key (bot_id, chat_id, rule_id, job_key));
create table if not exists rule_outbox (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                rule_id text not null, revision_id integer not null, event_id text not null,
                action_index integer not null, idempotency_key text not null,
                effect_kind text not null, payload_json text not null check(json_valid(payload_json)),
                timer_job_key text, timer_generation integer,
                status text not null default 'pending'
                    check (status in ('pending','sent','rejected','unknown','cancelled','retry_wait')),
                attempts integer not null default 0, next_attempt_at integer not null default 0,
                last_error_kind text,
                created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')), updated_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')),
                unique (bot_id, chat_id, idempotency_key));
create table if not exists rule_reaction_events(bot_id integer not null,chat_id integer not null,event_id text not null,primary key(bot_id,chat_id,event_id));
create table if not exists rule_message_likes (
                bot_id integer not null, chat_id integer not null, message_id integer not null,
                user_id text not null, created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')), primary key (bot_id, chat_id, message_id, user_id));
create table if not exists rule_flood_events (
                bot_id integer not null, chat_id integer not null, user_id text not null,
                message_id integer not null, occurred_at integer not null,
                primary key (bot_id, chat_id, message_id));
create index if not exists rule_window on rule_flood_events(bot_id,chat_id,user_id,occurred_at);
create table if not exists rule_first_text_claims (
                bot_id integer not null, chat_id integer not null, user_id text not null,
                message_id integer not null, claimed_at integer not null,
                primary key (bot_id, chat_id, user_id));
create table if not exists rule_audit_log (
                id integer primary key autoincrement, bot_id integer not null, chat_id integer not null,
                event_id text not null, rule_id text not null, revision_id integer not null,
                outcome text not null, reason text, trace_json text not null check(json_valid(trace_json)),
                fuel_used integer, duration_us integer, created_at text not null default (strftime('%Y-%m-%d %H:%M:%f+00:00','now')));
create index if not exists rule_outbox_event on rule_outbox(bot_id,chat_id,event_id,id);
create index if not exists rule_audit_event on rule_audit_log(bot_id,chat_id,event_id,id);
create index if not exists rule_due on rule_timers(bot_id,chat_id,status,due_at);
create index if not exists rule_outbox_due on rule_outbox(status,next_attempt_at,id);
