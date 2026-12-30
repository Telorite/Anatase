-- Additive PG projection. The original journal and aggregate snapshot source
-- remain available for migration/rollback and for the existing MCP schema.
-- This migration must be coordinated with Storage V2's exact source catalogue
-- and cannot qualify an embedded/native writer by itself.
alter table telegram_message_reactions
    add column reaction_bot_id bigint,
    add column reaction_update_id bigint,
    add constraint telegram_reaction_update_identity check (
        (reaction_bot_id is null and reaction_update_id is null)
        or (reaction_bot_id is not null and reaction_update_id is not null
            and reaction_bot_id > 0 and reaction_update_id >= 0)
    );

-- Legacy same-second A-B-A was collapsed by the payload-key dedup. Keep
-- that legacy contract for imports and untracked callers, not Bot API updates.
drop index telegram_message_reactions_unique_event_idx;
create unique index telegram_message_reactions_unique_event_idx
    on telegram_message_reactions (
        chat_id, message_id, coalesce(user_id, 0), coalesce(actor_chat_id, 0),
        event_at, new_reactions
    ) where reaction_bot_id is null;
create unique index telegram_message_reactions_update_idx
    on telegram_message_reactions (reaction_bot_id, reaction_update_id, event_at)
    where reaction_bot_id is not null;

alter table telegram_message_reaction_counts
    add column reaction_bot_id bigint,
    add column reaction_update_id bigint,
    add constraint telegram_reaction_count_update_identity check (
        (reaction_bot_id is null and reaction_update_id is null)
        or (reaction_bot_id is not null and reaction_update_id is not null
            and reaction_bot_id > 0 and reaction_update_id >= 0)
    );

-- 0 = message-total aggregate, 1 = user, 2 = chat acting as sender.
-- Keep zero snapshots/tombstones. The old snapshot table is not an
-- authority for current totals once this projection has been installed.
create table telegram_message_reaction_state (
    chat_id bigint not null,
    message_id integer not null,
    actor_kind integer not null,
    actor_id bigint not null,
    event_at timestamptz not null,
    origin integer not null,
    bot_id bigint not null,
    source_id bigint not null,
    reactions jsonb not null check (jsonb_typeof(reactions) = 'array'),
    total_count bigint not null check (total_count >= 0),
    primary key (chat_id, message_id, actor_kind, actor_id),
    check (
        (actor_kind = 0 and actor_id = 0)
        or (actor_kind in (1, 2) and actor_id <> 0 and total_count = jsonb_array_length(reactions))
    ),
    check (
        (origin = 0 and bot_id = 0 and source_id >= 0)
        or (origin = 1 and bot_id > 0 and source_id >= 0)
    )
);

-- Migration runs under SQLx's transaction. ALTER TABLE above holds the source
-- locks until projection + triggers are installed, so no gap in observation.
insert into telegram_message_reaction_state
    (chat_id, message_id, actor_kind, actor_id, event_at, origin, bot_id, source_id, reactions, total_count)
select chat_id, message_id, 0, 0, event_at, 0, 0, 0, reactions, total_count
from telegram_message_reaction_counts;

insert into telegram_message_reaction_state
    (chat_id, message_id, actor_kind, actor_id, event_at, origin, bot_id, source_id, reactions, total_count)
select distinct on (chat_id, message_id, actor_kind, actor_id)
    chat_id, message_id, actor_kind, actor_id, event_at, 0, 0, id, new_reactions,
    jsonb_array_length(new_reactions)::bigint
from (
    select chat_id, message_id,
           case when user_id is not null then 1 else 2 end as actor_kind,
           coalesce(user_id, actor_chat_id) as actor_id, event_at, id, new_reactions
    from telegram_message_reactions
    where (user_id is null) <> (actor_chat_id is null)
      and coalesce(user_id, actor_chat_id) <> 0
      and (raw_json ->> 'source') is distinct from 'telegram_export_recent'
) as history
order by chat_id, message_id, actor_kind, actor_id, event_at desc, id desc;

create view telegram_message_reaction_totals as
select chat_id, message_id,
       coalesce(max(total_count) filter (where actor_kind = 0),
                sum(total_count) filter (where actor_kind <> 0))::bigint as total_count,
       bool_or(actor_kind = 0) as has_aggregate
from telegram_message_reaction_state
group by chat_id, message_id;

-- One serialized state-transition function for both PG projections. A
-- conflicting equal-time version is never applied, and bot update IDs are
-- not compared across bot identities. Event date is primary.
create function apply_telegram_reaction_state(
    c bigint, m integer, k integer, a bigint, t timestamptz, o integer,
    b bigint, s bigint, r jsonb, n bigint
) returns text language plpgsql as $$
declare p telegram_message_reaction_state%rowtype;
begin
    insert into telegram_message_reaction_state values (c,m,k,a,t,o,b,s,r,n)
        on conflict do nothing;
    if found then return 'applied'; end if;
    select * into strict p from telegram_message_reaction_state
        where chat_id = c and message_id = m and actor_kind = k and actor_id = a
        for update;
    if t = p.event_at and o = 1 and p.origin = 1 and b <> p.bot_id then
        return 'conflict';
    end if;
    if (t,o,s) < (p.event_at,p.origin,p.source_id) then return 'stale'; end if;
    if (t,o,s) = (p.event_at,p.origin,p.source_id) then
        if n = p.total_count and r = p.reactions then return 'replay'; end if;
        return 'conflict';
    end if;
    update telegram_message_reaction_state
        set event_at = t, origin = o, bot_id = b, source_id = s, reactions = r, total_count = n
        where chat_id = c and message_id = m and actor_kind = k and actor_id = a;
    return 'applied';
end
$$;

create function project_telegram_reaction_event() returns trigger language plpgsql as $$
declare result text;
begin
    -- Historical export recent entries are not complete actor snapshots.
    if (new.user_id is null) = (new.actor_chat_id is null)
       or coalesce(new.user_id, new.actor_chat_id) = 0
       or new.raw_json ->> 'source' = 'telegram_export_recent' then
        return new;
    end if;
    result := apply_telegram_reaction_state(
        new.chat_id, new.message_id,
        case when new.user_id is not null then 1 else 2 end,
        coalesce(new.user_id, new.actor_chat_id),
        new.event_at, case when new.reaction_bot_id is not null then 1 else 0 end,
        coalesce(new.reaction_bot_id,0), coalesce(new.reaction_update_id,new.id),
        new.new_reactions, jsonb_array_length(new.new_reactions)::bigint);
    if result = 'conflict' then
        raise exception 'conflicting reaction event version';
    end if;
    return new;
end
$$;
create trigger telegram_reaction_event_projection
    after insert on telegram_message_reactions
    for each row execute function project_telegram_reaction_event();

-- On conflict, PostgreSQL locks the compatibility source row before
-- BEFORE UPDATE. Apply the state while holding that row lock; stale/replay
-- updates then leave the source row unchanged too. All normal count writes
-- lock source then state (insert is projected AFTER INSERT).
create function gate_ordered_telegram_reaction_count() returns trigger language plpgsql as $$
declare result text;
begin
    if new.reaction_bot_id is null or new.reaction_update_id is null then
        return new;
    end if;
    result := apply_telegram_reaction_state(
        new.chat_id, new.message_id, 0, 0, new.event_at, 1,
        new.reaction_bot_id, new.reaction_update_id, new.reactions, new.total_count);
    if result = 'conflict' then
        raise exception 'conflicting reaction aggregate version';
    end if;
    if result <> 'applied' then return null; end if;
    return new;
end
$$;
create trigger telegram_reaction_count_admission
    before update on telegram_message_reaction_counts
    for each row execute function gate_ordered_telegram_reaction_count();

create function project_telegram_reaction_count() returns trigger language plpgsql as $$
declare result text;
begin
    -- Versioned updates were already projected under the row lock. The
    -- insert path and untracked legacy updates project here.
    if tg_op = 'UPDATE' and new.reaction_bot_id is not null then
        return new;
    end if;
    result := apply_telegram_reaction_state(
        new.chat_id, new.message_id, 0, 0, new.event_at,
        case when new.reaction_bot_id is not null then 1 else 0 end,
        coalesce(new.reaction_bot_id,0), coalesce(new.reaction_update_id,0),
        new.reactions, new.total_count);
    if result = 'conflict' then
        if new.reaction_bot_id is not null then
            raise exception 'conflicting reaction aggregate version';
        end if;
        -- A legacy equal-second snapshot has no ordering witness. Preserve
        -- the raw compatibility source but leave the state unmodified.
        raise warning 'incomparable legacy reaction aggregate version; projection unchanged';
    end if;
    return new;
end
$$;
create trigger telegram_reaction_count_projection
    after insert or update on telegram_message_reaction_counts
    for each row execute function project_telegram_reaction_count();

-- Removing the aggregate source explicitly removes its current observed
-- aggregate; actor states remain separate. Journal retention is deliberately
-- not a current-state delete; any privacy erasure must delete state as well.
create function delete_telegram_reaction_count_state() returns trigger language plpgsql as $$
begin
    delete from telegram_message_reaction_state
    where chat_id = old.chat_id and message_id = old.message_id and actor_kind = 0;
    return old;
end
$$;
create trigger telegram_reaction_count_removal
    after delete on telegram_message_reaction_counts
    for each row execute function delete_telegram_reaction_count_state();
