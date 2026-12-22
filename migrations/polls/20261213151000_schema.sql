-- Metadata only. Retry the rollout if a long-running reader holds this lock.
set local lock_timeout='2s';
-- Keep complete Telegram polls in raw_json. Option service events have no
-- voter_count and must never manufacture a valid-looking zero in that wire type.
alter table public.telegram_messages
    add column if not exists poll_previous_text text,
    add column if not exists poll_options jsonb,
    add column if not exists poll_snapshot_at timestamptz,
    add column if not exists poll_update_id bigint,
    add column if not exists poll_origin text,
    add column if not exists poll_delta_at timestamptz;

create table if not exists public.telegram_poll_answers (
    chat_id bigint not null,
    message_id integer not null,
    actor_kind text not null,
    actor_id bigint not null,
    update_id bigint not null,
    option_ids jsonb not null,
    persistent_ids jsonb not null,
    primary key(chat_id,message_id,actor_kind,actor_id),
    foreign key(chat_id,message_id) references public.telegram_messages(chat_id,message_id) on delete cascade
);
create table if not exists public.telegram_poll_option_events (
    chat_id bigint not null,
    message_id integer not null,
    persistent_id text not null,
    service_id integer not null,
    update_id bigint,
    option_data jsonb,
    primary key(chat_id,message_id,persistent_id),
    foreign key(chat_id,message_id) references public.telegram_messages(chat_id,message_id) on delete cascade
);
revoke all on public.telegram_poll_answers, public.telegram_poll_option_events from public;

-- Existing text GIN and trigram indexes now include poll messages as well.
create or replace function public.telegram_poll_text(p jsonb, options jsonb)
returns text language sql immutable as $$
    select concat_ws(E'\n', p->>'question', p->>'description',
        (select string_agg(coalesce(o->>'text',o->>'option'), E'\n' order by i)
         from jsonb_array_elements(case
             when jsonb_typeof(options)='array' then options
             when jsonb_typeof(p->'options')='array' then p->'options'
             when jsonb_typeof(p->'answers')='array' then p->'answers'
             else '[]'::jsonb end) with ordinality as x(o,i)))
$$;

create or replace function public.telegram_poll_overlay(c bigint,mid integer,p jsonb)
returns jsonb language sql stable as $$
    with original as (
        select item,pos from jsonb_array_elements(case
            when jsonb_typeof(p->'options')='array' then p->'options'
            when jsonb_typeof(p->'answers')='array' then p->'answers'
            else '[]'::jsonb end) with ordinality as x(item,pos)
    ), events as (
        select * from public.telegram_poll_option_events where chat_id=c and message_id=mid
    ), merged as (
        select item,0 as phase,pos from original o where not exists(
            select from events e where e.persistent_id=o.item->>'persistent_id' and e.option_data is null)
        union all
        select option_data,1,service_id from events e where option_data is not null
            and not exists(select from original o where o.item->>'persistent_id'=e.persistent_id)
    )
    select coalesce(jsonb_agg(item order by phase,pos),'[]'::jsonb) from merged
$$;

create or replace view mcp_private.telegram_poll_status as
select m.chat_id,m.message_id,m.poll_snapshot_at,m.poll_delta_at,m.poll_origin,
       m.poll_update_id is not null as has_poll_update
from public.telegram_messages m cross join mcp_private.instance_scope s
where s.scope_key and s.discussion_chat_id=m.chat_id
  and m.deleted_by_bot_at is null and m.spam_marked_at is null
  and (m.user_id is not null or m.sender_chat_id is not null)
  and jsonb_typeof(m.raw_json->'poll')='object';
revoke all on mcp_private.telegram_poll_status from public;
do $$
begin
    if exists (select 1 from pg_roles where rolname='nedobot_mcp_ro') then
        grant select on mcp_private.telegram_poll_status to nedobot_mcp_ro;
    end if;
end $$;

create or replace view mcp_public.telegram_poll_options as
select m.chat_id,
       m.message_id,
       (option.ordinality - 1)::integer as option_index,
       coalesce(option.value ->> 'text', option.value ->> 'option') as option_text,
       case
           when coalesce(option.value ->> 'voter_count', option.value ->> 'voters', '') ~ '^[0-9]+$'
           then coalesce(option.value ->> 'voter_count', option.value ->> 'voters')::bigint
       end as voter_count,
       coalesce((
           select jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
               'type', entity.value ->> 'type',
               'offset', entity.value -> 'offset',
               'length', entity.value -> 'length',
               'custom_emoji_id', entity.value -> 'custom_emoji_id'
           )) order by entity.ordinality)
           from jsonb_array_elements(case
               when jsonb_typeof(option.value -> 'text_entities') = 'array'
               then option.value -> 'text_entities'
               else '[]'::jsonb
           end) with ordinality as entity(value, ordinality)
           where entity.value ->> 'type' = 'custom_emoji'
             and entity.value ->> 'custom_emoji_id' is not null
       ), '[]'::jsonb) as option_text_entities
from public.telegram_messages m
cross join mcp_private.instance_scope scope
cross join lateral jsonb_array_elements(case
    when jsonb_typeof(m.poll_options) = 'array' then m.poll_options
    when jsonb_typeof(m.raw_json #> '{poll,options}') = 'array'
    then m.raw_json #> '{poll,options}'
    when jsonb_typeof(m.raw_json #> '{poll,answers}') = 'array'
    then m.raw_json #> '{poll,answers}'
    else '[]'::jsonb
end) with ordinality as option(value, ordinality)
where m.chat_id = scope.discussion_chat_id
  and jsonb_typeof(m.raw_json -> 'poll') = 'object';

-- Short-lived, private staging for delivery before the parent commits.
create table if not exists public.telegram_poll_inbox (
    target text not null,
    seq bigint not null,
    bot_id bigint,
    event jsonb not null,
    expires_at timestamptz not null default now()+interval '24 hours',
    primary key(target,seq)
);
create index if not exists telegram_poll_inbox_expiry on public.telegram_poll_inbox(expires_at);
revoke all on public.telegram_poll_inbox from public;
