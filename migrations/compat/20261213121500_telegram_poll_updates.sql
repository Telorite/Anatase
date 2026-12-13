-- Keep complete Telegram polls in raw_json. Option service events have no
-- voter_count and must never manufacture a valid-looking zero in that wire type.
alter table public.telegram_messages
    add column poll_options jsonb,
    add column poll_snapshot_at timestamptz,
    add column poll_update_id bigint,
    add column poll_origin text,
    add column poll_delta_at timestamptz;

create index telegram_poll_identity on public.telegram_messages
    ((raw_json #>> '{poll,id}'), chat_id) where raw_json ? 'poll';

create table public.telegram_poll_answers (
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
create table public.telegram_poll_option_events (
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
create function public.telegram_poll_text(p jsonb, options jsonb)
returns text language sql immutable as $$
    select concat_ws(E'\n', p->>'question', p->>'description',
        (select string_agg(coalesce(o->>'text',o->>'option'), E'\n' order by i)
         from jsonb_array_elements(case
             when jsonb_typeof(options)='array' then options
             when jsonb_typeof(p->'options')='array' then p->'options'
             when jsonb_typeof(p->'answers')='array' then p->'answers'
             else '[]'::jsonb end) with ordinality as x(o,i)))
$$;

-- Replay only service records whose same-chat parent is unambiguous. Never
-- match by text or infer votes from option changes. The newest message ID
-- wins for each persistent option, including a deletion tombstone.
with events as (
    select s.chat_id,s.message_id as service_id,
           s.raw_json ? 'poll_option_added' as added,
           coalesce(s.raw_json->'poll_option_added',s.raw_json->'poll_option_deleted') as event
    from public.telegram_messages s
    where s.raw_json ?| array['poll_option_added','poll_option_deleted']
      and s.spam_marked_at is null and s.deleted_by_bot_at is null
), resolved as (
    select m.chat_id,m.message_id,e.service_id,e.event->>'option_persistent_id' as persistent_id,
        case when e.added then jsonb_build_object(
            'persistent_id',e.event->>'option_persistent_id','text',e.event->>'option_text',
            'text_entities',e.event->'option_text_entities') end as option_data
    from events e join public.telegram_messages m on m.chat_id=e.chat_id
        and m.message_id::text=e.event#>>'{poll_message,message_id}'
    where m.raw_json ? 'poll' and m.raw_json#>>'{poll,id}' is not null
      and e.event#>>'{poll_message,chat,id}'=m.chat_id::text
      and (e.event#>>'{poll_message,poll,id}' is null
           or e.event#>>'{poll_message,poll,id}'=m.raw_json#>>'{poll,id}')
      and e.event->>'option_persistent_id' is not null
      and (not e.added or e.event->>'option_text' is not null)
      and e.service_id>m.message_id
      and m.raw_json#>>'{poll,is_closed}'='false'
)
insert into public.telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,option_data)
select distinct on(chat_id,message_id,persistent_id) chat_id,message_id,persistent_id,service_id,option_data
from resolved order by chat_id,message_id,persistent_id,service_id desc;

create function public.telegram_poll_overlay(c bigint,mid integer,p jsonb)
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

update public.telegram_messages m set poll_options=public.telegram_poll_overlay(chat_id,message_id,raw_json->'poll'),
    poll_delta_at=(select max(s.created_at) from public.telegram_poll_option_events e
        join public.telegram_messages s on s.chat_id=e.chat_id and s.message_id=e.service_id
        where e.chat_id=m.chat_id and e.message_id=m.message_id)
where exists(select from public.telegram_poll_option_events e where e.chat_id=m.chat_id and e.message_id=m.message_id);

update public.telegram_messages
set text=public.telegram_poll_text(raw_json->'poll',poll_options)
where jsonb_typeof(raw_json->'poll')='object' and raw_json #>> '{poll,question}' is not null;

create view mcp_private.telegram_poll_status as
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
