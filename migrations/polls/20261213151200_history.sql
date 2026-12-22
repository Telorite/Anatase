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
      and coalesce(m.raw_json#>>'{poll,is_closed}',m.raw_json#>>'{poll,closed}')='false' and m.poll_snapshot_at is null
)
insert into public.telegram_poll_option_events(chat_id,message_id,persistent_id,service_id,option_data)
select distinct on(chat_id,message_id,persistent_id) chat_id,message_id,persistent_id,service_id,option_data
from resolved order by chat_id,message_id,persistent_id,service_id desc
on conflict (chat_id,message_id,persistent_id) do nothing;

update public.telegram_messages m set poll_options=public.telegram_poll_overlay(chat_id,message_id,raw_json->'poll'),
    poll_delta_at=(select max(s.created_at) from public.telegram_poll_option_events e
        join public.telegram_messages s on s.chat_id=e.chat_id and s.message_id=e.service_id
        where e.chat_id=m.chat_id and e.message_id=m.message_id)
where m.poll_snapshot_at is null and m.poll_options is null and exists(select from public.telegram_poll_option_events e where e.chat_id=m.chat_id and e.message_id=m.message_id);

update public.telegram_messages
set poll_previous_text=text,text=public.telegram_poll_text(raw_json->'poll',poll_options)
where poll_snapshot_at is null and raw_json ? 'poll' and jsonb_typeof(raw_json->'poll')='object' and text is distinct from public.telegram_poll_text(raw_json->'poll',poll_options) and raw_json #>> '{poll,question}' is not null;
