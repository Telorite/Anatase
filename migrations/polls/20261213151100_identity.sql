-- no-transaction
create index concurrently if not exists telegram_poll_identity on public.telegram_messages
    ((raw_json #>> '{poll,id}'), chat_id) where raw_json ? 'poll';
