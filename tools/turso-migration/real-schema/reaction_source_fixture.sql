-- Synthetic values from the actual typed Telegram reaction wire domain.
-- The two source tables are FK-closed. JSONB object ordering is deliberately
-- varied for the same dedup key; array ordering remains significant.
SET timezone = 'Europe/Helsinki';
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[]','[{"type":"emoji","emoji":"👍"},{"custom_emoji_id":"90071992547409931234","type":"custom_emoji"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"user":{"id":7002,"is_bot":false,"first_name":"Demo"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]}','2026-01-01 02:00:00+02');
-- Same unique event identity even with reordered object keys and changed
-- old/raw payload. PG JSONB dedup skips id allocation 2.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[{"type":"paid"}]','[{"emoji":"👍","type":"emoji"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]',
 '{"fixture":"duplicate"}','2026-01-01 00:00:00+00') ON CONFLICT DO NOTHING;
-- Distinct signed actor-chat identity, same timestamp and same reactions.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,-1007777,'[]','[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"actor_chat":{"id":-1007777,"type":"channel"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"}]}','2026-01-01 00:00:00+00');
-- Array order changes identity and must not be deduplicated.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,old_reactions,new_reactions,raw_json,event_at)
VALUES(-1004242,101,7002,'[]','[{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},{"type":"emoji","emoji":"👍"}]',
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"user":{"id":7002,"is_bot":false,"first_name":"Demo"},"date":1767225600,"old_reaction":[],"new_reaction":[{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},{"type":"emoji","emoji":"👍"}]}','2026-01-01 00:00:00+00');
-- Historical source permits absent actor IDs. COALESCE maps NULL and zero
-- to the very same dedup identity. Preserve the row, don't invent XOR rules.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,new_reactions,raw_json,event_at)
VALUES(-1004242,101,'[{"type":"paid"}]','{"fixture":"legacy actor absent"}','2026-01-01 00:00:00+00');
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,101,0,'[{"type":"paid"}]','{"fixture":"legacy zero duplicate"}','2026-01-01 00:00:00+00') ON CONFLICT DO NOTHING;
-- Deleted and rolled-back allocations must not be reused on cutover.
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,102,7002,'[{"type":"paid"}]','{"fixture":"deleted"}','2026-01-01 00:00:01+00');
DELETE FROM public.telegram_message_reactions WHERE message_id=102;
BEGIN;
INSERT INTO public.telegram_message_reactions(chat_id,message_id,user_id,new_reactions,raw_json,event_at)
VALUES(-1004242,103,7002,'[{"type":"paid"}]','{"fixture":"rolled back"}','2026-01-01 00:00:02+00');
ROLLBACK;

INSERT INTO public.telegram_message_reaction_counts(chat_id,message_id,reactions,total_count,raw_json,event_at)
VALUES(-1004242,101,'[{"total_count":2,"type":{"emoji":"👍","type":"emoji"}},{"type":{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},"total_count":3},{"type":{"type":"paid"},"total_count":5}]',10,
 '{"chat":{"id":-1004242,"type":"supergroup"},"message_id":101,"date":1767225600,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2},{"type":{"type":"custom_emoji","custom_emoji_id":"90071992547409931234"},"total_count":3},{"type":{"type":"paid"},"total_count":5}]}','2026-01-01 00:00:00+00'),
 (-1004242,102,'[]',0,'{"chat":{"id":-1004242,"type":"supergroup"},"message_id":102,"date":1767225601,"reactions":[]}','2026-01-01 00:00:01+00');
