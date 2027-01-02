-- Historical pre-optimization SQL for the synthetic latency comparison only.

        with needle as (
            select string_to_array(lower($3), ' ') as tokens
        ), eligible_messages as (
            select m.user_id, m.message_id, m.text
            from telegram_messages m
            left join telegram_user_profiles p on p.telegram_user_id = m.user_id
            where m.chat_id = $1 and m.user_id is not null and m.source_channel_id is null and m.user_id <> $2 and coalesce(p.is_bot, false) = false
              and lower(coalesce(m.text, '')) !~ '^[[:space:]]*/topword(@[a-z0-9_]+)?([[:space:]]+|$)'
              and lower(coalesce(m.text, '')) like '%' || split_part(lower($3), ' ', 1) || '%'
        ), matches_per_message as (
            select m.user_id, m.message_id, count(*)::bigint as occurrences
            from eligible_messages m
            cross join needle n
            cross join lateral regexp_split_to_table(regexp_replace(lower(coalesce(m.text, '')), '^[[:space:]]*/[a-z0-9_]+(@[a-z0-9_]+)?([[:space:]]+|$)', ''), '(?<![[:alnum:]_.@-])(https?://|tg://|www[.])[^[:space:]<>]+') as segments(segment)
            cross join lateral (
                select regexp_split_to_array(segment, '[^[:alnum:]а-яё]+') as tokens
            ) as haystack
            cross join lateral generate_subscripts(haystack.tokens, 1) as positions(i)
            where haystack.tokens[i:i + cardinality(n.tokens) - 1] = n.tokens
            group by m.user_id, m.message_id
        ), word_counts as (
            select user_id, sum(occurrences)::bigint as occurrences, count(*)::bigint as messages
            from matches_per_message group by user_id
        )
        select counts.user_id, p.username,
               coalesce(nullif(case when p.first_name = 'пользователь' then '' else p.first_name end, ''), raw_name.display_name, 'скрытый пользователь') as first_name,
               p.last_name, coalesce(p.is_bot, false) as is_bot, coalesce(s.status, 'unknown') as status,
               coalesce(s.is_admin, false) as is_admin, coalesce(s.is_present, false) as is_present,
               counts.occurrences, counts.messages
        from word_counts counts
        left join telegram_user_profiles p on p.telegram_user_id = counts.user_id
        left join telegram_chat_member_snapshots s on s.chat_id = $1 and s.telegram_user_id = counts.user_id
        left join lateral (
            select coalesce(nullif(tm.raw_json #>> '{from,first_name}', ''), nullif(tm.raw_json ->> 'from', '')) as display_name
            from telegram_messages tm
            where tm.chat_id = $1 and tm.user_id = counts.user_id
              and coalesce(nullif(tm.raw_json #>> '{from,first_name}', ''), nullif(tm.raw_json ->> 'from', '')) is not null
            order by tm.created_at desc limit 1
        ) raw_name on true
        order by counts.occurrences desc, counts.user_id asc
        limit $4
