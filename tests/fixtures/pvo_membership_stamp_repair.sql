-- Test-only, explicitly disposable database contract. This is NOT a production
-- CLI/migration. Run with psql -v ON_ERROR_STOP=1 against a migrated "fixture"
-- or "anatase_pvo_repair_fixture" database; the entire transaction rolls back.
begin;
do $$
begin
    if current_database() not in ('fixture','anatase_pvo_repair_fixture') then
        raise exception 'this fixture requires an explicitly disposable test database';
    end if;
end
$$;

insert into telegram_chat_users(chat_id,telegram_user_id,is_spammer,spam_score,spam_message_count,spam_type,spam_reason)
values(-1009900,99001,true,100,6,'fixture','synthetic account label');
insert into spam_label_events(chat_id,telegram_user_id,label,subtype,source,reason,evidence)
values(-1009900,99001,'spam','fixture','owner_manual','synthetic account label','{}');
insert into telegram_messages(chat_id,user_id,message_id,text,raw_json,spam_marked_at,spam_source,spam_reason,spam_type)
select -1009900,99001,g,'synthetic ad','{}'::jsonb,now(),'manual_owner_confirmation','synthetic account label','fixture'
from generate_series(1,5) g;
insert into telegram_messages(chat_id,user_id,message_id,raw_json,spam_marked_at,spam_source,spam_reason,spam_type)
values(-1009900,99001,6,'{"new_chat_members":[{"id":99001}]}',now(),'manual_owner_confirmation','synthetic account label','fixture');

create temp table before_content on commit drop as
    select to_jsonb(m) as row_data from telegram_messages m
    where chat_id=-1009900 and user_id=99001 and message_id between 1 and 5;
create temp table before_label on commit drop as
    select to_jsonb(l) as row_data from spam_label_events l
    where chat_id=-1009900 and telegram_user_id=99001;
create temp table before_author_label on commit drop as
    select is_spammer,spam_score,spam_reason,spam_type,spam_last_marked_at
    from telegram_chat_users where chat_id=-1009900 and telegram_user_id=99001;
create temp table before_join on commit drop as
    select raw_json from telegram_messages where chat_id=-1009900 and message_id=6;

-- Strict per-row compare-and-set candidate contract; never a broad repair.
-- An independent manual message annotation is not an account-label writer stamp.
create or replace function pg_temp.repair_membership_stamp(chat bigint, author bigint, msg int, label_id bigint)
returns bigint language plpgsql as $$
declare changed bigint;
begin
    perform 1 from telegram_chat_users
    where chat_id=chat and telegram_user_id=author and is_spammer for update;
    if not found then return 0; end if;
    update telegram_messages m set
        spam_marked_at=null, spam_source=null, spam_reason=null, spam_type=null
    where m.chat_id=chat and m.user_id=author and m.message_id=msg
      and m.source_channel_id is null and m.sender_chat_id is null
      and m.spam_marked_at is not null and m.spam_marked_by_user_id is null
      and m.spam_source='manual_owner_confirmation' and m.text is null
      and m.raw_json ?| array['new_chat_members','left_chat_member']
      and exists(select 1 from (
          select id,label,source,reason from spam_label_events
          where chat_id=chat and telegram_user_id=author order by created_at desc,id desc limit 1
      ) l where l.id=label_id and l.label='spam'
          and l.source='owner_manual' and l.reason=m.spam_reason);
    get diagnostics changed = row_count;
    if changed=1 then
        update telegram_chat_users set
            spam_message_count=(select count(*) from telegram_messages
                where chat_id=chat and user_id=author and spam_marked_at is not null
                  and not coalesce(raw_json ?| array['new_chat_members','left_chat_member'],false)),
            spam_types=coalesce((select jsonb_object_agg(spam_type,ct) from (
                select spam_type,count(*) ct from telegram_messages
                where chat_id=chat and user_id=author and spam_marked_at is not null
                  and spam_type is not null
                  and not coalesce(raw_json ?| array['new_chat_members','left_chat_member'],false)
                group by spam_type
            ) counts),'{}'::jsonb)
        where chat_id=chat and telegram_user_id=author;
    end if;
    return changed;
end
$$;

do $$
declare expected_id bigint; changed bigint; total bigint; marked bigint;
begin
    select id into expected_id from spam_label_events where chat_id=-1009900 and telegram_user_id=99001;
    changed=pg_temp.repair_membership_stamp(-1009900,99001,6,expected_id-1);
    assert changed=0, 'incorrect label ID must not touch row';
    changed=pg_temp.repair_membership_stamp(-1009900,99001,1,expected_id);
    assert changed=0, 'content row must not be changed';
    changed=pg_temp.repair_membership_stamp(-1009901,99001,6,expected_id);
    assert changed=0, 'another chat must not change';
    -- Independent message provenance must veto the repair.
    update telegram_messages set spam_marked_by_user_id=1234 where chat_id=-1009900 and message_id=6;
    changed=pg_temp.repair_membership_stamp(-1009900,99001,6,expected_id);
    assert changed=0, 'independent message annotation must survive';
    update telegram_messages set spam_marked_by_user_id=null where chat_id=-1009900 and message_id=6;

    changed=pg_temp.repair_membership_stamp(-1009900,99001,6,expected_id);
    assert changed=1, 'one service stamp expected';
    changed=pg_temp.repair_membership_stamp(-1009900,99001,6,expected_id);
    assert changed=0, 'repeat no-op';
    select spam_message_count into total from telegram_chat_users
        where chat_id=-1009900 and telegram_user_id=99001;
    select count(*) into marked from telegram_messages
        where chat_id=-1009900 and user_id=99001 and spam_marked_at is not null;
    assert total=5 and marked=5, 'five remaining content stamps and counter';
    assert not exists(
        (select row_data from before_content except all
         select to_jsonb(m) from telegram_messages m where chat_id=-1009900 and user_id=99001 and message_id between 1 and 5)
        union all
        (select to_jsonb(m) from telegram_messages m where chat_id=-1009900 and user_id=99001 and message_id between 1 and 5 except all
         select row_data from before_content)
    ), 'all five complete content rows must remain identical';
    assert not exists(
        (select row_data from before_label except all
         select to_jsonb(l) from spam_label_events l where chat_id=-1009900 and telegram_user_id=99001)
        union all
        (select to_jsonb(l) from spam_label_events l where chat_id=-1009900 and telegram_user_id=99001 except all
         select row_data from before_label)
    ), 'original label journal unchanged';
    assert exists(select 1 from before_author_label b cross join telegram_chat_users u
        where u.chat_id=-1009900 and u.telegram_user_id=99001
          and (u.is_spammer,u.spam_score,u.spam_reason,u.spam_type,u.spam_last_marked_at)
              is not distinct from (b.is_spammer,b.spam_score,b.spam_reason,b.spam_type,b.spam_last_marked_at)),
        'account label and score unchanged';
    assert exists(select 1 from before_join b cross join telegram_messages m
        where m.chat_id=-1009900 and m.message_id=6 and m.raw_json=b.raw_json
          and m.spam_marked_at is null and m.spam_source is null),
        'join history preserved, erroneous stamp removed';
end
$$;
select spam_message_count,is_spammer,spam_score,spam_types from telegram_chat_users
where chat_id=-1009900 and telegram_user_id=99001;
rollback;
