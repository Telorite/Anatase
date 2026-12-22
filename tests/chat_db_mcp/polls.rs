use crate::support::{
    client::{manifest_path, raw_mcp_call},
    environment::MCP_TEST_ENV_LOCK,
    fixtures::{unique_public_fixture_message_id, unique_user_id},
};
use anyhow::{Result, ensure};
use rmcp::{ServiceExt, transport::TokioChildProcess};
use serde_json::{Value, json};
use teloxide::types::{Message, Update};
use tg_ai_bot_teloxide::{
    config::Config, db::polls::apply_update, features::ingest::ingest_message,
};

#[ignore = "requires a migrated disposable TEST_DATABASE_URL and local MCP binary"]
#[tokio::test]
async fn disposable_poll_ingress_and_public_reads() -> Result<()> {
    let _guard = MCP_TEST_ENV_LOCK.lock().await;
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = sqlx::PgPool::connect(&url).await?;
    let mut cfg = Config::from_env()?;
    cfg.community.moderation.enabled = false;
    cfg.community.moderation.qr_evidence_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = false;
    let chat = cfg.discussion_chat_id;
    let bot = unique_user_id();
    let user = unique_user_id();
    let mut ids = [0; 4].map(|_| unique_public_fixture_message_id());
    ids.sort();
    let [parent, own, add, del] = ids;
    let marker = format!("PollChoice{}", parent);
    let chat_json = json!({"id":chat,"type":"supergroup"});
    let base = json!({"is_closed":false,"is_anonymous":false,"allows_multiple_answers":true,
        "type":"regular","allows_revoting":true,"total_voter_count":0,"question":"PollFixtureQuestion",
        "options":[{"persistent_id":"hidden-first","text":"First","voter_count":0}]});
    let message = |id: i32, actor: i64, poll_id: &str| -> Result<Message> {
        let mut p = base.clone();
        p["id"] = json!(poll_id);
        let mut msg = json!({"message_id":id,"date":1700000000,"chat":chat_json,
            "from":{"id":actor,"is_bot":actor==bot,"first_name":"Synthetic"},"poll":p});
        if actor == bot {
            msg["poll"]["options"] = json!([
                {"persistent_id":"private-0","text":"Zero","voter_count":0},
                {"persistent_id":"private-1","text":"One","voter_count":0}
            ]);
            msg["reply_to_message"] = json!({"message_id":parent,"date":1700000000,"chat":chat_json,"from":{"id":user,"is_bot":false,"first_name":"Synthetic"},"text":"fixture"});
        }
        Ok(serde_json::from_value(msg)?)
    };
    let pid = format!("hidden-human-{parent}");
    let bid = format!("hidden-bot-{own}");
    let original = message(parent, user, &pid)?;
    let bot_msg = message(own, bot, &bid)?;
    let delta = |id: i32, key: &str| -> Result<Message> {
        Ok(serde_json::from_value(
            json!({"message_id":id,"date":1700000001,"chat":chat_json,
            "from":{"id":user,"is_bot":false,"first_name":"Synthetic"},
            (key):{"poll_message":{"chat":chat_json,"message_id":parent,"date":0},
            "option_persistent_id":"hidden-next","option_text":marker,
            "option_text_entities":[{"type":"custom_emoji","offset":0,"length":1,"custom_emoji_id":"123"}]}}),
        )?)
    };
    let scenario=async {
        let added=delta(add,"poll_option_added")?;
        for msg in [&original,&bot_msg,&added,&added,&original]{
            ensure!(ingest_message(&pool,msg,&cfg).await?.was_persisted());
        }
        let answer=|seq:u32,chosen:Vec<u8>|->Result<Update>{
            let keys=chosen.iter().map(|n|format!("private-{n}")).collect::<Vec<_>>();
            Ok(serde_json::from_value(json!({"update_id":seq,"poll_answer":{"poll_id":bid,
                "user":{"id":user,"first_name":"private-voter","is_bot":false},
                "option_ids":chosen,"option_persistent_ids":keys}}))?)
        };
        let first=answer(41,vec![0,1])?;
        ensure!(apply_update(&pool,&first,user,|_|true).await?==0);
        ensure!(apply_update(&pool,&first,bot,|_|false).await?==0);
        let allowed=|id|id==chat;
        let (a,b)=tokio::try_join!(apply_update(&pool,&first,bot,allowed),apply_update(&pool,&first,bot,allowed))?;
        ensure!(a+b==1);
        let stored:(Value,Value)=sqlx::query_as("select option_ids,persistent_ids from telegram_poll_answers where chat_id=$1 and message_id=$2").bind(chat).bind(own).fetch_one(&pool).await?;
        ensure!(stored==(json!([0,1]),json!(["private-0","private-1"])));
        for (seq,selected) in [(42,vec![1]),(43,vec![])] {
            ensure!(apply_update(&pool,&answer(seq,selected.clone())?,bot,allowed).await?==1);
            ensure!(apply_update(&pool,&first,bot,allowed).await?==0);
            let votes:Value=sqlx::query_scalar("select option_ids from telegram_poll_answers where chat_id=$1 and message_id=$2").bind(chat).bind(own).fetch_one(&pool).await?;
            ensure!(votes==json!(selected));
        }
        verify_optional_poll_grant(&pool,&url,&cfg,parent).await?;
        let start=||{
        let mut command=tokio::process::Command::new(env!("CARGO_BIN_EXE_chat_db_mcp"));
        command.env_clear().env("ASK_DATABASE_URL",&url).env("MCP_MANIFEST",manifest_path())
            .env("MCP_INSTANCE_ID",&cfg.community.instance.id).env("MCP_DISCUSSION_CHAT_ID",chat.to_string())
            .env("MCP_SOURCE_CHANNEL_ID",cfg.source_channel_id.to_string());
        command};
        let mut client=().serve(TokioChildProcess::new(start())?).await?;
        let direct=raw_mcp_call(&mut client,"chat.get_message",json!({"message_id":parent})).await?;
        let p=&direct["message"]["poll"];
        ensure!(p["options"][1]["text"]==marker && p["options"][1]["text_entities"][0]["custom_emoji_id"]=="123");
        ensure!(p["freshness"]=="partial_after_snapshot" && p["snapshot_voter_count"]==0);
        ensure!(p["total_voter_count"].is_null() && p["selection_count"].is_null() && p["options"][1]["snapshot_voter_count"].is_null());
        ensure!(direct["message"]["text"].as_str().unwrap().contains(&marker));
        for (tool,args) in [
            ("chat.get_recent_messages",json!({"limit":200})),
            ("chat.get_message_context",json!({"message_id":parent,"before":0,"after":0})),
            ("chat.get_reply_thread",json!({"message_id":parent})),
            ("chat.search_messages",json!({"query":marker,"match_mode":"literal"})),
            ("chat.search_messages_batch",json!({"queries":[marker,"PollFixtureQuestion"],"match_mode":"literal"})),
            ("chat.get_user_interactions",json!({"first_user_id":user,"second_user_id":bot,"limit":5})),
        ] {
            let result=raw_mcp_call(&mut client,tool,args).await?;
            let wire=result.to_string();
            ensure!(wire.contains(&marker)&&wire.contains("partial_after_snapshot"),"missing poll in {tool}");
            ensure!(!wire.contains("hidden-")&&!wire.contains("private-voter"));
        }
        let removed=delta(del,"poll_option_deleted")?;
        for msg in [&removed,&removed,&added]{ingest_message(&pool,msg,&cfg).await?;}
        let found=raw_mcp_call(&mut client,"chat.search_messages",json!({"query":marker,"match_mode":"literal"})).await?;
        ensure!(found["total_count"]==0);
        let mut closed=base.clone();
        closed["id"]=json!(pid);
        closed["is_closed"]=json!(true);
        closed["total_voter_count"]=json!(6);
        closed["options"]=json!((0..9).map(|i|json!({"persistent_id":format!("hidden-{i}"),"text":format!("Answer {i}"),"voter_count":if i==0{2}else{1}})).collect::<Vec<_>>());
        let update:Update=serde_json::from_value(json!({"update_id":51,"poll":closed}))?;
        ensure!(apply_update(&pool,&update,bot,allowed).await?==1);
        ensure!(apply_update(&pool,&update,bot,allowed).await?==0);
        ingest_message(&pool,&original,&cfg).await?;
        let mut wire=serde_json::to_value(&original)?;
        wire["edit_date"]=json!(1700000200);
        let edited: Message=serde_json::from_value(wire)?;
        for _ in 0..2 {
            tg_ai_bot_teloxide::db::telegram::save_edited_telegram_message(&pool,&edited,&cfg).await?;
        }
        let count:i32=sqlx::query_scalar("select edit_count from telegram_messages where chat_id=$1 and message_id=$2").bind(chat).bind(parent).fetch_one(&pool).await?;
        ensure!(count==1);
        client.close().await?;
        let mut client=().serve(TokioChildProcess::new(start())?).await?;
        let reopened=raw_mcp_call(&mut client,"chat.get_message",json!({"message_id":parent})).await?;
        let p=&reopened["message"]["poll"];
        ensure!(p["total_voter_count"]==6 && p["selection_count"]==10 && p["options"].as_array().unwrap().len()==9);
        ensure!(p["freshness"]=="closed_snapshot"&&p["source"]=="poll_update"&&p["allows_revoting"]==true);
        client.close().await?;
        Ok::<(),anyhow::Error>(())
    }.await;
    sqlx::query("delete from telegram_messages where chat_id=$1 and message_id=any($2)")
        .bind(chat)
        .bind(ids.as_slice())
        .execute(&pool)
        .await?;
    sqlx::query("delete from telegram_chat_users where chat_id=$1 and telegram_user_id=any($2)")
        .bind(chat)
        .bind(&[user, bot][..])
        .execute(&pool)
        .await?;
    sqlx::query("delete from telegram_user_profiles where telegram_user_id=any($1)")
        .bind(&[user, bot][..])
        .execute(&pool)
        .await?;
    scenario
}

#[ignore = "requires a migrated disposable TEST_DATABASE_URL"]
#[tokio::test]
async fn disposable_poll_upgrade_replays_only_same_chat_service_history() -> Result<()> {
    let _guard = MCP_TEST_ENV_LOCK.lock().await;
    let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    let mut tx = pool.begin().await?;
    let chat = Config::from_env()?.discussion_chat_id;
    let mut ids = [0; 5].map(|_| unique_public_fixture_message_id());
    ids.sort();
    let parent = ids[0];
    for (i, id) in ids.into_iter().enumerate() {
        let key = if i == 3 {
            "poll_option_deleted"
        } else {
            "poll_option_added"
        };
        let raw = if i == 0 {
            json!({"poll":{"id":"fixture-poll-upgrade","is_closed":false,"question":"Q","options":[{"persistent_id":"one","text":"First","voter_count":0}]}})
        } else {
            json!({(key):{"poll_message":{"chat":{"id":if i==4{chat-1}else{chat}},"message_id":parent},
        "option_persistent_id":if i==2{"kept"}else if i==4{"foreign"}else{"removed"},
        "option_text":format!("option-{i}")}})
        };
        sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,raw_json) values($1,$2,$3,$4)")
            .bind(chat).bind(id).bind(unique_user_id()).bind(raw).execute(&mut *tx).await?;
    }
    for _ in 0..2 {
        sqlx::raw_sql(include_str!(
            "../../migrations/polls/20261213151200_history.sql"
        ))
        .execute(&mut *tx)
        .await?;
    }
    let row: (String, Value) = sqlx::query_as(
        "select text,poll_options from telegram_messages where chat_id=$1 and message_id=$2",
    )
    .bind(chat)
    .bind(parent)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(row.0 == "Q\nFirst\noption-2");
    ensure!(row.1[1]["persistent_id"] == "kept" && row.1[1].get("voter_count").is_none());
    tx.rollback().await?;
    Ok(())
}

#[ignore = "requires a migrated disposable TEST_DATABASE_URL"]
#[tokio::test]
async fn disposable_poll_events_before_parent_survive_restart_and_replay() -> Result<()> {
    let _guard = MCP_TEST_ENV_LOCK.lock().await;
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = sqlx::PgPool::connect(&url).await?;
    let mut cfg = Config::from_env()?;
    cfg.community.moderation.enabled = false;
    cfg.community.moderation.qr_evidence_enabled = false;
    cfg.chat_retrieval_embeddings_enabled = false;
    let chat = cfg.discussion_chat_id;
    let bot = unique_user_id();
    let user = unique_user_id();
    let mut ids = [0; 3].map(|_| unique_public_fixture_message_id());
    ids.sort();
    let [own, parent, service] = ids;
    let id = format!("early-{own}");
    let other = format!("dynamic-{parent}");
    let meta = json!({"id":chat,"type":"supergroup"});
    let mut poll = json!({"id":id,"question":"Early?","type":"regular","is_anonymous":false,
        "is_closed":false,"allows_multiple_answers":true,"total_voter_count":0,
        "options":[{"persistent_id":"first","text":"One","voter_count":0}]});
    let owner = json!({"id":bot,"is_bot":true,"first_name":"test"});
    let message: Message = serde_json::from_value(json!({"message_id":own,"date":1700000000,
        "from":owner,"chat":meta,"poll":poll}))?;
    poll["is_closed"] = json!(true);
    poll["total_voter_count"] = json!(1);
    poll["options"][0]["voter_count"] = json!(1);
    let close: Update = serde_json::from_value(json!({"update_id":100,"poll":poll}))?;
    let answer: Update = serde_json::from_value(
        json!({"update_id":99,"poll_answer":{"poll_id":id,
        "user":{"id":user,"is_bot":false,"first_name":"test"},"option_ids":[0],"option_persistent_ids":["first"]}}),
    )?;
    let option: Message = serde_json::from_value(
        json!({"message_id":service,"date":1700000001,"from":owner,"chat":meta,
        "poll_option_added":{"poll_message":{"date":0,"message_id":parent,"chat":meta},
        "option_persistent_id":"second","option_text":"Second"}}),
    )?;
    // A forwarded copy does not own early updates for the original.
    let forwarded = unique_public_fixture_message_id();
    let mut copy = serde_json::to_value(&message)?;
    copy["message_id"] = json!(forwarded);
    copy["forward_origin"] =
        json!({"type":"hidden_user","date":1699999999,"sender_user_name":"test"});
    ingest_message(&pool, &serde_json::from_value(copy)?, &cfg).await?;
    ensure!(
        sqlx::query_scalar::<_, bool>(
            "select is_forwarded from telegram_messages where chat_id=$1 and message_id=$2"
        )
        .bind(chat)
        .bind(forwarded)
        .fetch_one(&pool)
        .await?
    );
    let key = format!("poll:{id}");
    sqlx::query(
        "insert into telegram_poll_inbox(target,seq,bot_id,event,expires_at) values
        ($1,95,$2,'{}',now()-interval '1 second'),($1,96,$2,'{}',now()+interval '1 hour')",
    )
    .bind(&key)
    .bind(bot)
    .execute(&pool)
    .await?;
    for u in [&close, &answer, &close] {
        ensure!(apply_update(&pool, u, bot, |c| c == chat).await? == 0);
    }
    ingest_message(&pool, &option, &cfg).await?;
    pool.close().await;
    let pool = sqlx::PgPool::connect(&url).await?;
    poll["id"] = json!(other);
    poll["is_closed"] = json!(false);
    let dynamic: Message = serde_json::from_value(json!({"message_id":parent,"date":1700000000,
        "from":owner,"chat":meta,"poll":poll}))?;
    for m in [&message, &dynamic, &message] {
        ingest_message(&pool, m, &cfg).await?;
    }
    let snapshot: (String, i64, i64) = sqlx::query_as(
        "select raw_json#>>'{poll,is_closed}',poll_update_id,
        (select count(*) from telegram_poll_answers where chat_id=$1 and message_id=$2)
        from telegram_messages where chat_id=$1 and message_id=$2",
    )
    .bind(chat)
    .bind(own)
    .fetch_one(&pool)
    .await?;
    ensure!(snapshot == ("true".into(), 100, 1));
    let text: String =
        sqlx::query_scalar("select text from telegram_messages where chat_id=$1 and message_id=$2")
            .bind(chat)
            .bind(parent)
            .fetch_one(&pool)
            .await?;
    ensure!(text.contains("Second"));
    let quarantine: Vec<(i64, bool)> = sqlx::query_as(
        "select seq,rejected_at is not null from telegram_poll_inbox where target=$1",
    )
    .bind(&key)
    .fetch_all(&pool)
    .await?;
    ensure!(quarantine == vec![(96, true)]);
    sqlx::query(
        "update telegram_poll_inbox set expires_at=now()-interval '1 second' where target=$1",
    )
    .bind(&key)
    .execute(&pool)
    .await?;
    // Simulate a rolling deployment. An older writer inserted the original
    // without draining the inbox. Newer snapshot wins on a maintenance tick.
    sqlx::query("insert into telegram_poll_inbox(target,seq,bot_id,event) values($1,101,$2,$3)")
        .bind(&key)
        .bind(bot)
        .bind(json!({"update_id":101,"poll":serde_json::to_value(&close)?["poll"]}))
        .execute(&pool)
        .await?;
    tg_ai_bot_teloxide::db::polls::maintain(&pool, &cfg).await?;
    let rolled: i64 = sqlx::query_scalar(
        "select poll_update_id from telegram_messages where chat_id=$1 and message_id=$2",
    )
    .bind(chat)
    .bind(own)
    .fetch_one(&pool)
    .await?;
    ensure!(rolled == 101);
    sqlx::query("delete from telegram_messages where chat_id=$1 and message_id=$2")
        .bind(chat)
        .bind(forwarded)
        .execute(&pool)
        .await?;
    let pending: i64 =
        sqlx::query_scalar("select count(*) from telegram_poll_inbox where target=any($1)")
            .bind(vec![
                format!("poll:{id}"),
                format!("option:{chat}:{parent}"),
            ])
            .fetch_one(&pool)
            .await?;
    ensure!(pending == 0);
    sqlx::query("delete from telegram_messages where chat_id=$1 and message_id=any($2)")
        .bind(chat)
        .bind(ids.as_slice())
        .execute(&pool)
        .await?;
    sqlx::query("delete from telegram_chat_users where chat_id=$1 and telegram_user_id=$2")
        .bind(chat)
        .bind(bot)
        .execute(&pool)
        .await?;
    sqlx::query("delete from telegram_user_profiles where telegram_user_id=$1")
        .bind(bot)
        .execute(&pool)
        .await?;
    Ok(())
}

async fn verify_optional_poll_grant(
    pool: &sqlx::PgPool,
    url: &str,
    cfg: &Config,
    id: i32,
) -> Result<()> {
    use tg_ai_bot_teloxide::features::chat_read_api::{ChatReadApi, catalog::PublicCatalog};
    let reader = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("set role nedobot_mcp_ro").execute(conn).await?;
                Ok(())
            })
        })
        .connect(url)
        .await?;
    let scope = cfg.mcp_read_scope()?;
    let catalog = PublicCatalog::load(manifest_path().to_str().unwrap(), &scope)?;
    let api = ChatReadApi::new(reader, scope, catalog)?;
    ensure!(
        api.message_context(id, 0, 0)
            .await?
            .iter()
            .any(|m| m.message_id == id && m.poll.is_some())
    );
    sqlx::query("revoke select on mcp_private.telegram_poll_status from nedobot_mcp_ro")
        .execute(pool)
        .await?;
    let degraded = api.message_context(id, 0, 0).await;
    sqlx::query("grant select on mcp_private.telegram_poll_status to nedobot_mcp_ro")
        .execute(pool)
        .await?;
    ensure!(
        degraded?
            .iter()
            .any(|m| m.message_id == id && m.poll.is_none())
    );
    ensure!(
        api.message_context(id, 0, 0)
            .await?
            .iter()
            .any(|m| m.message_id == id && m.poll.is_some())
    );
    sqlx::query("revoke select on mcp_private.telegram_rich_messages from nedobot_mcp_ro")
        .execute(pool)
        .await?;
    let degraded = api.message_context(id, 0, 0).await;
    sqlx::query("grant select on mcp_private.telegram_rich_messages to nedobot_mcp_ro")
        .execute(pool)
        .await?;
    ensure!(
        degraded?
            .iter()
            .any(|m| m.message_id == id && m.poll.is_some() && m.rich_message.is_none())
    );
    Ok(())
}

#[ignore = "requires an isolated disposable migrated PostgreSQL database"]
#[tokio::test]
async fn disposable_poll_index_recovers_after_interrupted_concurrent_build() -> Result<()> {
    let _guard = MCP_TEST_ENV_LOCK.lock().await;
    let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    use tg_ai_bot_teloxide::db::migrate;
    let state = "select indisvalid from pg_index where indexrelid=to_regclass('public.telegram_poll_identity')";
    sqlx::query("drop index public.telegram_poll_identity")
        .execute(&pool)
        .await?;
    ensure!(
        sqlx::query_scalar::<_, bool>(state)
            .fetch_optional(&pool)
            .await?
            .is_none()
    );
    migrate(&pool).await?;
    ensure!(
        sqlx::query_scalar::<_, bool>(state)
            .fetch_one(&pool)
            .await?
    );
    sqlx::query("drop index public.telegram_poll_identity")
        .execute(&pool)
        .await?;
    let mut writer = pool.begin().await?;
    sqlx::query("lock table telegram_messages in row exclusive mode")
        .execute(&mut *writer)
        .await?;
    let mut builder = pool.acquire().await?;
    builder.close_on_drop();
    sqlx::query("set statement_timeout='800ms'")
        .execute(&mut *builder)
        .await?;
    let failure = sqlx::query(include_str!(
        "../../migrations/polls/20261213151100_identity.sql"
    ))
    .execute(&mut *builder)
    .await
    .unwrap_err();
    writer.rollback().await?;
    ensure!(
        failure
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref()
            == Some("57014")
    );
    ensure!(
        !sqlx::query_scalar::<_, bool>(state)
            .fetch_one(&pool)
            .await?
    );
    tokio::try_join!(migrate(&pool), migrate(&pool))?;
    ensure!(
        sqlx::query_scalar::<_, bool>(state)
            .fetch_one(&pool)
            .await?
    );
    migrate(&pool).await?;
    Ok(())
}
