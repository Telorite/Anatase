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
    let migration = include_str!("../../migrations/20261213121500_telegram_poll_updates.sql");
    let start = migration.find("with events as (").unwrap();
    let end = migration
        .find("create function public.telegram_poll_overlay")
        .unwrap();
    sqlx::raw_sql(&migration[start..end])
        .execute(&mut *tx)
        .await?;
    let start = migration
        .find("update public.telegram_messages m set poll_options")
        .unwrap();
    let end = migration
        .find("create view mcp_private.telegram_poll_status")
        .unwrap();
    sqlx::raw_sql(&migration[start..end])
        .execute(&mut *tx)
        .await?;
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
