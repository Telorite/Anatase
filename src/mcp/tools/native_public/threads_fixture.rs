//! Fixed synthetic bounded thread/interactions oracle and archive ingestion.
//! Only the disposable standalone audited projection is changed.
use super::{PublicCountOracle, chat, deserialize};
use crate::{
    config::Config, db::telegram::TursoArchiveRepository, features::chat_read_api::service,
};
use anyhow::ensure;
use serde_json::{Value, json};
use teloxide::types::Message;

const CHAT: i64 = -1004242;
const A: i64 = 900000094;
const B: i64 = 900000095;
fn username(actor: i64) -> &'static str {
    if actor == A {
        "thread_fixture_a"
    } else {
        "thread_fixture_b"
    }
}
#[derive(Clone, Copy)]
struct Item {
    id: i32,
    actor: i64,
    parent: Option<(i32, i64)>,
    deleted: bool,
    spam: bool,
    voice: bool,
}
fn item(id: i32, actor: i64, parent: Option<(i32, i64)>) -> Item {
    Item {
        id,
        actor,
        parent,
        deleted: false,
        spam: false,
        voice: false,
    }
}
fn author_for(offset: i32) -> i64 {
    if offset % 2 == 0 { A } else { B }
}
fn items() -> Vec<Item> {
    let mut result = vec![
        item(861000, B, None),
        item(861001, A, Some((861000, B))),
        item(861002, B, Some((861001, A))),
        item(861003, A, Some((861999, B))),
        item(861004, A, Some((861005, B))),
        Item {
            deleted: true,
            ..item(861005, B, None)
        },
        Item {
            spam: true,
            ..item(861006, B, Some((861001, A)))
        },
        Item {
            voice: true,
            ..item(861007, A, Some((861006, B)))
        },
        item(862000, A, Some((862001, B))),
        item(862001, B, Some((862000, A))),
    ];
    // Six ancestors: only five plus the requested root may appear.
    result.extend((0..=6).map(|i| {
        item(
            863000 + i,
            author_for(i),
            (i > 0).then(|| (863000 + i - 1, author_for(i - 1))),
        )
    }));
    result.push(item(864000, A, None));
    // Six direct children in reverse insertion order, tied arrival times.
    result.extend(
        (1..=6)
            .rev()
            .map(|i| item(864000 + i, B, Some((864000, A)))),
    );
    // Four descendant levels: depth three is included, fourth excluded.
    result.extend((0..=4).map(|i| {
        item(
            865000 + i,
            author_for(i),
            (i > 0).then(|| (865000 + i - 1, author_for(i - 1))),
        )
    }));
    result.push(item(866000, A, None));
    for i in 1..=5 {
        result.push(item(866000 + i, B, Some((866000, A))));
        for j in 0..5 {
            result.push(item(866010 + (i - 1) * 5 + j, A, Some((866000 + i, B))));
        }
    }
    result
}
fn source_wire(id: i32, actor: i64) -> Value {
    json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":actor,"is_bot":false,"first_name":"Thread fixture","username":username(actor)},
        "text":format!("thread fixture {id}")})
}
pub(crate) async fn seed(
    archive: &TursoArchiveRepository,
    cfg: &Config,
    conn: &turso::Connection,
    chat_id: i64,
) -> anyhow::Result<()> {
    ensure!(chat_id == CHAT, "fixed synthetic thread scope");
    let rows = items();
    for row in &rows {
        let mut wire = source_wire(row.id, row.actor);
        if let Some((mid, actor)) = row.parent {
            wire["reply_to_message"] = source_wire(mid, actor);
        }
        if row.voice {
            wire.as_object_mut().unwrap().remove("text");
            wire["voice"] = json!({"file_id":"fixture-thread-private-file","file_unique_id":"fixture-thread-private-unique","duration":5,"mime_type":"audio/ogg"});
        }
        let message: Message = serde_json::from_value(wire)?;
        ensure!(
            archive
                .persist_incoming(&message, cfg, None)
                .await?
                .inserted,
            "thread archive insert failed"
        );
    }
    let stamp = crate::db::turso_time::canonical_timestamp(
        chrono::DateTime::<chrono::Utc>::from_timestamp(1700000000, 0).unwrap(),
    );
    // The production archive stores arrival time, not Message.date. Align
    // this fixture's stored date ties with the independent PG test rows.
    ensure!(conn.execute("UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND message_id BETWEEN 861000 AND 866034",(stamp.as_str(),CHAT)).await? as usize==rows.len(),"unexpected synthetic thread scope rows");
    ensure!(conn.execute("UPDATE telegram_messages SET deleted_by_bot_at=?1 WHERE chat_id=?2 AND message_id=861005",(stamp.as_str(),CHAT)).await?==1,"missing hidden parent fixture");
    ensure!(
        conn.execute(
            "UPDATE telegram_messages SET spam_marked_at=?1 WHERE chat_id=?2 AND message_id=861006",
            (stamp.as_str(), CHAT)
        )
        .await?
            == 1,
        "missing spam parent fixture"
    );
    Ok(())
}

pub(crate) async fn pg_oracle(chat_id: i64) -> anyhow::Result<PublicCountOracle> {
    ensure!(chat_id == CHAT, "fixed synthetic thread scope");
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.username() == "shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "isolated synthetic thread PG required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    sqlx::query("CREATE SCHEMA mcp_public")
        .execute(&pool)
        .await?;
    let result=async {
        sqlx::raw_sql(r#"
          CREATE TABLE mcp_public.telegram_messages(
            chat_id bigint,message_id integer,user_id bigint,text text,
            sender_chat_id bigint,via_bot_id bigint,forwarded_from text,
            created_at timestamptz NOT NULL DEFAULT '2023-11-14 22:13:20+00',
            reply_to_message_id integer,reply_to_user_id bigint,
            deleted_by_bot_at timestamptz,spam_marked_at timestamptz,
            is_forwarded boolean NOT NULL DEFAULT false,is_automatic_forward boolean NOT NULL DEFAULT false,
            has_links boolean NOT NULL DEFAULT false,has_photo boolean NOT NULL DEFAULT false,
            has_video boolean NOT NULL DEFAULT false,has_document boolean NOT NULL DEFAULT false,
            has_audio boolean NOT NULL DEFAULT false,has_voice boolean NOT NULL DEFAULT false,
            has_sticker boolean NOT NULL DEFAULT false,has_animation boolean NOT NULL DEFAULT false,
            has_video_note boolean NOT NULL DEFAULT false,has_live_photo boolean NOT NULL DEFAULT false
          );
          CREATE VIEW mcp_public.telegram_user_profiles AS SELECT * FROM (VALUES
            (900000094::bigint,'Thread fixture'::text,NULL::text,'thread_fixture_a'::text),
            (900000095::bigint,'Thread fixture'::text,NULL::text,'thread_fixture_b'::text))
            p(telegram_user_id,first_name,last_name,username);
          CREATE VIEW mcp_public.voice_transcription_jobs AS SELECT NULL::bigint AS chat_id,NULL::integer AS message_id,NULL::text AS status,NULL::text AS cleaned_text WHERE false;
        "#).execute(&pool).await?;
        for row in items(){
            sqlx::query("INSERT INTO mcp_public.telegram_messages(chat_id,message_id,user_id,text,reply_to_message_id,reply_to_user_id,has_voice,deleted_by_bot_at,spam_marked_at) VALUES($1,$2,$3,$4,$5,$6,$7,case when $8 then now() else null end,case when $9 then now() else null end)")
                .bind(CHAT).bind(row.id).bind(row.actor).bind((!row.voice).then(||format!("thread fixture {}",row.id)))
                .bind(row.parent.map(|p|p.0)).bind(row.parent.map(|p|p.1)).bind(row.voice).bind(row.deleted).bind(row.spam).execute(&pool).await?;
        }
        // Scope oracle: same parent identifier in another chat is not a
        // visible reply target for the local interaction.
        sqlx::query("INSERT INTO mcp_public.telegram_messages(chat_id,message_id,user_id,text) VALUES($1,861999,$2,'foreign sentinel')").bind(CHAT-1).bind(B).execute(&pool).await?;
        let mut output=Vec::new();
        for (mid,ids,truncated) in [
            (861001,vec![861000,861001,861002],false),
            (861005,vec![],false),
            (861006,vec![],false),
            (861999,vec![],false),
            (862000,vec![862000,862001],false),
            (863006,(863001..=863006).collect(),true),
            (864000,(864000..=864005).collect(),true),
            (865000,(865000..=865003).collect(),true),
            (866000,(866000..=866005).chain(866010..=866023).collect(),true),
        ] {
            let (rows,cut)=service::reply_thread(&pool,CHAT,mid).await?;
            ensure!(rows.iter().map(|m|m.message_id).collect::<Vec<_>>()==ids && cut==truncated,"independent PG reply thread cap/ordering mismatch {mid}");
            output.push(("chat.get_reply_thread",json!({"message_id":mid}),json!({"root_message_id":mid,"thread":rows,"truncated":cut})));
        }
        for args in [
            json!({"first_user_id":A,"second_user_id":B,"limit":100}),
            json!({"first_user_id":B,"second_user_id":A,"limit":100}),
            json!({"first_user_id":A,"second_user_id":B,"limit":0}),
            json!({"first_user_id":A,"second_user_id":B}),
            json!({"first_user_id":A,"second_user_id":900000096,"limit":100}),
        ] {
            let input:chat::UserInteractionsInput=deserialize(&args)?;
            let limit=chat::interaction_limit(input.first_user_id,input.second_user_id,input.limit)?;
            let rows=service::user_interactions(&pool,CHAT,input.first_user_id,input.second_user_id,limit).await?;
            if args["limit"]==100 && [A,B].contains(&input.second_user_id) {
                for id in [861003,861004,861007] {
                    ensure!(rows.iter().any(|r|r.message.message_id==id && r.replied_to.is_none()),"hidden/missing/foreign parent context must be absent");
                }
                ensure!(rows.iter().any(|r|r.message.message_id==861002 && r.replied_to.as_ref().is_some_and(|p|p.message_id==861001 && p.reply_to_message_id.is_none())),"canonical nested reply must not expand deeper chain");
            }
            output.push(("chat.get_user_interactions",args,json!({"interactions":rows})));
        }
        anyhow::Ok(output)
    }.await;
    let cleanup=sqlx::raw_sql("DROP VIEW IF EXISTS mcp_public.voice_transcription_jobs; DROP VIEW IF EXISTS mcp_public.telegram_user_profiles; DROP TABLE IF EXISTS mcp_public.telegram_messages; DROP SCHEMA mcp_public;").execute(&pool).await;
    pool.close().await;
    cleanup?;
    result
}
