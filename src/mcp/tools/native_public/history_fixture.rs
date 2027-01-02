//! Isolated historical current-data membership list comparator. No real
//! moderation action, provider, user record or production database.
use super::super::semantic;
use super::{NativePublicMcpServer, PublicCountOracle};
use crate::features::chat_read_api::query;
use anyhow::ensure;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

const CHAT: i64 = -1004242;
#[derive(Clone)]
struct Member {
    user: i64,
    spam: bool,
    score: i32,
    reason: Option<String>,
    types: Value,
    labels: Value,
}
fn member(user: i64, spam: bool, score: i32) -> Member {
    Member {
        user,
        spam,
        score,
        reason: None,
        types: json!({}),
        labels: json!([]),
    }
}
fn stamp() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2023-11-14T22:13:20.1Z")
        .unwrap()
        .with_timezone(&Utc)
}
async fn insert_native(conn: &turso::Connection, rows: &[Member]) -> anyhow::Result<()> {
    let stamp = crate::db::turso_time::canonical_timestamp(stamp());
    conn.execute("BEGIN IMMEDIATE", ()).await?;
    let result=async{
        for r in rows {
            conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,first_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,member_status,is_admin,is_present,member_observed_at,first_joined_at,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_last_marked_at,spam_reason,spam_type,spam_types,spam_profile_labels) VALUES(?1,?2,?3,17,12,3,2,1,1,0,'member',0,1,?3,?3,0,?3,?3,?4,?5,2,?3,?6,'fixture',?7,?8)",turso::params![CHAT,r.user,stamp.as_str(),i64::from(r.spam),i64::from(r.score),r.reason.as_deref(),serde_json::to_string(&r.types)?,serde_json::to_string(&r.labels)?]).await?;
        }
        anyhow::Ok(())
    }.await;
    conn.execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }, ())
        .await?;
    result
}
async fn insert_pg(pool: &sqlx::PgPool, chat: i64, rows: &[Member]) -> anyhow::Result<()> {
    for r in rows {
        sqlx::query("INSERT INTO mcp_public.fixture_membership_source(chat_id,telegram_user_id,first_seen_at,first_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,member_status,is_admin,is_present,member_observed_at,first_joined_at,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_last_marked_at,spam_reason,spam_type,spam_types,spam_profile_labels) VALUES($1,$2,$3,17,12,3,2,1,1,0,'member',false,true,$3,$3,false,$3,$3,$4,$5,2,$3,$6,'fixture',$7,$8)")
        .bind(chat).bind(r.user).bind(stamp()).bind(r.spam).bind(r.score).bind(&r.reason).bind(sqlx::types::Json(&r.types)).bind(sqlx::types::Json(&r.labels)).execute(pool).await?;
    }
    Ok(())
}
async fn compare(server: &NativePublicMcpServer, pool: &sqlx::PgPool) -> anyhow::Result<Value> {
    let request = semantic::spammers_request(&server.catalog)?;
    let expected = query::page_json(query::select(pool, &server.catalog, request).await?);
    let native = server.call("moderation.list_spammers", &json!({})).await?;
    if native != expected {
        let pg_rows = expected["rows"].as_array().unwrap();
        let native_rows = native["rows"].as_array().unwrap();
        eprintln!(
            "synthetic membership row counts pg={} native={}, has_more pg={} native={}, cursor pg={} native={}",
            pg_rows.len(),
            native_rows.len(),
            expected["has_more"],
            native["has_more"],
            expected["next_cursor"],
            native["next_cursor"]
        );
        for (index, (pg, native)) in pg_rows.iter().zip(native_rows).enumerate() {
            let keys = pg
                .as_object()
                .unwrap()
                .keys()
                .chain(native.as_object().unwrap().keys())
                .collect::<std::collections::BTreeSet<_>>();
            for key in keys {
                if pg.get(key) != native.get(key) {
                    let short = |value: Option<&Value>| {
                        value.map(|v| anatase_engine_api::first_chars(&v.to_string(), 120))
                    };
                    eprintln!(
                        "synthetic membership row={index} field={key} pg={:?} native={:?}",
                        short(pg.get(key)),
                        short(native.get(key))
                    );
                }
            }
        }
        anyhow::bail!("scoped current historical page differs from canonical PG oracle");
    }
    Ok(expected)
}
pub(crate) async fn verify(
    server: &NativePublicMcpServer,
    conn: &turso::Connection,
    chat_id: i64,
) -> anyhow::Result<PublicCountOracle> {
    ensure!(chat_id == CHAT, "fixed synthetic membership scope");
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.username() == "shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "fresh isolated PG membership oracle required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    sqlx::query("CREATE SCHEMA mcp_public")
        .execute(&pool)
        .await?;
    let result=async{
        sqlx::raw_sql(r#"
          CREATE TABLE mcp_public.fixture_membership_source(
            chat_id bigint,created_at timestamptz,first_joined_at timestamptz,first_message_id integer,
            first_seen_at timestamptz,is_admin boolean,is_present boolean,is_spammer boolean,
            last_joined_at timestamptz,last_left_at timestamptz,last_message_id integer,last_seen_at timestamptz,
            link_count bigint,media_count bigint,member_observed_at timestamptz,member_status text,
            message_count bigint,reply_count bigint,reply_to_bot_count bigint,reply_to_channel_post_count bigint,
            spam_last_marked_at timestamptz,spam_message_count bigint,spam_profile_labels jsonb,
            spam_profile_note text,spam_reason text,spam_score integer,spam_type text,spam_types jsonb,
            telegram_user_id bigint,updated_at timestamptz,via_chat_folder_invite_link boolean
          );
          CREATE VIEW mcp_public.telegram_chat_users AS SELECT * FROM mcp_public.fixture_membership_source WHERE chat_id=-1004242;
        "#).execute(&pool).await?;
        // Imported fixture labels are mutable current data. Clear only the
        // synthetic scoped flags on this disposable owner; the same already
        // bound reader must still return a fresh membership snapshot.
        conn.execute("UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=? AND is_spammer=1",(CHAT,)).await?;
        let empty=compare(server,&pool).await?;
        ensure!(empty==json!({"rows":[],"next_cursor":null,"has_more":false}),"independent empty historical result");
        let primary=Member{
            reason:Some("я".repeat(8193)),
            types:json!({"plain":2,"oversize":"я".repeat(2050)}),
            labels:json!(["fixture",{"token":"private-fixture-sentinel","count":3}]),
            ..member(900000097,true,43)
        };
        let secondary=Member{
            labels:json!(["one","two"]),types:json!({"fixture":4}),..member(900000098,true,43)
        };
        let fixtures=vec![primary,secondary,member(900000099,false,99)];
        insert_native(conn,&fixtures).await?;
        insert_pg(&pool,CHAT,&fixtures).await?;
        insert_pg(&pool,CHAT-1,&[member(900000100,true,999)]).await?;
        let representative=compare(server,&pool).await?;
        let rows=representative["rows"].as_array().unwrap();
        ensure!(rows.len()==2 && rows[0]["telegram_user_id"]==900000097_i64 && rows[1]["telegram_user_id"]==900000098_i64,"canonical score/PK tie order or scope");
        ensure!(rows[0]["_truncated_fields"]==json!(["spam_types","spam_reason"]) && rows[0]["spam_types"]==json!({"_truncated":true}) && rows[0]["spam_reason"].as_str().is_some_and(|s|s.chars().count()==8192 && s.ends_with('…')) &&
            rows[0]["spam_profile_labels"][1]["token"]=="<redacted>" && !representative.to_string().contains("private-fixture-sentinel"),"reviewed text/json truncation or redaction mismatch");
        ensure!(rows[0]["created_at"]=="2023-11-14T22:13:20.1+00:00","canonical PG JSON timestamp fraction mismatch");
        // Test an unsupported decimal-scale shape without claiming parity:
        // the staged adapter refuses the whole page, never returns a lossy
        // or fabricated empty membership response. Restore the exact
        // synthetic row before comparing the bounded representative page.
        conn.execute("UPDATE telegram_chat_users SET spam_types='{\"fraction\":1.25}' WHERE chat_id=? AND telegram_user_id=900000098",(CHAT,)).await?;
        ensure!(server.call("moderation.list_spammers",&json!({})).await.is_err(),"unqualified fractional JSON escaped");
        conn.execute("UPDATE telegram_chat_users SET spam_types='{\"fixture\":4}' WHERE chat_id=? AND telegram_user_id=900000098",(CHAT,)).await?;
        let bulk=(0..101).map(|i|member(900001000+i,true,1)).collect::<Vec<_>>();
        insert_native(conn,&bulk).await?;
        insert_pg(&pool,CHAT,&bulk).await?;
        let capped=compare(server,&pool).await?;
        ensure!(capped["rows"].as_array().is_some_and(|r|r.len()==100) && capped["has_more"]==true && capped["next_cursor"]==query::encode_cursor(100),"canonical historical limit/cursor mismatch");
        Ok(vec![("moderation.list_spammers",json!({}),capped)])
    }.await;
    let cleanup=sqlx::raw_sql("DROP VIEW IF EXISTS mcp_public.telegram_chat_users; DROP TABLE IF EXISTS mcp_public.fixture_membership_source; DROP SCHEMA mcp_public;").execute(&pool).await;
    pool.close().await;
    cleanup?;
    result
}
