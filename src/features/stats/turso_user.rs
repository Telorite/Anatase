//! Staged resolved-user facts. All time-dependent reads use one caller-provided
//! snapshot observation instant; no current Telegram lookups or side effects.
use super::{TursoRankings, boolean, checked, timestamp};
use crate::{
    db::{membership::MembershipContext, username_aliases::normalize_username},
    features::stats::{
        repo::{self, ChatMemberSnapshot, ChatUserStats, TELEGRAM_SERVICE_USER_ID, UserProfile},
        types::UserModerationSummary,
    },
};
use anyhow::Context;
use chrono::{DateTime, Utc};
use turso::{Connection, Row};

const DETAILS: &[&str] = &[
    "telegram_user_profiles",
    "telegram_chat_users",
    "telegram_chat_member_snapshots",
    "telegram_messages",
];

/// Not a rendered report or public search DTO. Profile is restricted to users
/// with an observed relationship to this chat; a global-only profile must not
/// leak from a snapshot shared across multiple chats.
pub struct UserDetailFacts {
    pub profile: Option<UserProfile>,
    pub member: Option<ChatMemberSnapshot>,
    pub cached_stats: Option<ChatUserStats>,
    pub membership: MembershipContext,
    pub moderation: Option<UserModerationSummary>,
    pub post_comments: Option<i64>,
}

enum ParsedTarget {
    Direct(Option<i64>),
    Alias(String),
}
fn parsed_target(target: Option<&str>, fallback: Option<i64>) -> ParsedTarget {
    let Some(target) = target else {
        return ParsedTarget::Direct(fallback);
    };
    let clean = repo::clean_target_arg(target);
    if clean.is_empty() {
        return ParsedTarget::Direct(None);
    }
    if let Ok(id) = clean.parse::<i64>() {
        return ParsedTarget::Direct(Some(id));
    }
    normalize_username(clean).map_or(ParsedTarget::Direct(None), ParsedTarget::Alias)
}
impl TursoRankings {
    pub async fn resolve_user_id_at(
        &self,
        target: Option<&str>,
        reply_user_id: Option<i64>,
        as_of: DateTime<Utc>,
    ) -> anyhow::Result<Option<i64>> {
        let name = match parsed_target(target, reply_user_id) {
            ParsedTarget::Direct(value) => return Ok(value),
            ParsedTarget::Alias(name) => name,
        };
        let (_db, conn) = self
            .open(&["telegram_username_aliases", "telegram_chat_users"])
            .await?;
        let result = resolve_alias_current(&conn, self.scope_chat_id, &name, as_of).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }
    /// Recursive comment query is independently gated by cached history.
    pub async fn user_detail_facts_at(
        &self,
        user: i64,
        as_of: DateTime<Utc>,
        moderation: bool,
        include_recursive_post_comments: bool,
    ) -> anyhow::Result<UserDetailFacts> {
        let mut tables = DETAILS.to_vec();
        if moderation {
            tables.push("manual_moderation_actions");
        }
        let (_db, conn) = self.open(&tables).await?;
        let result = user_detail_facts_current(
            &conn,
            self.scope_chat_id,
            user,
            as_of,
            moderation,
            include_recursive_post_comments,
        )
        .await?;
        conn.execute("COMMIT", ()).await?;
        Ok(result)
    }
}
/// Caller owns exact selected schema, chat scope and read transaction.
pub(in crate::features::stats) async fn resolve_user_id_current(
    conn: &Connection,
    scope: i64,
    target: Option<&str>,
    fallback: Option<i64>,
    as_of: DateTime<Utc>,
) -> anyhow::Result<Option<i64>> {
    match parsed_target(target, fallback) {
        ParsedTarget::Direct(value) => Ok(value),
        ParsedTarget::Alias(name) => resolve_alias_current(conn, scope, &name, as_of).await,
    }
}
async fn resolve_alias_current(
    conn: &Connection,
    scope: i64,
    name: &str,
    as_of: DateTime<Utc>,
) -> anyhow::Result<Option<i64>> {
    let cutoff = as_of
        .checked_sub_signed(chrono::TimeDelta::hours(24))
        .context("alias cutoff underflow")?;
    let mut rows = conn.query(
            "SELECT telegram_peer_id,peer_type,observed_at FROM telegram_username_aliases WHERE username_normalized=?1 AND is_active=1",
            (name,)
        ).await?;
    let mut candidate = None;
    let mut ambiguous = false;
    while let Some(row) = rows.next().await? {
        if timestamp(&row.get::<String>(2)?)? < cutoff {
            continue;
        }
        let peer = (row.get::<i64>(0)?, row.get::<String>(1)?);
        if candidate.as_ref().is_some_and(|existing| existing != &peer) {
            ambiguous = true;
        }
        candidate = Some(peer);
    }
    drop(rows);
    let mut result = None;
    if !ambiguous
        && let Some((id, kind)) = candidate
        && kind == "user"
    {
        if exists(conn, "SELECT EXISTS(SELECT 1 FROM telegram_chat_users WHERE chat_id=?1 AND telegram_user_id=?2)", scope, id).await? {
                result = Some(id);
            }
    }
    Ok(result)
}
pub(in crate::features::stats) async fn user_has_scope(
    conn: &Connection,
    scope: i64,
    user: i64,
) -> anyhow::Result<bool> {
    exists(conn,"SELECT EXISTS(SELECT 1 FROM telegram_chat_users WHERE chat_id=?1 AND telegram_user_id=?2) OR EXISTS(SELECT 1 FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2) OR EXISTS(SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2)",scope,user).await
}
pub(in crate::features::stats) async fn user_detail_facts_current(
    conn: &Connection,
    scope: i64,
    user: i64,
    as_of: DateTime<Utc>,
    moderation: bool,
    include_recursive_post_comments: bool,
) -> anyhow::Result<UserDetailFacts> {
    let mut rows = conn.query(
            "SELECT first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,membership_first_confirmed_at IS NOT NULL FROM telegram_chat_users WHERE chat_id=?1 AND telegram_user_id=?2",
            (scope,user)
        ).await?;
    let cached = if let Some(row) = rows.next().await? {
        let first = optional_time(&row, 0)?;
        let last = optional_time(&row, 1)?;
        Some((
            ChatUserStats {
                first_seen_at: first,
                last_seen_at: last,
                first_message_id: row.get::<Option<i64>>(2)?.map(i32::try_from).transpose()?,
                last_message_id: row.get::<Option<i64>>(3)?.map(i32::try_from).transpose()?,
                first_seen_days_ago: first.map(|v| age_days(as_of, v)).transpose()?,
                last_seen_days_ago: last.map(|v| age_days(as_of, v)).transpose()?,
                messages: row.get(4)?,
                replies: row.get(5)?,
                links: row.get(6)?,
                media: row.get(7)?,
                replies_to_channel_posts: row.get(8)?,
                voices: 0,
            },
            boolean(&row, 9)?,
        ))
    } else {
        None
    };
    drop(rows);
    let mut rows = conn.query(
            "SELECT status,is_admin,is_present,observed_at,raw_json FROM telegram_chat_member_snapshots WHERE chat_id=?1 AND telegram_user_id=?2",
            (scope,user)
        ).await?;
    let member = if let Some(row) = rows.next().await? {
        Some(ChatMemberSnapshot {
            status: row.get(0)?,
            is_admin: boolean(&row, 1)?,
            is_present: boolean(&row, 2)?,
            observed_at: optional_time(&row, 3)?,
            written_tag: written_tag(row.get::<Option<String>>(4)?.as_deref())?,
        })
    } else {
        None
    };
    drop(rows);
    let membership = MembershipContext::from_snapshot(
        member.as_ref().map(|m| m.status.as_str()),
        member.as_ref().map(|m| m.is_present),
        cached.as_ref().is_some_and(|(_, confirmed)| *confirmed),
    );
    let scoped = cached.is_some()
        || member.is_some()
        || exists(
            conn,
            "SELECT EXISTS(SELECT 1 FROM telegram_messages WHERE chat_id=?1 AND user_id=?2)",
            scope,
            user,
        )
        .await?;
    let profile = if scoped {
        let mut rows = conn.query(
                "SELECT username,first_name,last_name,is_bot,bio,profile_photo_file_id,profile_photo_file_unique_id FROM telegram_user_profiles WHERE telegram_user_id=?1",
                (user,)
            ).await?;
        match rows.next().await? {
            Some(row) => Some(UserProfile {
                username: row.get(0)?,
                first_name: row.get(1)?,
                last_name: row.get(2)?,
                is_bot: boolean(&row, 3)?,
                bio: row.get(4)?,
                profile_photo_file_id: row.get(5)?,
                profile_photo_file_unique_id: row.get(6)?,
            }),
            None => None,
        }
    } else {
        None
    };
    let moderation = if moderation {
        Some(moderation_summary(conn, scope, user, as_of).await?)
    } else {
        None
    };
    let post_comments = if include_recursive_post_comments {
        Some(user_post_comments_current(conn, scope, user).await?)
    } else {
        None
    };
    Ok(UserDetailFacts {
        profile,
        member,
        cached_stats: cached.map(|(stats, _)| stats),
        membership,
        moderation,
        post_comments,
    })
}
pub(in crate::features::stats) async fn user_post_comments_current(
    conn: &Connection,
    scope: i64,
    user: i64,
) -> anyhow::Result<i64> {
    let mut rows = conn.query(r#"
             WITH RECURSIVE post_thread_messages(chat_id,message_id) AS (
                SELECT chat_id,message_id FROM telegram_messages WHERE chat_id=?1 AND source_channel_id IS NOT NULL
                UNION
                SELECT c.chat_id,c.message_id FROM telegram_messages c JOIN post_thread_messages p ON p.chat_id=c.chat_id AND p.message_id=c.reply_to_message_id
                WHERE c.chat_id=?1 AND c.source_channel_id IS NULL
             )
             SELECT count(*) FROM telegram_messages m WHERE m.chat_id=?1 AND m.user_id=?2
                AND m.source_channel_id IS NULL AND m.user_id<>?3
                AND NOT EXISTS(SELECT 1 FROM telegram_user_profiles p WHERE p.telegram_user_id=m.user_id AND p.is_bot=1)
                AND m.message_id IN (SELECT message_id FROM post_thread_messages)
            "#,(scope,user,TELEGRAM_SERVICE_USER_ID)).await?;
    Ok(rows
        .next()
        .await?
        .context("missing comment aggregate")?
        .get(0)?)
}

async fn exists(conn: &Connection, sql: &str, chat: i64, user: i64) -> anyhow::Result<bool> {
    let mut rows = conn.query(sql, (chat, user)).await?;
    boolean(&rows.next().await?.context("missing scope fact")?, 0)
}
fn optional_time(row: &Row, column: usize) -> anyhow::Result<Option<DateTime<Utc>>> {
    row.get::<Option<String>>(column)?
        .as_deref()
        .map(timestamp)
        .transpose()
}
fn age_days(as_of: DateTime<Utc>, seen: DateTime<Utc>) -> anyhow::Result<i64> {
    Ok(as_of
        .timestamp_micros()
        .checked_sub(seen.timestamp_micros())
        .context("age overflow")?
        .div_euclid(86_400_000_000))
}
fn written_tag(raw: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let value: serde_json::Value = serde_json::from_str(raw)?;
    for path in [
        "/custom_title",
        "/kind/custom_title",
        "/administrator/custom_title",
        "/owner/custom_title",
        "/member/custom_title",
        "/restricted/custom_title",
    ] {
        match value.pointer(path) {
            None | Some(serde_json::Value::Null) => (),
            Some(serde_json::Value::String(text)) if text.is_empty() => (),
            Some(serde_json::Value::String(text)) => return Ok(Some(text.clone())),
            _ => anyhow::bail!("unsupported non-string archived member title"),
        }
    }
    Ok(None)
}
async fn moderation_summary(
    conn: &Connection,
    chat: i64,
    user: i64,
    as_of: DateTime<Utc>,
) -> anyhow::Result<UserModerationSummary> {
    let mut rows=conn.query(
        "SELECT id,action,status,created_at,expires_at FROM manual_moderation_actions WHERE chat_id=?1 AND target_user_id=?2 AND action IN ('warn','mute','ban','auto_mute') AND status IN ('applied','unknown')",
        (chat,user)
    ).await?;
    let mut summary = UserModerationSummary::default();
    let mut selected = None;
    while let Some(row) = rows.next().await? {
        let expiry = optional_time(&row, 4)?;
        if expiry.is_some_and(|expiry| expiry <= as_of) {
            continue;
        }
        let action: String = row.get(1)?;
        let status: String = row.get(2)?;
        if action == "warn" {
            if status == "applied" {
                summary.active_warnings = checked(summary.active_warnings, 1)?;
            }
        } else if status == "unknown" {
            summary.unknown_restriction = true;
        } else {
            let created = timestamp(&row.get::<String>(3)?)?;
            let id: i64 = row.get(0)?;
            let key = (created, id);
            if selected.is_none_or(|old| key > old) {
                selected = Some(key);
                summary.active_restriction = Some(action);
                summary.restriction_expires_at = expiry;
            }
        }
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::Builder;

    #[test]
    fn exact_age_floor_and_member_title_precedence() -> anyhow::Result<()> {
        let now = timestamp("2026-03-10T00:00:00.123456Z")?;
        assert_eq!(age_days(now, timestamp("2026-03-09T00:00:00.123456Z")?)?, 1);
        assert_eq!(age_days(now, timestamp("2026-03-09T00:00:00.123457Z")?)?, 0);
        assert_eq!(
            age_days(now, timestamp("2026-03-10T00:00:00.123457Z")?)?,
            -1
        );
        assert_eq!(written_tag(Some(r#"{"custom_title":"","kind":{"custom_title":"title"},"administrator":{"custom_title":"later"}}"#))?.as_deref(),Some("title"));
        assert_eq!(
            written_tag(Some(r#"{"owner":{"custom_title":null}}"#))?,
            None
        );
        assert!(written_tag(Some(r#"{"custom_title":{"unexpected":1}}"#)).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn native_scoped_user_facts_alias_expiry_and_optional_paths() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("users.db");
        let db = Builder::new_local(path.to_str().context("test path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
          CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
          CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,username TEXT,first_name TEXT,last_name TEXT,is_bot INTEGER,bio TEXT,profile_photo_file_id TEXT,profile_photo_file_unique_id TEXT);
          CREATE TABLE telegram_chat_users(chat_id INTEGER,telegram_user_id INTEGER,first_seen_at TEXT,last_seen_at TEXT,first_message_id INTEGER,last_message_id INTEGER,message_count INTEGER,reply_count INTEGER,link_count INTEGER,media_count INTEGER,reply_to_channel_post_count INTEGER,membership_first_confirmed_at TEXT,PRIMARY KEY(chat_id,telegram_user_id));
          CREATE TABLE telegram_chat_member_snapshots(chat_id INTEGER,telegram_user_id INTEGER,status TEXT,is_admin INTEGER,is_present INTEGER,observed_at TEXT,raw_json TEXT,PRIMARY KEY(chat_id,telegram_user_id));
          CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,reply_to_message_id INTEGER,PRIMARY KEY(chat_id,message_id));
          CREATE TABLE telegram_username_aliases(username_normalized TEXT,telegram_peer_id INTEGER,peer_type TEXT,observed_at TEXT,is_active INTEGER);
          CREATE TABLE manual_moderation_actions(id INTEGER PRIMARY KEY,chat_id INTEGER,target_user_id INTEGER,action TEXT,status TEXT,created_at TEXT,expires_at TEXT);
          INSERT INTO telegram_user_profiles VALUES(10,'fixture','Human',NULL,0,'bio',NULL,NULL),(20,'foreign','Foreign',NULL,0,NULL,NULL,NULL),(40,NULL,'Bot',NULL,1,NULL,NULL,NULL);
          INSERT INTO telegram_chat_users VALUES
           (-42,10,'2026-03-09T00:00:00.123456Z','2026-03-10T00:00:00.123457Z',5,6,2,1,1,0,1,'2026-03-01T00:00:00Z'),
           (-43,20,NULL,NULL,NULL,NULL,0,0,0,0,0,NULL);
          INSERT INTO telegram_chat_member_snapshots VALUES(-42,10,'left',0,0,'2026-03-08T00:00:00Z','{"custom_title":"","member":{"custom_title":"tag"}}'),(-43,20,'member',0,1,NULL,'{}');
          INSERT INTO telegram_messages VALUES
           (-42,1,20,-999,NULL),(-42,2,10,NULL,1),(-42,3,10,NULL,2),(-42,4,40,NULL,2),(-42,5,10,NULL,6),(-42,6,10,NULL,5),
           (-43,1,10,NULL,2),(-43,2,10,-999,NULL);
          INSERT INTO telegram_username_aliases VALUES
           ('fixture',10,'user','2026-03-09T00:00:00.123456Z',1),
           ('fixture',10,'user','2026-03-10T00:00:00Z',1),
           ('fixture',20,'user','2026-03-09T00:00:00.123455Z',1),
           ('fixture',20,'user','2026-03-10T00:00:00Z',0),
           ('ambiguous',10,'user','2026-03-10T00:00:00Z',1),
           ('ambiguous',10,'bot','2026-03-10T00:00:00Z',1),
           ('stale',10,'user','2026-03-09T00:00:00.123455Z',1),
           ('foreign',20,'user','2026-03-10T00:00:00Z',1);
          INSERT INTO manual_moderation_actions VALUES
           (1,-42,10,'warn','applied','2026-03-08T00:00:00Z','2026-03-10T00:00:00.123456Z'),
           (2,-42,10,'warn','applied','2026-03-08T00:00:00Z','2026-03-10T00:00:00.123457Z'),
           (3,-42,10,'warn','applied','2026-03-08T00:00:00Z',NULL),
           (4,-42,10,'mute','unknown','2026-03-08T00:00:00Z',NULL),
           (5,-42,10,'ban','applied','2026-03-09T00:00:00Z',NULL),
           (6,-42,10,'auto_mute','applied','2026-03-09T00:00:00Z','2026-03-11T00:00:00Z'),
           (7,-43,10,'warn','applied','2026-03-08T00:00:00Z',NULL);
        "#).await?;
        let snapshot = "b".repeat(64);
        let schema = serde_json::to_string(
            &DETAILS
                .iter()
                .copied()
                .chain(["telegram_username_aliases", "manual_moderation_actions"])
                .map(|name| serde_json::json!({"schema":"public","name":name}))
                .collect::<Vec<_>>(),
        )?;
        conn.execute("INSERT INTO _turso_migration_meta VALUES('snapshot_id',?1),('last_change_seq','9'),('snapshot_schema_json',?2)",(snapshot.as_str(),schema.as_str())).await?;
        drop(conn);
        drop(db);
        let reader = TursoRankings::from_audited_snapshot(&path, -42, &snapshot, 9)?;
        let at = timestamp("2026-03-10T00:00:00.123456Z")?;
        assert_eq!(
            reader.resolve_user_id_at(None, Some(99), at).await?,
            Some(99)
        );
        assert_eq!(
            reader.resolve_user_id_at(Some("@@@"), Some(99), at).await?,
            None
        );
        assert_eq!(
            reader.resolve_user_id_at(Some("@10"), None, at).await?,
            Some(10)
        );
        assert_eq!(
            reader
                .resolve_user_id_at(Some(" @Fixture "), None, at)
                .await?,
            Some(10)
        );
        for name in ["ambiguous", "stale", "foreign", "unknown"] {
            assert_eq!(
                reader.resolve_user_id_at(Some(name), Some(99), at).await?,
                None
            );
        }
        let facts = reader.user_detail_facts_at(10, at, true, true).await?;
        assert_eq!(
            facts.profile.context("profile")?.first_name.as_deref(),
            Some("Human")
        );
        assert_eq!(
            facts.member.context("member")?.written_tag.as_deref(),
            Some("tag")
        );
        assert_eq!(facts.membership, MembershipContext::FormerMember);
        let cached = facts.cached_stats.context("cache")?;
        assert_eq!(
            (
                cached.messages,
                cached.first_seen_days_ago,
                cached.last_seen_days_ago
            ),
            (2, Some(1), Some(-1))
        );
        assert_eq!(facts.post_comments, Some(2));
        let moderation = facts.moderation.context("moderation")?;
        assert_eq!(moderation.active_warnings, 2);
        assert!(moderation.unknown_restriction);
        assert_eq!(moderation.active_restriction.as_deref(), Some("auto_mute"));
        let facts = reader.user_detail_facts_at(99, at, false, false).await?;
        assert!(facts.profile.is_none() && facts.member.is_none() && facts.cached_stats.is_none());
        assert_eq!(facts.membership, MembershipContext::Unknown);
        assert!(facts.moderation.is_none() && facts.post_comments.is_none());
        // Foreign-only user has another chat's cached stats and member row. It
        // is not a globally exposed profile; the source-channel row above does
        // provide scoped observation, so use a separate user with none.
        let db = Builder::new_local(path.to_str().context("test path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,first_name,is_bot) VALUES(99,'unrelated global profile',0)",()).await?;
        conn.execute(
            "UPDATE _turso_migration_meta SET value=?1 WHERE key='snapshot_schema_json'",
            (serde_json::to_string(
                &DETAILS
                    .iter()
                    .map(|name| serde_json::json!({"schema":"public","name":name}))
                    .collect::<Vec<_>>(),
            )?,),
        )
        .await?;
        drop(conn);
        drop(db);
        let facts = reader.user_detail_facts_at(99, at, false, false).await?;
        assert!(facts.profile.is_none());
        assert!(
            reader
                .user_detail_facts_at(10, at, true, false)
                .await
                .is_err()
        );
        assert!(
            reader
                .resolve_user_id_at(Some("fixture"), None, at)
                .await
                .is_err()
        );
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires isolated synthetic PostgreSQL and audited native import"]
    async fn audited_pg_user_details_resolved_facts_and_scope_difference() -> anyhow::Result<()> {
        let source = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let url = url::Url::parse(&source)?;
        anyhow::ensure!(
            url.scheme() == "postgres"
                && url.host_str() == Some("127.0.0.1")
                && url.path() == "/anatase_shadow_probe"
                && url.port().is_some()
                && url.query().is_none(),
            "isolated synthetic fixture required"
        );
        let cli = std::env::var("ANATASE_TEST_MIGRATION_BIN")?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&source)
            .await?;
        let base = (uuid::Uuid::new_v4().as_u128() % 1_000_000_000) as i64 + 8_000_000_000;
        let chat = -400_000_000_000 - base;
        let foreign = chat - 1;
        let user = base;
        let other = user + 1;
        let alias = format!("fixture_{base}");
        let ambiguity = format!("ambiguity_{base}");
        let stale = format!("stale_{base}");
        let foreign_alias = format!("foreign_{base}");
        let at: DateTime<Utc> = sqlx::query_scalar("select now()").fetch_one(&pool).await?;
        let result=async {
            for id in [user,other] {
                sqlx::query("insert into telegram_user_profiles(telegram_user_id,first_name,bio,is_bot) values($1,'Fixture','Synthetic',false)").bind(id).execute(&pool).await?;
            }
            // Age calculations remain in the same whole-day buckets during
            // this small snapshot/export. Exact µs boundary cases are native.
            sqlx::query("insert into telegram_chat_users(chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,membership_first_confirmed_at,membership_last_confirmed_at) values($1,$2,$3::timestamptz-interval '2 days 12 hours',$3::timestamptz-interval '12 hours',1,3,2,1,1,0,1,$3::timestamptz-interval '5 days',$3::timestamptz-interval '4 days')").bind(chat).bind(user).bind(at).execute(&pool).await?;
            sqlx::query("insert into telegram_chat_users(chat_id,telegram_user_id) values($1,$2)").bind(foreign).bind(other).execute(&pool).await?;
            sqlx::query("insert into telegram_chat_member_snapshots(chat_id,telegram_user_id,status,is_admin,is_present,observed_at,raw_json) values($1,$2,'left',false,false,$3,$4)").bind(chat).bind(user).bind(at).bind(serde_json::json!({"custom_title":"","member":{"custom_title":"tag"}})).execute(&pool).await?;
            for (name,id,kind,old,enabled) in [
                (&alias,user,"user",false,true),(&alias,other,"user",true,true),
                (&ambiguity,user,"user",false,true),(&ambiguity,user,"bot",false,true),
                (&stale,user,"user",true,true),(&foreign_alias,other,"user",false,true),
            ] {
                let observed=if old{at-chrono::TimeDelta::hours(25)}else{at-chrono::TimeDelta::hours(1)};
                sqlx::query("insert into telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) values($1,$2,$3,'user_update',$4,$5)").bind(name).bind(id).bind(kind).bind(observed).bind(enabled).execute(&pool).await?;
            }
            for (scope,mid,uid,channel,reply) in [(chat,1_i32,user,Some(chat-2),None),(chat,2,user,None,Some(1)),(chat,3,user,None,Some(2)),(foreign,1,other,None,None)] {
                sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,created_at,source_channel_id,source_message_id,reply_to_message_id) values($1,$2,$3,'fixture',$4,$5,$6,$7)").bind(scope).bind(mid).bind(uid).bind(at).bind(channel).bind(channel.map(|_|mid)).bind(reply).execute(&pool).await?;
            }
            for (ordinal,(action,status,expiry)) in [
                ("warn","applied",Some(at-chrono::TimeDelta::hours(1))),
                ("warn","applied",Some(at+chrono::TimeDelta::hours(2))),
                ("warn","applied",None),
                ("mute","unknown",None),
                ("ban","applied",Some(at+chrono::TimeDelta::days(1))),
            ].into_iter().enumerate() {
                let batch:i64=sqlx::query_scalar("insert into manual_moderation_batches(chat_id,actor_user_id,source_message_id,command) values($1,$2,$3,'fixture') returning id").bind(chat).bind(user).bind(i32::try_from(99+ordinal)?).fetch_one(&pool).await?;
                sqlx::query("insert into manual_moderation_actions(batch_id,chat_id,target_user_id,actor_user_id,action,status,created_at,expires_at) values($1,$2,$3,$3,$4,$5,$6,$7)").bind(batch).bind(chat).bind(user).bind(action).bind(status).bind(at-chrono::TimeDelta::days(2)).bind(expiry).execute(&pool).await?;
            }
            let tmp=tempfile::tempdir()?;
            let a=|args:&[&str]|->anyhow::Result<String>{
                let output=std::process::Command::new(&cli).env_clear().env("DATABASE_URL",&source).args(args).output()?;
                anyhow::ensure!(output.status.success(),"synthetic user detail migration {} failed",args[0]);
                Ok(String::from_utf8(output.stdout)?)
            };
            let tables=DETAILS.iter().copied().chain(["telegram_username_aliases","manual_moderation_batches","manual_moderation_actions"]);
            let flags=tables.flat_map(|table|["--table",table]).collect::<Vec<_>>();
            a(&[&["install-capture"][..],&flags].concat())?;
            let snapshot=tmp.path().join("details.jsonl");
            let shadow=tmp.path().join("details.db");
            let receipt=a(&[&["export","--out",snapshot.to_str().context("snapshot path")?][..],&flags].concat())?;
            let identity=receipt.split_whitespace().find_map(|s|s.strip_prefix("id=")).context("snapshot identity")?;
            let capture_seq=receipt.split_whitespace().find_map(|s|s.strip_prefix("watermark=")).context("snapshot watermark")?.parse::<i64>()?;
            let target=["--snapshot",snapshot.to_str().context("snapshot path")?,"--turso-path",shadow.to_str().context("shadow path")?];
            a(&[&["import"][..],&target].concat())?;
            anyhow::ensure!(a(&[&["audit"][..],&target].concat())?.contains("audit ok=true"),"source audit failed");
            let read=TursoRankings::from_audited_snapshot(&shadow,chat,identity,capture_seq)?;
            for target in [None,Some(alias.as_str()),Some(ambiguity.as_str()),Some(stale.as_str()),Some(foreign_alias.as_str()),Some("@@@")] {
                assert_eq!(read.resolve_user_id_at(target,Some(user),at).await?,repo::resolve_user_id(&pool,chat,target,Some(user)).await?);
            }
            let actual=read.user_detail_facts_at(user,at,true,true).await?;
            let profile=repo::user_profile(&pool,user).await?.context("PG profile")?;
            let member=repo::chat_member_snapshot(&pool,chat,user).await?.context("PG member")?;
            let cached=repo::chat_user_stats(&pool,chat,user).await?.context("PG cache")?;
            let summary=repo::user_moderation_summary(&pool,chat,user).await?;
            // Debug of the source DTOs is exact field-by-field here and
            // contains only synthetic data. No production data is printed.
            assert_eq!(format!("{:?}",actual.profile),format!("{:?}",Some(profile)));
            assert_eq!(format!("{:?}",actual.member),format!("{:?}",Some(member.clone())));
            assert_eq!(format!("{:?}",actual.cached_stats),format!("{:?}",Some(cached)));
            assert_eq!(actual.membership,crate::db::membership::load_membership_context(&pool,chat,user,Some(&member.status),Some(member.is_present)).await?);
            assert_eq!(actual.post_comments,Some(repo::user_post_comment_count(&pool,chat,user).await?));
            let moderation=actual.moderation.context("native moderation")?;
            assert_eq!((moderation.active_restriction,moderation.restriction_expires_at,moderation.active_warnings,moderation.unknown_restriction),(summary.active_restriction,summary.restriction_expires_at,summary.active_warnings,summary.unknown_restriction));
            // A global-only profile must be noted as a product contract
            // difference. Do not silently adopt PG's cross-chat profile path.
            assert!(repo::user_profile(&pool,other).await?.is_some());
            let other_facts=read.user_detail_facts_at(other,at,false,false).await?;
            assert!(other_facts.profile.is_none() && other_facts.member.is_none() && other_facts.cached_stats.is_none());
            eprintln!("synthetic scoped global-only profile: PG present, native absent (not serving)");
            anyhow::Ok(())
        }.await;
        sqlx::query("delete from manual_moderation_actions where chat_id=$1")
            .bind(chat)
            .execute(&pool)
            .await?;
        sqlx::query("delete from manual_moderation_batches where chat_id=$1")
            .bind(chat)
            .execute(&pool)
            .await?;
        for table in [
            "telegram_messages",
            "telegram_chat_users",
            "telegram_chat_member_snapshots",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "delete from {table} where chat_id=any($1)"
            )))
            .bind(vec![chat, foreign])
            .execute(&pool)
            .await?;
        }
        sqlx::query("delete from telegram_username_aliases where telegram_peer_id=any($1)")
            .bind(vec![user, other])
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_user_profiles where telegram_user_id=any($1)")
            .bind(vec![user, other])
            .execute(&pool)
            .await?;
        result
    }
}
