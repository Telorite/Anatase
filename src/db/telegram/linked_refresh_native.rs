//! Explicit test-only repository for existing configured linked-chat and alias
//! refresh semantics. No Bot API/network calls, production worker or fallback.
use super::{
    NATIVE_USER_PROFILES_DDL, NATIVE_USERNAME_ALIASES_DDL, TelegramPeerType,
    normalize_telegram_username,
};
use crate::db::username_aliases::{ResolvedTelegramPeer, TelegramUsernameResolution};
use crate::db::{
    turso_native::norm_ddl,
    turso_time::{canonical_timestamp, parse_canonical_timestamp},
};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::BTreeSet;
use turso::{Connection, transaction::TransactionBehavior};

// Exact native DDL already independently exercised in the unified migration.
pub(crate) const LINK_DDL: &str = "CREATE TABLE telegram_linked_chat_cache (
 source_channel_id INTEGER NOT NULL PRIMARY KEY, linked_chat_id INTEGER,
 observed_at TEXT NOT NULL, checked_at TEXT NOT NULL
)";
pub(crate) const LINK_INDEX: &str = "CREATE INDEX telegram_linked_chat_cache_fresh_idx ON telegram_linked_chat_cache(observed_at DESC) WHERE linked_chat_id IS NOT NULL";
const LINK_MAX_AGE: TimeDelta = TimeDelta::days(14);
const BOT_REFRESH_AGE: TimeDelta = TimeDelta::hours(12);
const ALIAS_MAX_AGE: TimeDelta = TimeDelta::hours(24);

struct LinkedRefreshRepository {
    db: turso::Database,
    configured_sources: BTreeSet<i64>,
}

fn now_text(now: DateTime<Utc>) -> Result<String> {
    let text = canonical_timestamp(now);
    ensure!(
        parse_canonical_timestamp(&text).is_some(),
        "unsupported refresh timestamp"
    );
    Ok(text)
}

fn cutoff(now: DateTime<Utc>, age: TimeDelta) -> Result<String> {
    now_text(
        now.checked_sub_signed(age)
            .context("refresh time underflow")?,
    )
}

async fn require_object(conn: &Connection, kind: &str, name: &str, ddl: &str) -> Result<()> {
    let mut rows = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type=? AND name=?",
            (kind, name),
        )
        .await?;
    let actual = rows
        .next()
        .await?
        .context("native link dependency missing")?
        .get::<String>(0)?;
    ensure!(
        rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(ddl),
        "incompatible native link dependency: {name}"
    );
    Ok(())
}

impl LinkedRefreshRepository {
    async fn from_database(db: turso::Database, configured_sources: BTreeSet<i64>) -> Result<Self> {
        let conn = db.connect()?;
        for (kind, name, ddl) in [
            ("table", "telegram_linked_chat_cache", LINK_DDL),
            ("index", "telegram_linked_chat_cache_fresh_idx", LINK_INDEX),
            (
                "table",
                "telegram_username_aliases",
                NATIVE_USERNAME_ALIASES_DDL,
            ),
            ("table", "telegram_user_profiles", NATIVE_USER_PROFILES_DDL),
        ] {
            require_object(&conn, kind, name, ddl).await?;
        }
        let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_linked_chat_cache','telegram_username_aliases','telegram_user_profiles') LIMIT 1",()).await?;
        ensure!(
            rows.next().await?.is_none(),
            "unexpected native refresh trigger"
        );
        drop(rows);
        // Existing imported timestamp format is a prerequisite for indexed text comparisons.
        for sql in [
            "SELECT observed_at,checked_at FROM telegram_linked_chat_cache",
            "SELECT observed_at,observed_at FROM telegram_username_aliases",
            "SELECT updated_at,updated_at FROM telegram_user_profiles",
        ] {
            let mut rows = conn.query(sql, ()).await?;
            while let Some(row) = rows.next().await? {
                for i in [0, 1] {
                    ensure!(
                        parse_canonical_timestamp(&row.get::<String>(i)?).is_some(),
                        "invalid native refresh time"
                    );
                }
            }
        }
        Ok(Self {
            db,
            configured_sources,
        })
    }

    fn require_source(&self, source_id: i64) -> Result<()> {
        ensure!(
            self.configured_sources.contains(&source_id),
            "source channel outside configured scope"
        );
        Ok(())
    }

    // Success with absent linked ID is authoritative. A failed request never
    // creates a row or changes the last success observation.
    async fn record_link_success(
        &self,
        source_id: i64,
        linked_id: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        self.require_source(source_id)?;
        let now = now_text(now)?;
        self.db.connect()?.execute("INSERT INTO telegram_linked_chat_cache(source_channel_id,linked_chat_id,observed_at,checked_at) VALUES(?1,?2,?3,?3) ON CONFLICT(source_channel_id) DO UPDATE SET linked_chat_id=excluded.linked_chat_id,observed_at=excluded.observed_at,checked_at=excluded.checked_at",(source_id,linked_id,now.as_str())).await?;
        Ok(())
    }
    async fn record_link_failure(&self, source_id: i64, now: DateTime<Utc>) -> Result<()> {
        self.require_source(source_id)?;
        let now = now_text(now)?;
        self.db
            .connect()?
            .execute(
                "UPDATE telegram_linked_chat_cache SET checked_at=?2 WHERE source_channel_id=?1",
                (source_id, now.as_str()),
            )
            .await?;
        Ok(())
    }
    async fn affiliated(
        &self,
        source_ids: &BTreeSet<i64>,
        now: DateTime<Utc>,
    ) -> Result<BTreeSet<i64>> {
        for &source in source_ids {
            self.require_source(source)?;
        }
        let conn = self.db.connect()?;
        read_affiliated_on(&conn, source_ids, now).await
    }

    // Bot API typed response must already be obtained for the configured
    // source/linked peer. This repo never resolves caller-supplied URLs.
    async fn replace_configured_aliases(
        &self,
        source: i64,
        peer: i64,
        kind: TelegramPeerType,
        usernames: &[String],
        now: DateTime<Utc>,
    ) -> Result<()> {
        self.require_source(source)?;
        let mut conn = self.db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        match kind {
            TelegramPeerType::Channel => {
                ensure!(peer == source, "configured channel response ID mismatch")
            }
            TelegramPeerType::Supergroup => {
                let mut rows=tx.query("SELECT 1 FROM telegram_linked_chat_cache WHERE source_channel_id=?1 AND linked_chat_id=?2 AND observed_at>=?3",(source,peer,cutoff(now,LINK_MAX_AGE)?)).await?;
                ensure!(
                    rows.next().await?.is_some(),
                    "linked peer not independently confirmed/fresh"
                );
            }
            _ => anyhow::bail!("invalid configured chat peer kind"),
        }
        replace_aliases(&tx, peer, kind, "configured_chat_refresh", usernames, now).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn known_bots_due(&self, now: DateTime<Utc>) -> Result<Vec<i64>> {
        let threshold = cutoff(now, BOT_REFRESH_AGE)?;
        let conn = self.db.connect()?;
        let mut rows=conn.query("SELECT profile.telegram_user_id FROM telegram_user_profiles profile WHERE profile.is_bot=1 AND profile.username IS NOT NULL AND NOT EXISTS (SELECT 1 FROM telegram_username_aliases alias WHERE alias.telegram_peer_id=profile.telegram_user_id AND alias.peer_type='bot' AND alias.source='known_bot_refresh' AND alias.is_active=1 AND alias.observed_at>=?1) ORDER BY profile.updated_at ASC LIMIT 32",(threshold,)).await?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await? {
            result.push(row.get::<i64>(0)?);
        }
        Ok(result)
    }
    async fn replace_known_bot_aliases(
        &self,
        peer: i64,
        usernames: &[String],
        now: DateTime<Utc>,
    ) -> Result<()> {
        let mut conn = self.db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut rows=tx.query("SELECT 1 FROM telegram_user_profiles WHERE telegram_user_id=? AND is_bot=1 AND username IS NOT NULL",(peer,)).await?;
        ensure!(rows.next().await?.is_some(), "not an observed known bot");
        drop(rows);
        replace_aliases(
            &tx,
            peer,
            TelegramPeerType::Bot,
            "known_bot_refresh",
            usernames,
            now,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
    async fn resolve(&self, name: &str, now: DateTime<Utc>) -> Result<TelegramUsernameResolution> {
        let Some(name) = normalize_telegram_username(name) else {
            return Ok(TelegramUsernameResolution::Unknown);
        };
        let conn = self.db.connect()?;
        resolve_current_alias_on(&conn, &name, now).await
    }
}

/// Shared test-only current linked-cache read on an already held connection.
/// The caller binds the set of operator-configured source IDs; never a URL.
pub(crate) async fn read_affiliated_on(
    conn: &Connection,
    source_ids: &BTreeSet<i64>,
    now: DateTime<Utc>,
) -> Result<BTreeSet<i64>> {
    let threshold = now
        .checked_sub_signed(LINK_MAX_AGE)
        .context("refresh time underflow")?;
    let mut ids = source_ids.clone();
    for &source in source_ids {
        let mut rows=conn.query("SELECT linked_chat_id,observed_at FROM telegram_linked_chat_cache WHERE source_channel_id=? AND linked_chat_id IS NOT NULL",(source,)).await?;
        if let Some(row) = rows.next().await? {
            let time = parse_canonical_timestamp(&row.get::<String>(1)?)
                .context("invalid native refresh time")?;
            if time >= threshold {
                ids.insert(row.get::<i64>(0)?);
            }
            ensure!(rows.next().await?.is_none(), "nonunique cached link");
        }
    }
    Ok(ids)
}

/// Current exact normalized alias lookup. Multiple rows for one peer/type
/// are one identity; differing identities are ambiguous, history excluded.
pub(crate) async fn resolve_current_alias_on(
    conn: &Connection,
    name: &str,
    now: DateTime<Utc>,
) -> Result<TelegramUsernameResolution> {
    let threshold = now
        .checked_sub_signed(ALIAS_MAX_AGE)
        .context("refresh time underflow")?;
    let mut rows=conn.query("SELECT telegram_peer_id,peer_type,observed_at,is_active FROM telegram_username_aliases WHERE username_normalized=?",(name,)).await?;
    let mut identities = BTreeSet::new();
    while let Some(row) = rows.next().await? {
        let active = row.get::<i64>(3)?;
        ensure!(matches!(active, 0 | 1), "invalid native alias active flag");
        let time = parse_canonical_timestamp(&row.get::<String>(2)?)
            .context("invalid native alias time")?;
        if active == 1 && time >= threshold {
            identities.insert((row.get::<i64>(0)?, row.get::<String>(1)?));
        }
    }
    Ok(match identities.len() {
        0 => TelegramUsernameResolution::Unknown,
        1 => {
            let (peer_id, peer_type) = identities.into_iter().next().unwrap();
            TelegramUsernameResolution::Unique(ResolvedTelegramPeer { peer_id, peer_type })
        }
        _ => TelegramUsernameResolution::Ambiguous,
    })
}

async fn replace_aliases(
    conn: &Connection,
    peer: i64,
    kind: TelegramPeerType,
    source: &'static str,
    usernames: &[String],
    now: DateTime<Utc>,
) -> Result<()> {
    let now = now_text(now)?;
    let usernames = usernames
        .iter()
        .filter_map(|u| normalize_telegram_username(u))
        .collect::<BTreeSet<_>>();
    // Same exact peer/type invalidation across all sources as PG.
    conn.execute("UPDATE telegram_username_aliases SET is_active=0 WHERE telegram_peer_id=?1 AND peer_type=?2",(peer,kind.as_str())).await?;
    for name in usernames {
        conn.execute("INSERT INTO telegram_username_aliases (username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES(?1,?2,?3,?4,?5,1) ON CONFLICT(username_normalized,telegram_peer_id,peer_type,source) DO UPDATE SET observed_at=excluded.observed_at,is_active=1",(name,peer,kind.as_str(),source,now.as_str())).await?;
    }
    Ok(())
}

#[tokio::test]
async fn staged_linked_refresh_scope_freshness_and_aliases() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("native.db");
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    for sql in [
        LINK_DDL,
        LINK_INDEX,
        NATIVE_USERNAME_ALIASES_DDL,
        NATIVE_USER_PROFILES_DDL,
    ] {
        conn.execute_batch(sql).await.unwrap();
    }
    let repo = LinkedRefreshRepository::from_database(
        db.clone(),
        BTreeSet::from([-1005555, -1005556, -1005557]),
    )
    .await
    .unwrap();
    let now = DateTime::parse_from_rfc3339("2026-01-15T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let old = now - TimeDelta::days(14);
    repo.record_link_success(-1005555, Some(-1004242), old)
        .await
        .unwrap();
    repo.record_link_success(-1005556, None, old).await.unwrap();
    repo.record_link_failure(-1005555, now).await.unwrap();
    repo.record_link_failure(-1005557, now).await.unwrap();
    assert_eq!(
        repo.affiliated(&BTreeSet::from([-1005555, -1005556, -1005557]), now)
            .await
            .unwrap(),
        BTreeSet::from([-1005555, -1005556, -1005557, -1004242])
    );
    assert_eq!(
        repo.affiliated(
            &BTreeSet::from([-1005555]),
            now + TimeDelta::microseconds(1)
        )
        .await
        .unwrap(),
        BTreeSet::from([-1005555])
    );
    assert!(repo.record_link_success(-1, Some(-2), now).await.is_err());
    assert!(
        repo.replace_configured_aliases(
            -1005555,
            -99,
            TelegramPeerType::Supergroup,
            &["otherpeer".into()],
            now
        )
        .await
        .is_err()
    );
    repo.replace_configured_aliases(
        -1005555,
        -1005555,
        TelegramPeerType::Channel,
        &[
            "@FixtureAlias".into(),
            "fixturealias".into(),
            "invalid!".into(),
        ],
        now,
    )
    .await
    .unwrap();
    repo.replace_configured_aliases(
        -1005555,
        -1004242,
        TelegramPeerType::Supergroup,
        &["fixturealias".into()],
        now,
    )
    .await
    .unwrap();
    assert_eq!(
        repo.resolve("fixturealias", now).await.unwrap(),
        TelegramUsernameResolution::Ambiguous
    );
    repo.replace_configured_aliases(-1005555, -1004242, TelegramPeerType::Supergroup, &[], now)
        .await
        .unwrap();
    assert_eq!(
        repo.resolve("fixturealias", now).await.unwrap(),
        TelegramUsernameResolution::Unique(ResolvedTelegramPeer {
            peer_id: -1005555,
            peer_type: "channel".into()
        })
    );
    assert_eq!(
        repo.resolve(
            "fixturealias",
            now + TimeDelta::hours(24) + TimeDelta::microseconds(1)
        )
        .await
        .unwrap(),
        TelegramUsernameResolution::Unknown
    );
    let time = now_text(now).unwrap();
    conn.execute("INSERT INTO telegram_user_profiles(telegram_user_id,username,is_bot,last_seen_at,updated_at,personal_channel_has_adult_links,profile_refresh_failure_count) VALUES(7001,'fixturebot',1,?1,?1,0,0)",(time,)).await.unwrap();
    assert_eq!(repo.known_bots_due(now).await.unwrap(), vec![7001]);
    assert!(
        repo.replace_known_bot_aliases(9999, &["fakebot".into()], now)
            .await
            .is_err()
    );
    repo.replace_known_bot_aliases(7001, &["fixturebot".into()], now)
        .await
        .unwrap();
    assert!(
        repo.known_bots_due(now + TimeDelta::hours(12))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        repo.known_bots_due(now + TimeDelta::hours(12) + TimeDelta::microseconds(1))
            .await
            .unwrap(),
        vec![7001]
    );
    repo.record_link_success(-1005555, None, now).await.unwrap();
    assert_eq!(
        repo.affiliated(&BTreeSet::from([-1005555]), now)
            .await
            .unwrap(),
        BTreeSet::from([-1005555])
    );
    drop(repo);
    drop(conn);
    drop(db);
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let reopened = LinkedRefreshRepository::from_database(db, BTreeSet::from([-1005555]))
        .await
        .unwrap();
    assert_eq!(
        reopened
            .affiliated(&BTreeSet::from([-1005555]), now)
            .await
            .unwrap(),
        BTreeSet::from([-1005555])
    );
}

/// Test-only staged actual Bot API read path. Native repository mutations
/// remain opt-in for this explicit configured scope and physical copied
/// database. No production worker or fallback is selected.
#[cfg(feature = "moderation")]
async fn refresh_native_configured(
    bot: &teloxide::Bot,
    repo: &LinkedRefreshRepository,
    now: DateTime<Utc>,
) -> Result<()> {
    use crate::features::url_relations::chat_username_observation;
    use teloxide::{prelude::Requester, types::ChatId};
    for &source in &repo.configured_sources {
        match bot.get_chat(ChatId(source)).await {
            Ok(chat) => {
                ensure!(
                    chat.id.0 == source && chat.is_channel(),
                    "invalid configured source response"
                );
                repo.record_link_success(source, chat.linked_chat_id(), now)
                    .await?;
                repo.replace_configured_aliases(
                    source,
                    source,
                    TelegramPeerType::Channel,
                    &chat_username_observation(&chat),
                    now,
                )
                .await?;
                if let Some(linked) = chat.linked_chat_id()
                    && let Ok(linked_chat) = bot.get_chat(ChatId(linked)).await
                {
                    ensure!(
                        linked_chat.id.0 == linked && linked_chat.is_supergroup(),
                        "invalid linked peer response"
                    );
                    repo.replace_configured_aliases(
                        source,
                        linked,
                        TelegramPeerType::Supergroup,
                        &chat_username_observation(&linked_chat),
                        now,
                    )
                    .await?;
                }
            }
            Err(_) => repo.record_link_failure(source, now).await?,
        }
    }
    for bot_id in repo.known_bots_due(now).await? {
        if let Ok(chat) = bot.get_chat(ChatId(bot_id)).await {
            ensure!(
                chat.id.0 == bot_id && chat.is_private(),
                "invalid known bot peer response"
            );
            repo.replace_known_bot_aliases(bot_id, &chat_username_observation(&chat), now)
                .await?;
        }
    }
    Ok(())
}

#[cfg(feature = "moderation")]
#[tokio::test]
#[ignore = "requires actual synthetic PG16 and immutable composite fixture; check-turso-linked-refresh.sh"]
async fn actual_imported_linked_refresh_postgres_native_differential() {
    use crate::{
        config::test_config,
        db::username_aliases::resolve_telegram_username,
        features::url_relations::{load_affiliated_peer_ids, refresh_configured_linked_chats},
    };
    use axum::{
        Json, Router,
        extract::State,
        http::{StatusCode, Uri},
        response::IntoResponse,
        routing::post,
    };
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use sqlx::PgPool;
    use std::{
        collections::BTreeMap,
        path::{Path, PathBuf},
        sync::{Arc, Mutex},
    };
    use teloxide::Bot;

    const MAIN: &str = "6f240bf2b6ae61ab21c4fc4f7ee4eafa249f9de168ea4b36b5d5e315b776d5a6";
    const WAL: &str = "01ce0b50ab16383b33b8d85aa5971ea36c0c7f1c453bc0ce287de7abd7d44c48";
    const LINK: i64 = -1004242;
    const A: i64 = -1005555;
    const B: i64 = -1005556;
    const C: i64 = -1005557;
    const KNOWN_BOT: i64 = 7104;
    fn hash(p: &Path) -> String {
        Sha256::digest(std::fs::read(p).unwrap())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
    fn wal(p: &Path) -> PathBuf {
        PathBuf::from(format!("{}-wal", p.display()))
    }
    let source = PathBuf::from(std::env::var("ANATASE_TEST_LINKED_REFRESH_DB").unwrap());
    assert_eq!(hash(&source), MAIN);
    assert_eq!(hash(&wal(&source)), WAL);
    let temp = tempfile::tempdir().unwrap();
    let copy = temp.path().join("linked.db");
    std::fs::copy(&source, &copy).unwrap();
    std::fs::copy(wal(&source), wal(&copy)).unwrap();
    let db = turso::Builder::new_local(copy.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let scope = BTreeSet::from([A, B, C]);
    let repo = LinkedRefreshRepository::from_database(db.clone(), scope.clone())
        .await
        .unwrap();

    let dsn = std::env::var("ANATASE_TEST_LINKED_REFRESH_PG_URL").unwrap();
    let u = url::Url::parse(&dsn).unwrap();
    assert_eq!(u.host_str(), Some("127.0.0.1"));
    assert_eq!(u.path(), "/linked_refresh_fixture");
    assert_eq!(u.username(), "postgres");
    assert_eq!(u.password(), Some("synthetic-local-only"));
    let pool = PgPool::connect(&dsn).await.unwrap();
    let identity:(i32,String,String,String)=sqlx::query_as("SELECT current_setting('server_version_num')::integer,datcollate,datctype,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()").fetch_one(&pool).await.unwrap();
    assert_eq!(
        identity,
        (
            160014,
            "en_US.utf8".into(),
            "en_US.utf8".into(),
            "2.36".into()
        )
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_linked_chat_cache")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_user_profiles")
            .fetch_one(&pool)
            .await
            .unwrap(),
        6
    );
    let mut cfg = test_config();
    cfg.discussion_chat_id = LINK;
    cfg.community.chats.get_mut("main").unwrap().id = LINK;
    cfg.community.first_comment.enabled = true;
    cfg.community.first_comment.routes = scope
        .iter()
        .map(|&id| crate::config_file::FirstCommentRoute {
            source_channel_id: id,
            discussion_chat: "main".into(),
            post_signature_marker: "fixture".into(),
            post_signature_aliases: vec![],
            blocked_post_terms: vec![],
            invite_label: "fixture".into(),
            invite_url_env: None,
            prompt_profile: None,
        })
        .collect();
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();

    #[derive(Default)]
    struct Mock {
        phase: u8,
        calls: Vec<i64>,
    }
    async fn get_chat(
        State(mock): State<Arc<Mutex<Mock>>>,
        uri: Uri,
        body: axum::body::Bytes,
    ) -> impl IntoResponse {
        assert_eq!(
            uri.path().rsplit('/').next().unwrap().to_ascii_lowercase(),
            "getchat"
        );
        let body: Value = serde_json::from_slice(&body).unwrap();
        let id = body["chat_id"].as_i64().unwrap();
        let mut state = mock.lock().unwrap();
        state.calls.push(id);
        let phase = state.phase;
        let failure = id == B || id == C || (id == A && phase == 1);
        if failure {
            return (
                StatusCode::BAD_REQUEST,
                Json(
                    json!({"ok":false,"error_code":400,"description":"Bad Request: chat not found"}),
                ),
            );
        }
        let gifts = json!({"unlimited_gifts":false,"limited_gifts":false,"unique_gifts":false,"premium_subscription":false});
        let result = match id {
            A => {
                json!({"id":A,"type":"channel","title":"Synthetic source","username":if phase==2 {"finalchannel"} else {"sharedalias"},"active_usernames":if phase==2 {vec!["finalchannel"]} else {vec!["SharedAlias","sourcealias"]},"linked_chat_id":if phase==0 {Some(LINK)} else {None},"max_reaction_count":0,"accepted_gift_types":gifts})
            }
            LINK => {
                json!({"id":LINK,"type":"supergroup","title":"Synthetic linked","username":"sharedalias","active_usernames":["linkedalias"],"max_reaction_count":0,"accepted_gift_types":gifts})
            }
            KNOWN_BOT => {
                json!({"id":KNOWN_BOT,"type":"private","first_name":"Synthetic bot","username":"newfixturebot","max_reaction_count":0,"accepted_gift_types":gifts})
            }
            _ => panic!("unexpected synthetic getChat identity {id}"),
        };
        (StatusCode::OK, Json(json!({"ok":true,"result":result})))
    }
    let mock = Arc::new(Mutex::new(Mock::default()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .fallback(post(get_chat))
        .with_state(mock.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let bot = Bot::with_client(
        "123456:fixture",
        reqwest::Client::builder().no_proxy().build().unwrap(),
    )
    .set_api_url(format!("http://{address}/").parse().unwrap());

    type Cache = (i64, Option<i64>);
    type Alias = (String, i64, String, String, bool);
    async fn pg_cache(pool: &PgPool) -> Vec<Cache> {
        sqlx::query_as("SELECT source_channel_id,linked_chat_id FROM telegram_linked_chat_cache ORDER BY source_channel_id").fetch_all(pool).await.unwrap()
    }
    async fn native_cache(db: &turso::Database) -> Vec<Cache> {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT source_channel_id,linked_chat_id FROM telegram_linked_chat_cache ORDER BY source_channel_id",()).await.unwrap();
        let mut out = vec![];
        while let Some(r) = rows.next().await.unwrap() {
            out.push((r.get(0).unwrap(), r.get(1).unwrap()));
        }
        out
    }
    async fn pg_aliases(pool: &PgPool) -> Vec<Alias> {
        let mut rows:Vec<Alias>=sqlx::query_as("SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases").fetch_all(pool).await.unwrap();
        rows.sort();
        rows
    }
    async fn native_aliases(db: &turso::Database) -> Vec<Alias> {
        let c = db.connect().unwrap();
        let mut rows=c.query("SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases ORDER BY 1,2,3,4",()).await.unwrap();
        let mut out = vec![];
        while let Some(r) = rows.next().await.unwrap() {
            out.push((
                r.get(0).unwrap(),
                r.get(1).unwrap(),
                r.get(2).unwrap(),
                r.get(3).unwrap(),
                r.get::<i64>(4).unwrap() != 0,
            ));
        }
        out.sort();
        out
    }
    async fn pg_times(pool: &PgPool) -> BTreeMap<i64, (DateTime<Utc>, DateTime<Utc>)> {
        sqlx::query_as::<_, (i64, DateTime<Utc>, DateTime<Utc>)>(
            "SELECT source_channel_id,observed_at,checked_at FROM telegram_linked_chat_cache",
        )
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(|(id, o, c)| (id, (o, c)))
        .collect()
    }
    async fn native_times(db: &turso::Database) -> BTreeMap<i64, (DateTime<Utc>, DateTime<Utc>)> {
        let c = db.connect().unwrap();
        let mut r = c
            .query(
                "SELECT source_channel_id,observed_at,checked_at FROM telegram_linked_chat_cache",
                (),
            )
            .await
            .unwrap();
        let mut out = BTreeMap::new();
        while let Some(row) = r.next().await.unwrap() {
            out.insert(
                row.get(0).unwrap(),
                (
                    parse_canonical_timestamp(&row.get::<String>(1).unwrap()).unwrap(),
                    parse_canonical_timestamp(&row.get::<String>(2).unwrap()).unwrap(),
                ),
            );
        }
        out
    }

    assert_eq!(pg_cache(&pool).await, native_cache(&db).await);
    assert_eq!(pg_aliases(&pool).await, native_aliases(&db).await);
    assert_eq!(pg_times(&pool).await, native_times(&db).await);
    let orig_pg = pg_times(&pool).await;
    let orig_native = native_times(&db).await;
    for phase in 0..3 {
        {
            let mut m = mock.lock().unwrap();
            m.phase = phase;
            m.calls.clear();
        }
        let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let prev_pg = pg_times(&pool).await;
        let prev_native = native_times(&db).await;
        refresh_configured_linked_chats(&bot, &pool, &cfg)
            .await
            .unwrap();
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let mut pg_calls = std::mem::take(&mut mock.lock().unwrap().calls);
        pg_calls.sort_unstable();
        refresh_native_configured(&bot, &repo, after).await.unwrap();
        let mut native_calls = std::mem::take(&mut mock.lock().unwrap().calls);
        native_calls.sort_unstable();
        assert_eq!(pg_calls, native_calls);
        // No real Telegram lookup: only explicit configured, independently
        // linked, and known observed bot IDs allowed by this exact fixture.
        let mut expected = vec![A, B, C];
        if phase == 0 {
            expected.extend([LINK, KNOWN_BOT]);
        }
        expected.sort_unstable();
        assert_eq!(pg_calls, expected);
        assert_eq!(pg_cache(&pool).await, native_cache(&db).await);
        assert_eq!(pg_aliases(&pool).await, native_aliases(&db).await);
        let pt = pg_times(&pool).await;
        let nt = native_times(&db).await;
        assert_eq!(pt[&B].0, orig_pg[&B].0);
        assert_eq!(nt[&B].0, orig_native[&B].0);
        assert!(!pt.contains_key(&C));
        assert!(!nt.contains_key(&C));
        for id in [A, B] {
            assert!(pt[&id].1 >= before && pt[&id].1 <= after);
            assert_eq!(nt[&id].1, after);
        }
        if phase == 1 {
            assert_eq!(pt[&A].0, prev_pg[&A].0);
            assert_eq!(nt[&A].0, prev_native[&A].0);
        } else {
            assert!(pt[&A].0 >= before && pt[&A].0 <= after);
            assert_eq!(nt[&A].0, after);
        }
        let pg_aff = load_affiliated_peer_ids(&pool, &cfg, LINK)
            .await
            .unwrap()
            .into_iter()
            .collect::<BTreeSet<_>>();
        let native_aff = repo.affiliated(&scope, after).await.unwrap();
        assert_eq!(pg_aff, native_aff);
        assert_eq!(
            native_aff,
            if phase < 2 {
                BTreeSet::from([A, B, C, LINK])
            } else {
                scope.clone()
            }
        );
        for name in [
            "sharedalias",
            "linkedalias",
            "sourcealias",
            "finalchannel",
            "newfixturebot",
            "fixturebot",
            "nonexistent",
        ] {
            assert_eq!(
                resolve_telegram_username(&pool, name).await.unwrap(),
                repo.resolve(name, after).await.unwrap(),
                "{name}"
            );
        }
        assert_eq!(
            repo.resolve("sharedalias", after).await.unwrap(),
            if phase < 2 {
                TelegramUsernameResolution::Ambiguous
            } else {
                TelegramUsernameResolution::Unique(ResolvedTelegramPeer {
                    peer_id: LINK,
                    peer_type: "supergroup".into(),
                })
            }
        );
    }
    server.abort();
    drop(repo);
    drop(db);
    let reopened = LinkedRefreshRepository::from_database(
        turso::Builder::new_local(copy.to_str().unwrap())
            .build()
            .await
            .unwrap(),
        scope.clone(),
    )
    .await
    .unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reopened.affiliated(&scope, now).await.unwrap(), scope);
    assert_eq!(
        reopened.resolve("finalchannel", now).await.unwrap(),
        TelegramUsernameResolution::Unique(ResolvedTelegramPeer {
            peer_id: A,
            peer_type: "channel".into()
        })
    );
    assert_eq!(hash(&source), MAIN);
    assert_eq!(hash(&wal(&source)), WAL);
    println!(
        "actual_imported_linked_refresh_pg_native=pass source_scope=3 success_failure_null=true alias_ambiguity=true known_bot_freshness=true immutable=true"
    );
}
