//! Осторожные связи для уже разобранных ссылок Telegram.
//! Username разрешаются только по свежим локальным снимкам.

pub use crate::db::username_aliases::{
    ResolvedTelegramPeer, TelegramUsernameResolution, resolve_telegram_username,
};
use crate::db::username_aliases::{normalize_username, resolve_current_username_aliases};

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use teloxide::{
    prelude::{Bot, Requester},
    types::{ChatFullInfo, ChatId},
};
use teloxide_url::{
    Found, Kind, Source, TelegramLink, TelegramPeer, find_urls, parse_telegram_link,
};

use crate::features::jobs::worker::{WorkerId, WorkerSupervisor, run_interval_worker};
use crate::features::url_feeds::FeedSnapshot;
use crate::{
    config::Config,
    db::{
        membership::MembershipContext,
        telegram::{TelegramPeerType, replace_current_telegram_username_aliases},
        url_evidence::QrUrlRelation,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkRelation {
    CurrentMember,
    FormerMember,
    BannedMember,
    AffiliatedChannel,
    KnownExternal,
    Unresolved,
}

#[derive(Clone, Copy)]
enum UsernameLinkKind {
    Any,
    Bot,
    Chat,
}

type LinkedUserSnapshot = (
    i64,
    Option<String>,
    Option<bool>,
    bool,
    bool,
    Option<String>,
);

pub struct RelationContext<'a> {
    pub chat_id: i64,
    /// ID из настроенных маршрутов первых комментариев и отдельно
    /// подтверждённых через Bot API значений `linked_chat_id`.
    pub affiliated_channels: &'a HashSet<i64>,
    /// Членство учитывается только для совпадающего явного числового ID.
    pub user_membership: Option<(u64, MembershipContext)>,
}

/// Настроенные пары чата обсуждений и канала известны без вызова Bot API.
/// Связанные чаты вызывающая сторона добавляет только после проверки API.
pub fn configured_affiliated_channels(config: &Config, chat_id: i64) -> HashSet<i64> {
    config
        .first_comment_route_for_chat(chat_id)
        .map(|route| route.source_channel_id)
        .collect()
}

const LINKED_CHAT_CACHE_MAX_AGE_SECONDS: i64 = 14 * 24 * 60 * 60;
const LINKED_CHAT_REFRESH_INTERVAL: Duration = Duration::from_secs(12 * 60 * 60);

/// Only configured source channel IDs and independently observed known bots
/// enter this worker. No URL/username lookup or implicit DB fallback.
pub(crate) fn configured_refresh_sources(config: &Config) -> BTreeSet<i64> {
    config
        .community
        .first_comment
        .routes
        .iter()
        .map(|route| route.source_channel_id)
        .collect()
}

/// The selected repository is established before registering the worker.
/// Native scope/layout selection does not confer runtime admission.
#[derive(Clone, Copy)]
enum LinkedRefreshStore<'a> {
    Postgres(&'a PgPool),
    #[cfg(feature = "turso-ops")]
    Native(&'a crate::db::telegram::linked_refresh_native::LinkedRefreshRepository),
}

#[derive(Clone, Copy)]
enum LinkObservation {
    Verified(Option<i64>),
    Unavailable,
}

impl LinkedRefreshStore<'_> {
    fn require_scope(self, sources: &BTreeSet<i64>) -> anyhow::Result<()> {
        #[cfg(not(feature = "turso-ops"))]
        let _ = sources;
        match self {
            Self::Postgres(_) => Ok(()),
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => {
                anyhow::ensure!(
                    repo.configured_sources() == sources,
                    "linked refresh scope mismatch"
                );
                Ok(())
            }
        }
    }

    async fn record_link(
        self,
        source: i64,
        observation: LinkObservation,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        #[cfg(not(feature = "turso-ops"))]
        let _ = now;
        match self {
            Self::Postgres(pool) => {
                if let LinkObservation::Verified(linked) = observation {
                    sqlx::query(
                        r#"insert into public.telegram_linked_chat_cache
                               (source_channel_id, linked_chat_id, observed_at, checked_at)
                           values ($1, $2, now(), now())
                           on conflict (source_channel_id) do update set
                               linked_chat_id = excluded.linked_chat_id,
                               observed_at = excluded.observed_at,
                               checked_at = excluded.checked_at"#,
                    )
                    .bind(source)
                    .bind(linked)
                    .execute(pool)
                    .await?;
                } else {
                    // A transient API error never erases a verified association.
                    sqlx::query("update public.telegram_linked_chat_cache set checked_at = now() where source_channel_id = $1")
                        .bind(source).execute(pool).await?;
                }
                Ok(())
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => match observation {
                LinkObservation::Verified(linked) => {
                    repo.record_link_success(source, linked, now).await
                }
                LinkObservation::Unavailable => repo.record_link_failure(source, now).await,
            },
        }
    }

    async fn configured_aliases(
        self,
        source: i64,
        chat: &ChatFullInfo,
        kind: TelegramPeerType,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        #[cfg(not(feature = "turso-ops"))]
        let _ = (source, now);
        let usernames = chat_username_observation(chat);
        match self {
            Self::Postgres(pool) => {
                replace_current_telegram_username_aliases(
                    pool,
                    chat.id.0,
                    kind,
                    "configured_chat_refresh",
                    &usernames,
                )
                .await
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => {
                repo.replace_configured_aliases(source, chat.id.0, kind, &usernames, now)
                    .await
            }
        }
    }

    async fn known_bots_due(self, now: DateTime<Utc>) -> anyhow::Result<Vec<i64>> {
        #[cfg(not(feature = "turso-ops"))]
        let _ = now;
        match self {
            Self::Postgres(pool) => Ok(sqlx::query_scalar(
                r#"select profile.telegram_user_id
                     from public.telegram_user_profiles profile
                    where profile.is_bot and profile.username is not null
                      and not exists (
                            select 1 from public.telegram_username_aliases alias
                             where alias.telegram_peer_id = profile.telegram_user_id
                               and alias.peer_type = 'bot'
                               and alias.source = 'known_bot_refresh'
                               and alias.is_active
                               and alias.observed_at >= now() - interval '12 hours'
                      )
                    order by profile.updated_at asc
                    limit $1"#,
            )
            .bind(32_i64)
            .fetch_all(pool)
            .await?),
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => repo.known_bots_due(now).await,
        }
    }

    async fn known_bot_aliases(
        self,
        chat: &ChatFullInfo,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        #[cfg(not(feature = "turso-ops"))]
        let _ = now;
        let usernames = chat_username_observation(chat);
        match self {
            Self::Postgres(pool) => {
                // Preserve the existing PG per-bot best-effort write policy.
                if let Err(error) = replace_current_telegram_username_aliases(
                    pool,
                    chat.id.0,
                    TelegramPeerType::Bot,
                    "known_bot_refresh",
                    &usernames,
                )
                .await
                {
                    tracing::warn!(bot_id = chat.id.0, %error, "failed to store known bot username aliases");
                }
                Ok(())
            }
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => {
                repo.replace_known_bot_aliases(chat.id.0, &usernames, now)
                    .await
            }
        }
    }
}

/// A single real Bot API orchestration for both repositories. Typed response
/// identity and peer kind are checked before any write, even on PostgreSQL.
async fn refresh_linked_chats_with(
    bot: &Bot,
    store: LinkedRefreshStore<'_>,
    sources: &BTreeSet<i64>,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    store.require_scope(sources)?;
    for &source_id in sources {
        match bot.get_chat(ChatId(source_id)).await {
            Ok(chat) => {
                anyhow::ensure!(
                    chat.id.0 == source_id && chat.is_channel(),
                    "invalid configured source response"
                );
                store
                    .record_link(
                        source_id,
                        LinkObservation::Verified(chat.linked_chat_id()),
                        now,
                    )
                    .await?;
                store
                    .configured_aliases(source_id, &chat, TelegramPeerType::Channel, now)
                    .await?;
                if let Some(linked_chat_id) = chat.linked_chat_id() {
                    match bot.get_chat(ChatId(linked_chat_id)).await {
                        Ok(linked_chat) => {
                            anyhow::ensure!(
                                linked_chat.id.0 == linked_chat_id && linked_chat.is_supergroup(),
                                "invalid linked peer response"
                            );
                            store
                                .configured_aliases(
                                    source_id,
                                    &linked_chat,
                                    TelegramPeerType::Supergroup,
                                    now,
                                )
                                .await?;
                        }
                        Err(error) => {
                            tracing::warn!(linked_chat_id, %error, "failed to refresh configured Telegram linked-chat aliases")
                        }
                    }
                }
            }
            Err(error) => {
                store
                    .record_link(source_id, LinkObservation::Unavailable, now)
                    .await?;
                tracing::warn!(source_channel_id = source_id, %error, "failed to refresh Telegram linked-chat association");
            }
        }
    }
    for bot_id in store.known_bots_due(now).await? {
        match bot.get_chat(ChatId(bot_id)).await {
            Ok(chat) => {
                anyhow::ensure!(
                    chat.id.0 == bot_id && chat.is_private(),
                    "invalid known bot peer response"
                );
                store.known_bot_aliases(&chat, now).await?;
            }
            Err(error) => {
                tracing::debug!(bot_id, %error, "failed to refresh known bot username aliases")
            }
        }
    }
    Ok(())
}

pub async fn refresh_configured_linked_chats(
    bot: &Bot,
    pool: &PgPool,
    config: &Config,
) -> anyhow::Result<()> {
    refresh_linked_chats_with(
        bot,
        LinkedRefreshStore::Postgres(pool),
        &configured_refresh_sources(config),
        Utc::now(),
    )
    .await
}

#[cfg(all(feature = "turso-ops", any(test, feature = "moderation")))]
pub(crate) async fn refresh_native_configured(
    bot: &Bot,
    repo: &crate::db::telegram::linked_refresh_native::LinkedRefreshRepository,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    refresh_linked_chats_with(
        bot,
        LinkedRefreshStore::Native(repo),
        repo.configured_sources(),
        now,
    )
    .await
}

/// Shared typed Bot API username extraction. No URL/username lookup.
pub(crate) fn chat_username_observation(chat: &ChatFullInfo) -> Vec<String> {
    chat.active_usernames()
        .unwrap_or_default()
        .iter()
        .cloned()
        .chain(chat.username().map(str::to_owned))
        .collect()
}

pub(crate) enum LinkedRefreshWorkerStore {
    Postgres(PgPool),
    #[cfg(feature = "turso-ops")]
    Native(crate::db::telegram::linked_refresh_native::LinkedRefreshRepository),
}
impl From<PgPool> for LinkedRefreshWorkerStore {
    fn from(pool: PgPool) -> Self {
        Self::Postgres(pool)
    }
}
#[cfg(feature = "turso-ops")]
impl From<crate::db::telegram::linked_refresh_native::LinkedRefreshRepository>
    for LinkedRefreshWorkerStore
{
    fn from(repo: crate::db::telegram::linked_refresh_native::LinkedRefreshRepository) -> Self {
        Self::Native(repo)
    }
}
impl LinkedRefreshWorkerStore {
    fn borrowed(&self) -> LinkedRefreshStore<'_> {
        match self {
            Self::Postgres(pool) => LinkedRefreshStore::Postgres(pool),
            #[cfg(feature = "turso-ops")]
            Self::Native(repo) => LinkedRefreshStore::Native(repo),
        }
    }
}

/// Owns the preselected repository for the full lifetime of the existing
/// periodic worker. Its exact source scope is checked before registration.
#[allow(dead_code)] // Not selected during ordinary startup until native owner qualification.
pub(crate) fn spawn_selected_linked_chat_refresh_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    store: impl Into<LinkedRefreshWorkerStore>,
    config: Config,
) -> anyhow::Result<()> {
    let store = store.into();
    let sources = configured_refresh_sources(&config);
    store.borrowed().require_scope(&sources)?;
    spawn_linked_chat_worker(supervisor, bot, store, sources);
    Ok(())
}

fn spawn_linked_chat_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    store: LinkedRefreshWorkerStore,
    sources: BTreeSet<i64>,
) {
    supervisor.spawn(WorkerId::LinkedChatRefresh, move |shutdown| async move {
        run_interval_worker(
            WorkerId::LinkedChatRefresh,
            shutdown,
            LINKED_CHAT_REFRESH_INTERVAL,
            true,
            true,
            || async {
                refresh_linked_chats_with(&bot, store.borrowed(), &sources, Utc::now())
                    .await
                    .err()
                    .map(|_| "linked_chat_refresh_failed")
            },
        )
        .await;
    });
}

pub fn spawn_linked_chat_refresh_worker(
    supervisor: &mut WorkerSupervisor,
    bot: Bot,
    pool: PgPool,
    config: Config,
) {
    spawn_linked_chat_worker(
        supervisor,
        bot,
        pool.into(),
        configured_refresh_sources(&config),
    );
}

/// Adds only fresh Bot-API-confirmed linked IDs to the configured discussion
/// channel IDs. A missing/stale row makes the reference unresolved.
pub async fn load_affiliated_peer_ids(
    pool: &PgPool,
    config: &Config,
    chat_id: i64,
) -> anyhow::Result<HashSet<i64>> {
    let routes = config
        .first_comment_route_for_chat(chat_id)
        .collect::<Vec<_>>();
    let source_ids = routes
        .iter()
        .map(|route| route.source_channel_id)
        .collect::<Vec<_>>();
    let mut ids = source_ids.iter().copied().collect::<HashSet<_>>();
    if source_ids.is_empty() {
        return Ok(ids);
    }
    let linked_ids: Vec<i64> = sqlx::query_scalar(
        r#"select linked_chat_id
           from public.telegram_linked_chat_cache
           where source_channel_id = any($1)
             and linked_chat_id is not null
             and observed_at >= now() - make_interval(secs => $2)"#,
    )
    .bind(&source_ids)
    .bind(LINKED_CHAT_CACHE_MAX_AGE_SECONDS as f64)
    .fetch_all(pool)
    .await?;
    ids.extend(linked_ids);
    Ok(ids)
}

/// Produces counts only from recent links. Raw URLs, usernames, invite hashes,
/// and message text are not copied into the audit evidence.
pub async fn recent_link_relationship_summary(
    pool: &PgPool,
    config: &Config,
    chat_id: i64,
    telegram_user_id: i64,
    feed: Option<&FeedSnapshot>,
) -> anyhow::Result<Value> {
    recent_link_relationship_summary_from(
        &RelationReadSource::Pg(pool),
        config,
        chat_id,
        telegram_user_id,
        feed,
    )
    .await
}

mod relation_read_source;
use relation_read_source::RelationReadSource;
#[cfg(feature = "turso-ops")]
pub(crate) async fn native_link_relationship_summary_on(
    conn: &turso::Connection,
    now: chrono::DateTime<chrono::Utc>,
    config: &Config,
    chat_id: i64,
    telegram_user_id: i64,
    feed: Option<&FeedSnapshot>,
) -> anyhow::Result<Value> {
    anyhow::ensure!(
        telegram_user_id > 0 && config.chat_by_id(chat_id).is_some(),
        "invalid native relationship scope"
    );
    let source = RelationReadSource::native(conn, now).await?;
    recent_link_relationship_summary_from(&source, config, chat_id, telegram_user_id, feed).await
}

/// Private synthetic seam only. It does not admit a worker/observation
/// writer or change the shared relation algorithm.
#[cfg(all(test, feature = "turso-ops", feature = "search-turso"))]
pub(crate) async fn staged_revision_link_relationship_summary_for_test(
    conn: &turso::Connection,
    now: chrono::DateTime<chrono::Utc>,
    config: &Config,
    chat_id: i64,
    telegram_user_id: i64,
    feed: Option<&FeedSnapshot>,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) -> anyhow::Result<Value> {
    anyhow::ensure!(telegram_user_id > 0, "invalid native relationship subject");
    gate.require_audited_shadow_scope_for_test(chat_id)?;
    let source = RelationReadSource::native_revision_for_test(conn, now, gate).await?;
    recent_link_relationship_summary_from(&source, config, chat_id, telegram_user_id, feed).await
}

async fn recent_link_relationship_summary_from(
    source: &RelationReadSource<'_>,
    config: &Config,
    chat_id: i64,
    telegram_user_id: i64,
    feed: Option<&FeedSnapshot>,
) -> anyhow::Result<Value> {
    const MAX_MESSAGES: i64 = 64;
    const MAX_TARGETS: usize = 128;
    let affiliated = source.affiliated(config, chat_id).await?;
    let rows = source
        .recent_messages(chat_id, telegram_user_id, MAX_MESSAGES)
        .await?;

    let mut affiliated_message_links = 0u16;
    let mut external_message_links = 0u16;
    let mut unresolved_telegram_links = 0u16;
    let mut verified_threat_feed_hit = false;
    let mut user_target_ids = HashSet::new();
    let mut username_targets = HashSet::new();
    let mut pending_username_links = Vec::<(String, UsernameLinkKind)>::new();
    let mut bot_candidate_usernames = HashSet::new();
    let mut scanned_targets = 0usize;
    let mut native_user_id_entity_count = 0u16;
    let mut uri_user_id_count = 0u16;
    for (text, raw_json) in rows {
        let targets = relation_targets(raw_json, text.as_deref());
        for target in targets {
            if scanned_targets >= MAX_TARGETS {
                break;
            }
            scanned_targets += 1;
            if let Kind::UserId(id) = target.kind {
                if let Ok(id) = i64::try_from(id) {
                    user_target_ids.insert(id);
                    if is_native_user_mention(target.source) {
                        native_user_id_entity_count = native_user_id_entity_count.saturating_add(1);
                    } else {
                        uri_user_id_count = uri_user_id_count.saturating_add(1);
                    }
                }
                continue;
            }
            if target.kind == Kind::Mention {
                if let Some(username) = normalize_username(&target.value) {
                    if is_bot_candidate(&username) {
                        bot_candidate_usernames.insert(username.clone());
                    }
                    username_targets.insert(username);
                }
                continue;
            }
            if target.kind != Kind::Url {
                continue;
            }
            let target = target.value;
            if let Some(parsed) = teloxide_url::parse_url(&target)
                && matches!(parsed.scheme(), "http" | "https")
                && parse_telegram_link(&target).is_none()
            {
                verified_threat_feed_hit |= feed
                    .and_then(|snapshot| snapshot.lookup(&target, source.unix_now()))
                    .is_some();
                continue;
            }
            let Some(link) = parse_telegram_link(&target) else {
                continue;
            };
            match &link {
                TelegramLink::Profile { username } => {
                    let username = username.to_ascii_lowercase();
                    if is_bot_candidate(&username) {
                        bot_candidate_usernames.insert(username.clone());
                    }
                    username_targets.insert(username.clone());
                    pending_username_links.push((username, UsernameLinkKind::Any));
                }
                TelegramLink::BotStart { username, .. } => {
                    let username = username.to_ascii_lowercase();
                    if is_bot_candidate(&username) {
                        bot_candidate_usernames.insert(username.clone());
                    }
                    username_targets.insert(username.clone());
                    pending_username_links.push((username, UsernameLinkKind::Bot));
                }
                TelegramLink::Message {
                    peer: TelegramPeer::Username(username),
                    ..
                } => {
                    let username = username.to_ascii_lowercase();
                    if is_bot_candidate(&username) {
                        bot_candidate_usernames.insert(username.clone());
                    }
                    username_targets.insert(username.clone());
                    pending_username_links.push((username, UsernameLinkKind::Chat));
                }
                _ => {}
            }
            match link {
                TelegramLink::UserId(id) => {
                    if let Ok(id) = i64::try_from(id) {
                        user_target_ids.insert(id);
                        uri_user_id_count = uri_user_id_count.saturating_add(1);
                    }
                }
                TelegramLink::Message {
                    peer: TelegramPeer::ChatId(id),
                    ..
                } => {
                    if id == chat_id || affiliated.contains(&id) {
                        affiliated_message_links = affiliated_message_links.saturating_add(1);
                    } else {
                        external_message_links = external_message_links.saturating_add(1);
                    }
                }
                TelegramLink::Message {
                    peer: TelegramPeer::Username(_),
                    ..
                } => {}
                _ => unresolved_telegram_links = unresolved_telegram_links.saturating_add(1),
            }
        }
        if scanned_targets >= MAX_TARGETS {
            break;
        }
    }

    // Resolve only fresh aliases from authoritative current snapshots. History is
    // deliberately excluded because Telegram may reassign usernames.
    let usernames = username_targets.into_iter().collect::<Vec<_>>();
    let resolved_names = source.resolve_aliases(&usernames).await?;
    let mut resolved_username_count = 0u16;
    let mut confirmed_bot_candidate_count = 0u16;
    let mut resolved_bot_count = 0u16;
    let mut resolved_chat_count = 0u16;
    let mut resolved_user_count = 0u16;
    for (username, resolution) in &resolved_names {
        let TelegramUsernameResolution::Unique(peer) = resolution else {
            continue;
        };
        let peer_id = peer.peer_id;
        let peer_type = &peer.peer_type;
        if matches!(peer_type.as_str(), "user" | "bot") {
            user_target_ids.insert(peer_id);
        }
        resolved_username_count = resolved_username_count.saturating_add(1);
        match peer_type.as_str() {
            "bot" => {
                resolved_bot_count = resolved_bot_count.saturating_add(1);
                if bot_candidate_usernames.contains(username) {
                    confirmed_bot_candidate_count = confirmed_bot_candidate_count.saturating_add(1);
                }
            }
            "user" => resolved_user_count = resolved_user_count.saturating_add(1),
            "private_chat" | "group" | "supergroup" | "channel" => {
                resolved_chat_count = resolved_chat_count.saturating_add(1)
            }
            _ => {}
        }
    }
    for (username, kind) in pending_username_links {
        let resolved = match resolved_names.get(&username) {
            Some(TelegramUsernameResolution::Unique(peer)) => Some(peer),
            Some(TelegramUsernameResolution::Ambiguous | TelegramUsernameResolution::Unknown)
            | None => None,
        };
        match (kind, resolved) {
            (UsernameLinkKind::Any, Some(_)) => {}
            (UsernameLinkKind::Bot, Some(peer)) if peer.peer_type == "bot" => {}
            (UsernameLinkKind::Chat, Some(peer))
                if matches!(peer.peer_type.as_str(), "supergroup" | "channel" | "group") =>
            {
                if peer.peer_id == chat_id || affiliated.contains(&peer.peer_id) {
                    affiliated_message_links = affiliated_message_links.saturating_add(1);
                } else {
                    external_message_links = external_message_links.saturating_add(1);
                }
            }
            _ => unresolved_telegram_links = unresolved_telegram_links.saturating_add(1),
        }
    }

    let user_ids = user_target_ids
        .into_iter()
        .take(MAX_TARGETS)
        .collect::<Vec<_>>();
    let user_rows = source.linked_user_rows(chat_id, &user_ids).await?;
    let mut currently_flagged_spammer_user_links = 0u16;
    let mut operator_confirmed_spammer_user_links = 0u16;
    let mut operator_confirmed_normal_user_links = 0u16;
    let user_membership = user_rows
        .into_iter()
        .map(
            |(id, status, present, confirmed, is_spammer, human_label)| {
                if is_spammer {
                    currently_flagged_spammer_user_links =
                        currently_flagged_spammer_user_links.saturating_add(1);
                }
                match human_label.as_deref() {
                    Some("spam") => {
                        operator_confirmed_spammer_user_links =
                            operator_confirmed_spammer_user_links.saturating_add(1);
                    }
                    Some("not_spam") => {
                        operator_confirmed_normal_user_links =
                            operator_confirmed_normal_user_links.saturating_add(1);
                    }
                    _ => {}
                }
                (
                    id as u64,
                    MembershipContext::from_snapshot(status.as_deref(), present, confirmed),
                )
            },
        )
        .collect::<HashMap<_, _>>();
    let mut current_member_user_links = 0u16;
    let mut former_member_user_links = 0u16;
    let mut banned_user_links = 0u16;
    let mut unresolved_user_links = 0u16;
    for user_id in user_ids {
        match user_membership.get(&(user_id as u64)) {
            Some(MembershipContext::CurrentMember) => {
                current_member_user_links = current_member_user_links.saturating_add(1);
            }
            Some(MembershipContext::FormerMember) => {
                former_member_user_links = former_member_user_links.saturating_add(1);
            }
            Some(MembershipContext::Banned) => {
                banned_user_links = banned_user_links.saturating_add(1);
            }
            _ => unresolved_user_links = unresolved_user_links.saturating_add(1),
        }
    }

    let url_target_rows = source.url_target_rows(chat_id, telegram_user_id).await?;
    let unique_external_url_count = url_target_rows
        .iter()
        .filter(|(_, host, display_hint, _)| {
            (display_hint.starts_with("http://") || display_hint.starts_with("https://"))
                && host.as_deref().is_some_and(is_external_web_host)
        })
        .count()
        .min(u16::MAX as usize) as u16;
    let external_qr_url_count = url_target_rows
        .iter()
        .filter(|(_, _, _, has_external_qr)| *has_external_qr)
        .count()
        .min(u16::MAX as usize) as u16;

    if let Some(feed) = feed {
        let qr_hashes = source.qr_hashes(chat_id, telegram_user_id).await?;
        verified_threat_feed_hit |= qr_hashes
            .iter()
            .any(|hash| feed.contains_evidence_hash(hash, source.unix_now()));
    }
    Ok(json!({
        "mode": "observational_only",
        "source_message_window_hours": 24,
        "message_limit": MAX_MESSAGES,
        "target_limit": MAX_TARGETS,
        "scanned_target_count": scanned_targets,
        "affiliated_telegram_message_links": affiliated_message_links,
        "external_telegram_message_links": external_message_links,
        "unresolved_telegram_links": unresolved_telegram_links,
        "locally_resolved_current_usernames": resolved_username_count,
        "locally_resolved_username_count": resolved_username_count,
        "locally_resolved_users": resolved_user_count,
        "locally_resolved_bots": resolved_bot_count,
        "locally_resolved_chats": resolved_chat_count,
        "confirmed_bot_candidates": confirmed_bot_candidate_count,
        "currently_flagged_spammer_user_links": currently_flagged_spammer_user_links,
        "operator_confirmed_spammer_user_links": operator_confirmed_spammer_user_links,
        "operator_confirmed_normal_user_links": operator_confirmed_normal_user_links,
        "username_snapshot_max_age_hours": 24,
        "unique_external_url_count": unique_external_url_count,
        // Compatibility/diagnostic alias; URL shadow uses only the unified unique count.
        "external_web_url_count": unique_external_url_count,
        "external_qr_url_count": external_qr_url_count,
        "verified_threat_feed_hit": verified_threat_feed_hit,
        "user_id_target_provenance": {
            "telegram_text_mention_entities": native_user_id_entity_count,
            "telegram_user_uri_links": uri_user_id_count,
        },
        "feed_snapshot": feed.map(|snapshot| json!({
            "source": snapshot.source,
            "license": snapshot.license,
            "revision": snapshot.revision,
            "upstream_commit_unix": snapshot.loaded_unix,
            "max_age_seconds": snapshot.max_age_seconds,
            "fresh": snapshot.is_fresh(source.unix_now()),
            "entry_count": snapshot.entry_count(),
        })),
        "linked_user_id_targets": {
            "current_members": current_member_user_links,
            "former_members": former_member_user_links,
            "banned_members": banned_user_links,
            "unresolved": unresolved_user_links,
            "snapshot_max_age_days": 30,
        },
    }))
}

fn is_external_web_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    ![
        "t.me",
        "telegram.me",
        "telegram.dog",
        "www.t.me",
        "www.telegram.me",
        "www.telegram.dog",
    ]
    .contains(&host.as_str())
        && !host.ends_with(".t.me")
        && !host.ends_with(".telegram.me")
        && !host.ends_with(".telegram.dog")
}

fn is_bot_candidate(username: &str) -> bool {
    ["bot", "agent", "ai", "app", "game", "gay"]
        .iter()
        .any(|suffix| username.ends_with(suffix))
}

fn relation_targets(raw_json: Value, text: Option<&str>) -> Vec<Found> {
    crate::telegram::entities::deserialize_stored_message(raw_json)
        .ok()
        .map(|message| crate::telegram::url_targets::extract_message_evidence(&message))
        .unwrap_or_else(|| text.map(find_urls).unwrap_or_default())
}

fn is_native_user_mention(source: Source) -> bool {
    matches!(source, Source::TelegramEntity | Source::RichMessage)
}

pub fn classify_qr_url(
    target: &str,
    chat_id: i64,
    affiliated_channels: &HashSet<i64>,
) -> QrUrlRelation {
    domain::classify_qr_url(target, chat_id, affiliated_channels)
}

/// QR username resolution uses one snapshot of all distinct normalized
/// aliases, preserving target order and the fail-closed unresolved fallback.
/// Source selection remains independent of the existing classification rules.
async fn classify_qr_urls_from_source(
    source: &RelationReadSource<'_>,
    targets: &[String],
    chat_id: i64,
    affiliated_channels: &HashSet<i64>,
) -> anyhow::Result<Vec<QrUrlRelation>> {
    classify_qr_urls_with_resolver(targets, chat_id, affiliated_channels, |names| async move {
        source.resolve_aliases(&names).await
    })
    .await
}

// One actual QR classification kernel for both database read adapters.
// Only distinct normalized aliases are passed to the resolver.
async fn classify_qr_urls_with_resolver<R, F>(
    targets: &[String],
    chat_id: i64,
    affiliated_channels: &HashSet<i64>,
    resolve: R,
) -> anyhow::Result<Vec<QrUrlRelation>>
where
    R: FnOnce(Vec<String>) -> F,
    F: std::future::Future<Output = anyhow::Result<HashMap<String, TelegramUsernameResolution>>>,
{
    enum Target<'a> {
        Username(Option<String>),
        Other(&'a str),
    }
    let targets: Vec<_> = targets
        .iter()
        .map(|target| match parse_telegram_link(target) {
            Some(TelegramLink::Message {
                peer: TelegramPeer::Username(username),
                ..
            }) => Target::Username(normalize_username(&username)),
            _ => Target::Other(target.as_str()),
        })
        .collect();
    let names = targets
        .iter()
        .filter_map(|target| match target {
            Target::Username(Some(name)) => Some(name.clone()),
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let resolutions = resolve(names).await?;
    Ok(targets
        .into_iter()
        .map(|target| match target {
            Target::Other(target) => classify_qr_url(target, chat_id, affiliated_channels),
            Target::Username(name) => match name.as_ref().and_then(|name| resolutions.get(name)) {
                Some(TelegramUsernameResolution::Unique(peer))
                    if matches!(peer.peer_type.as_str(), "channel" | "group" | "supergroup") =>
                {
                    if peer.peer_id == chat_id || affiliated_channels.contains(&peer.peer_id) {
                        QrUrlRelation::Affiliated
                    } else {
                        QrUrlRelation::External
                    }
                }
                _ => QrUrlRelation::Unresolved,
            },
        })
        .collect())
}

pub(crate) async fn classify_qr_urls_with_aliases(
    pool: &PgPool,
    targets: &[String],
    chat_id: i64,
    affiliated_channels: &HashSet<i64>,
) -> anyhow::Result<Vec<QrUrlRelation>> {
    classify_qr_urls_from_source(
        &RelationReadSource::Pg(pool),
        targets,
        chat_id,
        affiliated_channels,
    )
    .await
}

// Only an existing bound repository's transaction may supply this read
// adapter. No external lookup, writable owner, or runtime selection here.
#[cfg(feature = "turso-ops")]
pub(crate) async fn classify_native_qr_urls_on(
    conn: &turso::Connection,
    config: &Config,
    chat_id: i64,
    targets: &[String],
    now: DateTime<Utc>,
) -> anyhow::Result<Vec<QrUrlRelation>> {
    use crate::db::telegram::{
        NATIVE_USERNAME_ALIASES_DDL,
        linked_refresh_native::{self, LINK_DDL, LINK_INDEX},
    };
    use crate::db::turso_native::require_native_definition;
    anyhow::ensure!(
        config.chat_by_id(chat_id).is_some(),
        "unconfigured native QR chat"
    );
    for (kind, name, ddl) in [
        (
            "table",
            "telegram_username_aliases",
            NATIVE_USERNAME_ALIASES_DDL,
        ),
        ("table", "telegram_linked_chat_cache", LINK_DDL),
        ("index", "telegram_linked_chat_cache_fresh_idx", LINK_INDEX),
    ] {
        require_native_definition(conn, kind, name, ddl).await?;
    }
    let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_username_aliases','telegram_linked_chat_cache') LIMIT 1",()).await?;
    anyhow::ensure!(
        triggers.next().await?.is_none(),
        "unexpected native QR relationship source trigger"
    );
    drop(triggers);
    let sources = config
        .first_comment_route_for_chat(chat_id)
        .map(|r| r.source_channel_id)
        .collect::<BTreeSet<_>>();
    let affiliated = linked_refresh_native::read_affiliated_on(conn, &sources, now)
        .await?
        .into_iter()
        .collect::<HashSet<_>>();
    classify_qr_urls_with_resolver(targets, chat_id, &affiliated, |names| async move {
        let mut results = HashMap::new();
        for name in names {
            let resolution =
                linked_refresh_native::resolve_current_alias_on(conn, &name, now).await?;
            if resolution != TelegramUsernameResolution::Unknown {
                results.insert(name, resolution);
            }
        }
        Ok(results)
    })
    .await
}

pub async fn classify_qr_url_with_aliases(
    pool: &PgPool,
    target: &str,
    chat_id: i64,
    affiliated_channels: &HashSet<i64>,
) -> anyhow::Result<QrUrlRelation> {
    let result =
        classify_qr_urls_with_aliases(pool, &[target.to_owned()], chat_id, affiliated_channels)
            .await?;
    result
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("QR classification result missing"))
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

pub fn relation(link: &TelegramLink, context: &RelationContext<'_>) -> LinkRelation {
    domain::relation(link, context)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "turso-ops")]
    async fn qr_batch_classifier_fixture(pool: Option<&PgPool>) {
        use crate::db::{
            telegram::{
                NATIVE_CHAT_USERS_DDL, NATIVE_MESSAGES_DDL, NATIVE_USERNAME_ALIASES_DDL,
                linked_refresh_native::{LINK_DDL, LINK_INDEX},
            },
            turso_time::canonical_timestamp,
            url_evidence::embedded::NATIVE_URL_EVIDENCE_DDL,
        };
        use crate::features::decision_audit::repo::embedded::NATIVE_SPAM_LABEL_EVENTS_DDL;
        let tmp = tempfile::tempdir().unwrap();
        let db = turso::Builder::new_local(tmp.path().join("qr-batch.db").to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [
            NATIVE_MESSAGES_DDL,
            NATIVE_URL_EVIDENCE_DDL,
            NATIVE_CHAT_USERS_DDL,
            NATIVE_USERNAME_ALIASES_DDL,
            LINK_DDL,
            LINK_INDEX,
            NATIVE_SPAM_LABEL_EVENTS_DDL,
        ] {
            conn.execute(ddl, ()).await.unwrap();
        }
        let now = Utc::now();
        let stale = now - chrono::TimeDelta::hours(25);
        // A t.me/c/<id> link maps to Telegram's marked -1000000000000-id.
        let chat = -1_000_000_004_242_i64;
        let linked = -1_000_000_005_555_i64;
        let affiliated = HashSet::from([chat, linked]);
        for (name, id, kind, at, active) in [
            ("affiliatedchannel", linked, "channel", now, true),
            ("outsidechannel", -1006666, "supergroup", now, true),
            ("sharedalias", linked, "channel", now, true),
            ("sharedalias", -1006666, "group", now, true),
            ("stalechannel", linked, "channel", stale, true),
            ("inactivechannel", linked, "channel", now, false),
            ("fixturebot", 7004, "bot", now, true),
        ] {
            conn.execute("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES(?1,?2,?3,'configured_chat_refresh',?4,?5)",(name,id,kind,canonical_timestamp(at),i64::from(active))).await.unwrap();
            if let Some(pool) = pool {
                sqlx::query("INSERT INTO telegram_username_aliases(username_normalized,telegram_peer_id,peer_type,source,observed_at,is_active) VALUES($1,$2,$3,'configured_chat_refresh',$4,$5)").bind(name).bind(id).bind(kind).bind(at).bind(active).execute(pool).await.unwrap();
            }
        }
        let targets = [
            "https://t.me/AffiliatedChannel/1",
            "https://t.me/OutsideChannel/2",
            "https://t.me/affiliatedchannel/3",
            "https://t.me/SharedAlias/4",
            "https://t.me/StaleChannel/5",
            "https://t.me/InactiveChannel/6",
            "https://t.me/fixturebot/7",
            "https://t.me/unknownchannel/8",
            "https://t.me/c/4242/9",
            "https://t.me/c/9999/10",
            "https://example.org/qr",
            "https://t.me/affiliatedchannel/1",
        ]
        .map(str::to_owned);
        use QrUrlRelation::{Affiliated, External, Unresolved};
        let expected = vec![
            Affiliated, External, Affiliated, Unresolved, Unresolved, Unresolved, Unresolved,
            Unresolved, Affiliated, External, External, Affiliated,
        ];
        let source = RelationReadSource::native(&conn, now).await.unwrap();
        assert_eq!(
            classify_qr_urls_from_source(&source, &targets, chat, &affiliated)
                .await
                .unwrap(),
            expected
        );
        assert!(
            classify_qr_urls_from_source(&source, &[], chat, &affiliated)
                .await
                .unwrap()
                .is_empty()
        );
        if let Some(pool) = pool {
            let pg = classify_qr_urls_with_aliases(pool, &targets, chat, &affiliated)
                .await
                .unwrap();
            assert_eq!(pg, expected);
            for (target, relation) in targets.iter().zip(&expected) {
                assert_eq!(
                    classify_qr_url_with_aliases(pool, target, chat, &affiliated)
                        .await
                        .unwrap(),
                    *relation
                );
            }
        }
    }

    #[cfg(feature = "turso-ops")]
    #[tokio::test]
    async fn qr_batch_classification_native_exact_order_and_freshness() {
        qr_batch_classifier_fixture(None).await;
    }

    #[cfg(feature = "turso-ops")]
    #[tokio::test]
    #[ignore = "requires fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn qr_batch_classification_actual_pg_native_differential() {
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert!(matches!(
            url.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(url.path(), "/archive_mock_fixture");
        let pool = PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW server_version_num")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "160014"
        );
        crate::db::migrate(&pool).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM telegram_username_aliases")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        qr_batch_classifier_fixture(Some(&pool)).await;
    }

    #[test]
    fn usernames_are_candidate_only_and_require_authoritative_current_profile() {
        assert_eq!(normalize_username("@AliceBot"), Some("alicebot".to_owned()));
        assert!(is_bot_candidate("alicebot"));
        assert!(is_bot_candidate("aliceagent"));
        assert!(is_bot_candidate("aliceai"));
        assert!(is_bot_candidate("aliceapp"));
        assert!(is_bot_candidate("alicegame"));
        assert!(is_bot_candidate("alicegay"));
        assert!(!is_bot_candidate("alice"));
        assert_eq!(normalize_username("@short"), Some("short".to_owned()));
        assert_eq!(normalize_username("@not-valid!"), None);
    }

    #[test]
    fn relationship_target_extraction_keeps_native_text_mention_identity() {
        let message = serde_json::json!({
            "message_id": 7,
            "date": 1_700_000_000,
            "chat": {"id": -1001, "type": "supergroup"},
            "from": {"id": 9, "is_bot": false, "first_name": "Sender"},
            "text": "Alice",
            "entities": [{
                "type": "text_mention", "offset": 0, "length": 5,
                "user": {"id": 42, "is_bot": false, "first_name": "Alice"}
            }]
        });
        let targets = relation_targets(message, Some("Alice"));

        assert!(targets.iter().any(|target| {
            target.kind == Kind::UserId(42) && target.source == Source::TelegramEntity
        }));
    }

    #[test]
    fn rich_message_user_mentions_are_native_provenance() {
        assert!(is_native_user_mention(Source::RichMessage));
        assert!(is_native_user_mention(Source::TelegramEntity));
        assert!(!is_native_user_mention(Source::VisibleText));
    }

    #[test]
    fn qr_telegram_links_distinguish_affiliated_and_external_chats() {
        let affiliated = HashSet::from([-1_000_000_000_001]);
        assert_eq!(
            classify_qr_url("https://t.me/c/1/456", -1001, &affiliated),
            QrUrlRelation::Affiliated
        );
        assert_eq!(
            classify_qr_url("https://t.me/c/2/456", -1001, &affiliated),
            QrUrlRelation::External
        );
        assert_eq!(
            classify_qr_url("https://example.com/promo", -1001, &affiliated),
            QrUrlRelation::External
        );
    }

    #[test]
    fn usernames_and_invites_never_gain_guessed_identity() {
        let affiliated = HashSet::new();
        let context = RelationContext {
            chat_id: -1001,
            affiliated_channels: &affiliated,
            user_membership: None,
        };
        assert_eq!(
            relation(
                &TelegramLink::Profile {
                    username: "alice".into()
                },
                &context
            ),
            LinkRelation::Unresolved
        );
        assert_eq!(
            relation(
                &TelegramLink::Invite {
                    hash: "SYNTHETIC".into()
                },
                &context
            ),
            LinkRelation::Unresolved
        );
    }

    #[test]
    fn only_configured_numeric_channel_ids_are_affiliated() {
        let affiliated = HashSet::from([-1002]);
        let context = RelationContext {
            chat_id: -1001,
            affiliated_channels: &affiliated,
            user_membership: None,
        };
        assert_eq!(
            relation(
                &TelegramLink::Message {
                    peer: TelegramPeer::ChatId(-1002),
                    message_id: 1,
                    topic_id: None,
                    thread_id: None,
                    comment_id: None,
                },
                &context
            ),
            LinkRelation::AffiliatedChannel
        );
        assert_eq!(
            relation(
                &TelegramLink::Message {
                    peer: TelegramPeer::ChatId(-1003),
                    message_id: 1,
                    topic_id: None,
                    thread_id: None,
                    comment_id: None,
                },
                &context
            ),
            LinkRelation::KnownExternal
        );
    }

    #[test]
    fn numeric_user_relation_requires_matching_known_membership() {
        let affiliated = HashSet::new();
        let context = RelationContext {
            chat_id: -1001,
            affiliated_channels: &affiliated,
            user_membership: Some((42, MembershipContext::FormerMember)),
        };
        assert_eq!(
            relation(&TelegramLink::UserId(42), &context),
            LinkRelation::FormerMember
        );
        assert_eq!(
            relation(&TelegramLink::UserId(43), &context),
            LinkRelation::Unresolved
        );
    }

    #[tokio::test]
    #[ignore = "requires a disposable migrated PostgreSQL database"]
    async fn current_username_aliases_resolve_only_fresh_unique_owners() {
        const OWNER_A: i64 = 9_100_000_000_001;
        const OWNER_B: i64 = 9_100_000_000_002;
        const OWNER_C: i64 = 9_100_000_000_003;
        const OWNER_D: i64 = 9_100_000_000_004;
        let database_url = std::env::var("TEST_DATABASE_URL")
            .expect("TEST_DATABASE_URL must point at a disposable test database");
        let pool = PgPool::connect(&database_url).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let readonly_role_exists: bool = sqlx::query_scalar(
            "select exists(select 1 from pg_roles where rolname = 'nedobot_mcp_ro')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if readonly_role_exists {
            let can_read_aliases: bool = sqlx::query_scalar(
                "select has_table_privilege('nedobot_mcp_ro', 'public.telegram_username_aliases', 'select')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                !can_read_aliases,
                "private alias index must stay outside MCP read access"
            );
        }
        sqlx::query(
            "delete from public.telegram_username_aliases where telegram_peer_id = any($1)",
        )
        .bind([OWNER_A, OWNER_B, OWNER_C, OWNER_D])
        .execute(&pool)
        .await
        .unwrap();

        let first_user: teloxide::types::User = serde_json::from_value(serde_json::json!({
            "id": OWNER_A,
            "is_bot": false,
            "first_name": "Synthetic",
            "username": "OldName"
        }))
        .unwrap();
        crate::db::telegram::upsert_user_profile(&pool, &first_user)
            .await
            .unwrap();
        replace_current_telegram_username_aliases(
            &pool,
            OWNER_A,
            TelegramPeerType::User,
            "profile_refresh",
            &["OldName".to_owned(), "ExtraName".to_owned()],
        )
        .await
        .unwrap();
        crate::db::telegram::upsert_user_profile(&pool, &first_user)
            .await
            .unwrap();
        let names = vec!["oldname".to_owned(), "extraname".to_owned()];
        let resolved = resolve_current_username_aliases(&pool, &names)
            .await
            .unwrap();
        assert!(matches!(
            resolved.get("oldname"),
            Some(TelegramUsernameResolution::Unique(peer))
                if peer.peer_id == OWNER_A && peer.peer_type == "user"
        ));
        assert!(matches!(
            resolved.get("extraname"),
            Some(TelegramUsernameResolution::Unique(peer))
                if peer.peer_id == OWNER_A && peer.peer_type == "user"
        ));

        let renamed_user: teloxide::types::User = serde_json::from_value(serde_json::json!({
            "id": OWNER_A,
            "is_bot": false,
            "first_name": "Synthetic",
            "username": "CurrentName"
        }))
        .unwrap();
        crate::db::telegram::upsert_user_profile(&pool, &renamed_user)
            .await
            .unwrap();
        let names = vec![
            "oldname".to_owned(),
            "extraname".to_owned(),
            "currentname".to_owned(),
        ];
        let resolved = resolve_current_username_aliases(&pool, &names)
            .await
            .unwrap();
        assert!(!resolved.contains_key("oldname"));
        assert!(!resolved.contains_key("extraname"));
        assert!(matches!(
            resolved.get("currentname"),
            Some(TelegramUsernameResolution::Unique(peer))
                if peer.peer_id == OWNER_A && peer.peer_type == "user"
        ));

        for (owner_id, usernames) in [
            (OWNER_B, vec!["SharedAlias", "AffiliatedChannel"]),
            (OWNER_C, vec!["SharedAlias", "OutsideChannel"]),
        ] {
            replace_current_telegram_username_aliases(
                &pool,
                owner_id,
                TelegramPeerType::Channel,
                "configured_chat_refresh",
                &usernames.into_iter().map(str::to_owned).collect::<Vec<_>>(),
            )
            .await
            .unwrap();
        }
        replace_current_telegram_username_aliases(
            &pool,
            OWNER_D,
            TelegramPeerType::Bot,
            "known_bot_refresh",
            &["PrimaryBot".to_owned(), "ExtraBotName".to_owned()],
        )
        .await
        .unwrap();
        for username in ["primarybot", "extrabotname"] {
            assert_eq!(
                resolve_telegram_username(&pool, username).await.unwrap(),
                TelegramUsernameResolution::Unique(ResolvedTelegramPeer {
                    peer_id: OWNER_D,
                    peer_type: "bot".to_owned(),
                })
            );
        }
        assert_eq!(
            resolve_telegram_username(&pool, "@SharedAlias")
                .await
                .unwrap(),
            TelegramUsernameResolution::Ambiguous,
            "ambiguous aliases must fail closed"
        );
        let affiliated = HashSet::from([OWNER_B]);
        assert_eq!(
            classify_qr_url_with_aliases(
                &pool,
                "https://t.me/AffiliatedChannel/123",
                -1001,
                &affiliated
            )
            .await
            .unwrap(),
            QrUrlRelation::Affiliated
        );
        assert_eq!(
            classify_qr_url_with_aliases(
                &pool,
                "https://t.me/OutsideChannel/123",
                -1001,
                &affiliated
            )
            .await
            .unwrap(),
            QrUrlRelation::External
        );
        assert_eq!(
            classify_qr_url_with_aliases(
                &pool,
                "https://t.me/UnknownChannel/123",
                -1001,
                &affiliated
            )
            .await
            .unwrap(),
            QrUrlRelation::Unresolved
        );
        replace_current_telegram_username_aliases(
            &pool,
            OWNER_B,
            TelegramPeerType::Channel,
            "configured_chat_refresh",
            &["ReusedAlias".to_owned()],
        )
        .await
        .unwrap();
        replace_current_telegram_username_aliases(
            &pool,
            OWNER_B,
            TelegramPeerType::Channel,
            "configured_chat_refresh",
            &["FormerAlias".to_owned()],
        )
        .await
        .unwrap();
        replace_current_telegram_username_aliases(
            &pool,
            OWNER_C,
            TelegramPeerType::Channel,
            "configured_chat_refresh",
            &["ReusedAlias".to_owned()],
        )
        .await
        .unwrap();
        assert_eq!(
            resolve_telegram_username(&pool, "ReusedAlias")
                .await
                .unwrap(),
            TelegramUsernameResolution::Unique(ResolvedTelegramPeer {
                peer_id: OWNER_C,
                peer_type: "channel".to_owned(),
            })
        );

        replace_current_telegram_username_aliases(
            &pool,
            OWNER_B,
            TelegramPeerType::Channel,
            "configured_chat_refresh",
            &["StaleAlias".to_owned()],
        )
        .await
        .unwrap();
        sqlx::query("update public.telegram_username_aliases set observed_at = now() - interval '25 hours' where telegram_peer_id = $1")
            .bind(OWNER_B)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            resolve_current_username_aliases(&pool, &["stalealias".to_owned()])
                .await
                .unwrap()
                .is_empty(),
            "stale aliases must not be treated as current"
        );

        sqlx::query(
            "delete from public.telegram_username_aliases where telegram_peer_id = any($1)",
        )
        .bind([OWNER_A, OWNER_B, OWNER_C, OWNER_D])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("delete from public.telegram_user_profiles where telegram_user_id = $1")
            .bind(OWNER_A)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }
}

mod domain;
