//! Scoped, read-only native source adapter. No writer, worker or
//! production selection. All source reads use the caller's held transaction.
use super::*;
use crate::db::{
    telegram::{
        NATIVE_CHAT_USERS_DDL, NATIVE_MESSAGES_DDL, NATIVE_USERNAME_ALIASES_DDL,
        linked_refresh_native::{self, LINK_DDL, LINK_INDEX},
    },
    turso_time::parse_canonical_timestamp,
    url_evidence::{URL_EVIDENCE_PARSER_VERSION, embedded::NATIVE_URL_EVIDENCE_DDL},
};
use crate::features::decision_audit::repo::embedded::{
    NATIVE_SPAM_LABEL_EVENTS_DDL, require_definition,
};
use anyhow::{Context, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::{BTreeMap, BTreeSet};
use turso::Connection;

pub(in super::super) struct NativeSource<'a> {
    conn: &'a Connection,
    now: DateTime<Utc>,
}
fn time(value: &str) -> anyhow::Result<DateTime<Utc>> {
    parse_canonical_timestamp(value).context("noncanonical native relationship source time")
}
fn flag(value: i64) -> anyhow::Result<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => anyhow::bail!("invalid native relationship source flag"),
    }
}
fn digest(value: String) -> anyhow::Result<String> {
    ensure!(
        value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid native relationship evidence digest"
    );
    Ok(value)
}
struct Group {
    latest: DateTime<Utc>,
    hosts: BTreeSet<String>,
    hints: BTreeSet<String>,
    external_qr: Option<bool>,
}
impl<'a> NativeSource<'a> {
    pub(super) async fn new(conn: &'a Connection, now: DateTime<Utc>) -> anyhow::Result<Self> {
        Self::new_inner(
            conn,
            now,
            #[cfg(all(test, feature = "search-turso"))]
            None,
        )
        .await
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(super) async fn new_revision_for_test(
        conn: &'a Connection,
        now: DateTime<Utc>,
        gate: &crate::features::search_turso::native_revision::RevisionGate,
    ) -> anyhow::Result<Self> {
        Self::new_inner(conn, now, Some(gate)).await
    }
    async fn new_inner(
        conn: &'a Connection,
        now: DateTime<Utc>,
        #[cfg(all(test, feature = "search-turso"))] gate: Option<
            &crate::features::search_turso::native_revision::RevisionGate,
        >,
    ) -> anyhow::Result<Self> {
        for (kind, name, ddl) in [
            ("table", "telegram_messages", NATIVE_MESSAGES_DDL),
            (
                "table",
                "telegram_message_url_evidence",
                NATIVE_URL_EVIDENCE_DDL,
            ),
            ("table", "telegram_chat_users", NATIVE_CHAT_USERS_DDL),
            (
                "table",
                "telegram_username_aliases",
                NATIVE_USERNAME_ALIASES_DDL,
            ),
            ("table", "telegram_linked_chat_cache", LINK_DDL),
            ("index", "telegram_linked_chat_cache_fresh_idx", LINK_INDEX),
            ("table", "spam_label_events", NATIVE_SPAM_LABEL_EVENTS_DDL),
        ] {
            require_definition(conn, kind, name, ddl).await?;
        }
        #[cfg(all(test, feature = "search-turso"))]
        if let Some(gate) = gate {
            // Exactly the same table set. The existing current owner checks
            // its epoch, schema cookie and canonical program; no wildcard.
            gate.require_writer_tables(
                conn,
                &[
                    "telegram_messages",
                    "telegram_message_url_evidence",
                    "telegram_chat_users",
                    "telegram_username_aliases",
                    "telegram_linked_chat_cache",
                    "spam_label_events",
                ],
            )
            .await?;
            return Ok(Self { conn, now });
        }
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_messages','telegram_message_url_evidence','telegram_chat_users','telegram_username_aliases','telegram_linked_chat_cache','spam_label_events') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected native relationship source trigger"
        );
        drop(triggers);
        Ok(Self { conn, now })
    }
    fn cutoff(&self, age: TimeDelta) -> anyhow::Result<DateTime<Utc>> {
        self.now
            .checked_sub_signed(age)
            .context("native relationship cutoff overflow")
    }
    pub(super) fn unix_now(&self) -> u64 {
        u64::try_from(self.now.timestamp()).unwrap_or_default()
    }
    pub(super) async fn affiliated(
        &self,
        config: &Config,
        chat: i64,
    ) -> anyhow::Result<HashSet<i64>> {
        let sources = config
            .first_comment_route_for_chat(chat)
            .map(|r| r.source_channel_id)
            .collect::<BTreeSet<_>>();
        Ok(
            linked_refresh_native::read_affiliated_on(self.conn, &sources, self.now)
                .await?
                .into_iter()
                .collect(),
        )
    }
    pub(super) async fn resolve_aliases(
        &self,
        names: &[String],
    ) -> anyhow::Result<HashMap<String, TelegramUsernameResolution>> {
        let mut results = HashMap::new();
        for name in names {
            let resolved =
                linked_refresh_native::resolve_current_alias_on(self.conn, name, self.now).await?;
            // PG omits unknown names, rather than storing guessed identities.
            if resolved != TelegramUsernameResolution::Unknown {
                results.insert(name.clone(), resolved);
            }
        }
        Ok(results)
    }
    pub(super) async fn recent_messages(
        &self,
        chat: i64,
        user: i64,
        limit: i64,
    ) -> anyhow::Result<Vec<(Option<String>, Value)>> {
        let cutoff = self.cutoff(TimeDelta::hours(24))?;
        let mut rows=self.conn.query("SELECT message_id,created_at,text,raw_json FROM telegram_messages WHERE chat_id=? AND user_id=? AND source_channel_id IS NULL",(chat,user)).await?;
        let mut selected = Vec::new();
        while let Some(row) = rows.next().await? {
            let created = time(&row.get::<String>(1)?)?;
            if created >= cutoff {
                selected.push((
                    created,
                    i32::try_from(row.get::<i64>(0)?)?,
                    row.get::<Option<String>>(2)?,
                    row.get::<String>(3)?,
                ));
            }
        }
        selected.sort_by_key(|r| std::cmp::Reverse((r.0, r.1)));
        selected
            .into_iter()
            .take(usize::try_from(limit)?)
            .map(|(_, _, text, raw)| Ok((text, serde_json::from_str(&raw)?)))
            .collect()
    }
    pub(super) async fn linked_user_rows(
        &self,
        chat: i64,
        ids: &[i64],
    ) -> anyhow::Result<Vec<LinkedUserSnapshot>> {
        let cutoff = self.cutoff(TimeDelta::days(30))?;
        let mut result = Vec::new();
        for &id in ids {
            let mut rows=self.conn.query("SELECT member_status,is_present,member_observed_at,membership_first_confirmed_at,is_spammer FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(chat,id)).await?;
            let Some(row) = rows.next().await? else {
                continue;
            };
            let observed = row
                .get::<Option<String>>(2)?
                .map(|v| time(&v))
                .transpose()?;
            let (status, present) = if observed.is_some_and(|v| v >= cutoff) {
                (
                    row.get::<Option<String>>(0)?,
                    row.get::<Option<i64>>(1)?.map(flag).transpose()?,
                )
            } else {
                (None, None)
            };
            let confirmed = row
                .get::<Option<String>>(3)?
                .map(|v| time(&v))
                .transpose()?
                .is_some();
            let is_spammer = flag(row.get::<i64>(4)?)?;
            ensure!(rows.next().await?.is_none(), "nonunique native linked user");
            drop(rows);
            let mut labels=self.conn.query("SELECT label,created_at,id FROM spam_label_events WHERE chat_id=? AND telegram_user_id=? AND source IN ('owner_review','owner_manual','legacy_backfill')",(chat,id)).await?;
            let mut latest: Option<(DateTime<Utc>, i64, String)> = None;
            while let Some(row) = labels.next().await? {
                let observed = time(&row.get::<String>(1)?)?;
                let label_id = row.get::<i64>(2)?;
                if latest
                    .as_ref()
                    .is_none_or(|(t, i, _)| (observed, label_id) > (*t, *i))
                {
                    latest = Some((observed, label_id, row.get::<String>(0)?));
                }
            }
            result.push((
                id,
                status,
                present,
                confirmed,
                is_spammer,
                latest.map(|(_, _, label)| label),
            ));
        }
        Ok(result)
    }
    pub(super) async fn url_target_rows(
        &self,
        chat: i64,
        user: i64,
    ) -> anyhow::Result<Vec<(String, Option<String>, String, bool)>> {
        let cutoff = self.cutoff(TimeDelta::hours(24))?;
        let mut rows=self.conn.query("SELECT message.created_at,evidence.target_sha256,evidence.host,evidence.display_hint,evidence.source,evidence.qr_relation FROM telegram_message_url_evidence evidence JOIN telegram_messages message ON message.chat_id=evidence.chat_id AND message.message_id=evidence.message_id WHERE message.chat_id=?1 AND message.user_id=?2 AND evidence.parser_version=?3 AND evidence.kind='url'",(chat,user,i64::from(URL_EVIDENCE_PARSER_VERSION))).await?;
        let mut groups = BTreeMap::<String, Group>::new();
        while let Some(row) = rows.next().await? {
            let created = time(&row.get::<String>(0)?)?;
            if created < cutoff {
                continue;
            }
            let key = digest(row.get::<String>(1)?)?;
            let group = groups.entry(key).or_insert_with(|| Group {
                latest: created,
                hosts: BTreeSet::new(),
                hints: BTreeSet::new(),
                external_qr: None,
            });
            group.latest = group.latest.max(created);
            if let Some(host) = row.get::<Option<String>>(2)? {
                group.hosts.insert(host);
            }
            group.hints.insert(row.get::<String>(3)?);
            // SQL bool_or ignores NULL; for non-QR FALSE AND NULL is FALSE.
            let qr = row.get::<String>(4)? == "qr";
            let value = if qr {
                row.get::<Option<String>>(5)?.map(|v| v == "external")
            } else {
                Some(false)
            };
            if let Some(value) = value {
                group.external_qr = Some(group.external_qr.unwrap_or(false) || value);
            }
        }
        let mut groups = groups.into_iter().collect::<Vec<_>>();
        groups.sort_by_key(|(_, g)| std::cmp::Reverse(g.latest));
        ensure!(
            groups.len() <= 128 || groups[127].1.latest != groups[128].1.latest,
            "ambiguous PG URL digest cutoff tie"
        );
        groups
            .into_iter()
            .take(128)
            .map(|(key, g)| {
                // PostgreSQL min(text) is collation-sensitive. Valid materialized
                // targets normally share a hint/host; refuse unqualified variants.
                ensure!(
                    g.hosts.len() <= 1 && g.hints.len() == 1,
                    "ambiguous native URL digest collation"
                );
                Ok((
                    key,
                    g.hosts.into_iter().next(),
                    g.hints.into_iter().next().unwrap(),
                    g.external_qr.context("NULL PostgreSQL QR bool_or")?,
                ))
            })
            .collect()
    }
    pub(super) async fn qr_hashes(&self, chat: i64, user: i64) -> anyhow::Result<Vec<String>> {
        let cutoff = self.cutoff(TimeDelta::hours(24))?;
        let mut rows=self.conn.query("SELECT message.created_at,message.message_id,evidence.target_sha256 FROM telegram_message_url_evidence evidence JOIN telegram_messages message ON message.chat_id=evidence.chat_id AND message.message_id=evidence.message_id WHERE message.chat_id=?1 AND message.user_id=?2 AND evidence.parser_version=?3 AND evidence.source='qr' AND evidence.kind='url'",(chat,user,i64::from(URL_EVIDENCE_PARSER_VERSION))).await?;
        let mut selected = Vec::new();
        while let Some(row) = rows.next().await? {
            let created = time(&row.get::<String>(0)?)?;
            if created >= cutoff {
                selected.push((
                    (created, i32::try_from(row.get::<i64>(1)?)?),
                    digest(row.get::<String>(2)?)?,
                ));
            }
        }
        selected.sort_by_key(|r| std::cmp::Reverse(r.0));
        ensure!(
            selected.len() <= 128 || selected[127].0 != selected[128].0,
            "ambiguous PG QR evidence cutoff tie"
        );
        Ok(selected
            .into_iter()
            .take(128)
            .map(|(_, hash)| hash)
            .collect())
    }
}
