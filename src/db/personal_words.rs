//! Explicit, local, opt-in personal lexical projection. No production selector.
//! Author facts are unfiltered by current bot profile; reader applies eligibility.
use crate::{
    db::native_stage::{NativeProjectionPlan, NativeVoiceProjectionEpoch},
    features::{
        lexical_profile::PgLexicalProfile,
        stats::{
            repo::TELEGRAM_SERVICE_USER_ID, turso_word::visit_message_words,
            types::PersonalWordOrder,
        },
    },
};
use anyhow::{Context, ensure};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use turso::{Connection, transaction::TransactionBehavior};

#[cfg(any(test, feature = "turso-origin-audit"))]
#[path = "personal_topword_shared.rs"]
mod shared;
#[cfg(any(test, feature = "turso-origin-audit"))]
#[path = "personal_topword_schema.rs"]
mod shared_schema;

#[path = "personal_activity.rs"]
mod activity;
use super::personal_reactions as reactions;

#[cfg(all(test, feature = "search-turso"))]
#[path = "personal_offline_projection.rs"]
pub(crate) mod offline_projection;

const COUNTS: &str = "native_personal_word_counts";
const STATE: &str = "native_personal_word_state";
const POLICY: &str = "personal-message-words-v1";
const COUNTS_DDL: &str = "CREATE TABLE native_personal_word_counts(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,word TEXT NOT NULL,occurrences INTEGER NOT NULL CHECK(typeof(occurrences)='integer' AND occurrences>0),PRIMARY KEY(chat_id,user_id,word))";
const STATE_DDL: &str = "CREATE TABLE native_personal_word_state(chat_id INTEGER PRIMARY KEY CHECK(chat_id<>0),tokenizer_profile TEXT NOT NULL,fingerprint TEXT NOT NULL,token_policy TEXT NOT NULL,binding TEXT NOT NULL,schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=-1),source_epoch INTEGER NOT NULL CHECK(typeof(source_epoch)='integer' AND source_epoch>=0),applied_epoch INTEGER NOT NULL CHECK(typeof(applied_epoch)='integer' AND applied_epoch>=0 AND applied_epoch<=source_epoch))";
const INDEX_DDL: &str = "CREATE INDEX native_personal_word_rank ON native_personal_word_counts(chat_id,user_id,occurrences DESC,word)";
#[cfg(all(test, feature = "search-turso"))]
const OWNED_ACTOR_INDEX_NAME: &str = "native_offline_stats_actor_created";
#[cfg(all(test, feature = "search-turso"))]
const OWNED_ACTOR_INDEX_DDL: &str = "CREATE INDEX native_offline_stats_actor_created ON telegram_messages(chat_id,user_id,created_at)";

// A source-only bypass invalidates the aggregate even if the caller did not
// install a writer hook. A missing singleton/overflow aborts the transaction.
fn archive_trigger(verb: &str, condition: &str, activity_days: bool) -> (String, String) {
    let name = format!("native_personal_word_source_{}", verb.to_ascii_lowercase());
    let (event, condition) = if verb == "UPDATE" && activity_days {
        let event = format!(
            "UPDATE OF chat_id,message_id,user_id,source_channel_id,text,{}",
            activity::RAW_COLUMNS.join(",")
        );
        let extra = activity::RAW_COLUMNS
            .iter()
            .map(|column| format!("OLD.{column} IS NOT NEW.{column}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        // Keep the scope clause around the full source-row inequality.
        let condition = format!(
            "(OLD.chat_id=chat_id OR NEW.chat_id=chat_id) AND (OLD.chat_id IS NOT NEW.chat_id OR OLD.message_id IS NOT NEW.message_id OR OLD.user_id IS NOT NEW.user_id OR OLD.source_channel_id IS NOT NEW.source_channel_id OR OLD.text IS NOT NEW.text OR {extra})"
        );
        (event, condition)
    } else {
        let event = if verb == "UPDATE" {
            "UPDATE OF chat_id,message_id,user_id,source_channel_id,text"
        } else {
            verb
        };
        (event.to_owned(), condition.to_owned())
    };
    let ddl = format!(
        "CREATE TRIGGER {name} AFTER {event} ON telegram_messages BEGIN SELECT RAISE(ROLLBACK,'native personal word state unavailable') WHERE (SELECT count(*) FROM {STATE})<>1; SELECT RAISE(ROLLBACK,'native personal word epoch exhausted') WHERE EXISTS(SELECT 1 FROM {STATE} WHERE ({condition}) AND source_epoch>=9223372036854775807); UPDATE {STATE} SET source_epoch=source_epoch+1 WHERE ({condition}); END"
    );
    (name, ddl)
}
fn objects(
    activity_days: bool,
    reaction_totals: bool,
) -> BTreeMap<(String, String), (String, String)> {
    let mut result = BTreeMap::new();
    for (kind, name, table, ddl) in [
        ("table", COUNTS, COUNTS, COUNTS_DDL),
        ("table", STATE, STATE, STATE_DDL),
        ("index", "native_personal_word_rank", COUNTS, INDEX_DDL),
    ] {
        result.insert((kind.into(), name.into()), (table.into(), ddl.into()));
    }
    for (verb, cond) in [
        ("INSERT", "NEW.chat_id=chat_id"),
        ("DELETE", "OLD.chat_id=chat_id"),
        (
            "UPDATE",
            "(OLD.chat_id=chat_id OR NEW.chat_id=chat_id) AND (OLD.chat_id IS NOT NEW.chat_id OR OLD.message_id IS NOT NEW.message_id OR OLD.user_id IS NOT NEW.user_id OR OLD.source_channel_id IS NOT NEW.source_channel_id OR OLD.text IS NOT NEW.text)",
        ),
    ] {
        let (name, ddl) = archive_trigger(verb, cond, activity_days);
        result.insert(("trigger".into(), name), ("telegram_messages".into(), ddl));
    }
    for (verb, cond) in [
        ("INSERT", "NEW.chat_id=chat_id"),
        ("DELETE", "OLD.chat_id=chat_id"),
        (
            "UPDATE",
            "NEW.chat_id=chat_id AND OLD.chat_id=chat_id AND OLD.user_id=NEW.user_id AND OLD.word=NEW.word",
        ),
    ] {
        let name = format!("native_personal_word_count_{}", verb.to_ascii_lowercase());
        let ddl = format!(
            "CREATE TRIGGER {name} BEFORE {verb} ON {COUNTS} BEGIN SELECT RAISE(ROLLBACK,'native personal word write without pending source') WHERE NOT EXISTS(SELECT 1 FROM {STATE} WHERE ({cond}) AND source_epoch=applied_epoch+1); END"
        );
        result.insert(("trigger".into(), name), (COUNTS.into(), ddl));
    }
    for (name, ddl) in [
        (
            "native_personal_word_state_delete",
            format!(
                "CREATE TRIGGER native_personal_word_state_delete BEFORE DELETE ON {STATE} BEGIN SELECT RAISE(ROLLBACK,'native personal word state reset forbidden'); END"
            ),
        ),
        (
            "native_personal_word_state_insert",
            format!(
                "CREATE TRIGGER native_personal_word_state_insert BEFORE INSERT ON {STATE} BEGIN SELECT RAISE(ROLLBACK,'native personal word state reset forbidden'); END"
            ),
        ),
        (
            "native_personal_word_state_update",
            format!(
                "CREATE TRIGGER native_personal_word_state_update BEFORE UPDATE ON {STATE} WHEN NEW.chat_id IS NOT OLD.chat_id OR NEW.tokenizer_profile IS NOT OLD.tokenizer_profile OR NEW.fingerprint IS NOT OLD.fingerprint OR NEW.token_policy IS NOT OLD.token_policy OR NEW.binding IS NOT OLD.binding OR NOT ((OLD.schema_cookie=-1 AND NEW.schema_cookie>=0 AND NEW.source_epoch=OLD.source_epoch AND NEW.applied_epoch=OLD.applied_epoch) OR (OLD.schema_cookie>=0 AND NEW.schema_cookie IS OLD.schema_cookie AND ((NEW.source_epoch=OLD.source_epoch+1 AND NEW.applied_epoch=OLD.applied_epoch) OR (NEW.source_epoch=OLD.source_epoch AND NEW.applied_epoch=OLD.applied_epoch+1 AND NEW.applied_epoch=NEW.source_epoch)))) BEGIN SELECT RAISE(ROLLBACK,'native personal word state transition forbidden'); END"
            ),
        ),
    ] {
        result.insert(("trigger".into(), name.into()), (STATE.into(), ddl));
    }
    if activity_days {
        activity::add_objects(&mut result);
    }
    if reaction_totals {
        reactions::add_objects(&mut result);
    }
    result
}

pub(crate) type Objects = BTreeMap<(String, String), (String, String)>;
/// Same pinned parser/AST renderer as the actual archive; never use its
/// observed trigger text as the trusted expectation. See native_revision.
async fn canonical_objects(activity_days: bool, reaction_totals: bool) -> anyhow::Result<Objects> {
    canonical_objects_selected(activity_days, reaction_totals, false).await
}
fn objects_selected(activity_days: bool, reaction_totals: bool, shared_lexical: bool) -> Objects {
    let result = objects(activity_days, reaction_totals);
    #[cfg(any(test, feature = "turso-origin-audit"))]
    let mut result = result;
    #[cfg(any(test, feature = "turso-origin-audit"))]
    if shared_lexical {
        result.insert(
            ("table".into(), COUNTS.into()),
            (COUNTS.into(), shared_schema::COUNTS_DDL.into()),
        );
        result.insert(
            ("index".into(), "native_personal_word_rank".into()),
            (COUNTS.into(), shared_schema::RANK_DDL.into()),
        );
        result.insert(
            ("index".into(), "native_personal_word_token".into()),
            (COUNTS.into(), shared_schema::TOKEN_DDL.into()),
        );
        // Eligibility is deterministic and immutable across count updates.
        let (_, ddl) = result
            .get_mut(&("trigger".into(), "native_personal_word_count_update".into()))
            .expect("existing canonical count update guard");
        *ddl = ddl.replace(
            "OLD.word=NEW.word",
            "OLD.word=NEW.word AND OLD.personal_eligible=NEW.personal_eligible",
        );
    }
    #[cfg(not(any(test, feature = "turso-origin-audit")))]
    {
        let _ = shared_lexical;
    }
    result
}
async fn canonical_objects_selected(
    activity_days: bool,
    reaction_totals: bool,
    shared_lexical: bool,
) -> anyhow::Result<Objects> {
    let db = turso::Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    let extra = if activity_days {
        activity::SCRATCH_COLUMNS
    } else {
        ""
    };
    conn.execute(&format!("CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,text TEXT{extra})"),()).await?;
    if reaction_totals {
        conn.execute("CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER)",()).await?;
        conn.execute("CREATE TABLE telegram_message_reactions(id INTEGER,chat_id INTEGER,message_id INTEGER,user_id INTEGER,old_reactions TEXT,new_reactions TEXT)",()).await?;
    }
    let mut result = objects_selected(activity_days, reaction_totals, shared_lexical);
    for kind in ["table", "index", "trigger"] {
        for ((object_kind, _), (_, sql)) in &result {
            if object_kind == kind {
                conn.execute(sql, ()).await?;
            }
        }
    }
    for ((kind, name), (target, sql)) in &mut result {
        let mut rows = conn
            .query(
                "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?1",
                (name.as_str(),),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .context("canonical personal word schema object absent")?;
        ensure!(
            row.get::<String>(0)? == *kind
                && row.get::<String>(1)? == *target
                && rows.next().await?.is_none(),
            "canonical personal word schema identity mismatch"
        );
        *sql = row.get(2)?;
    }
    Ok(result)
}
#[cfg(any(all(test, feature = "search-turso"), feature = "turso-origin-audit"))]
async fn canonical_shared_lexical_reports() -> anyhow::Result<Objects> {
    let name = "native_topword_reply_intents".to_owned();
    let mut canonical = canonical_objects_selected(true, true, true).await?;
    ensure!(
        canonical
            .insert(
                ("table".into(), name.clone()),
                (
                    name,
                    crate::features::stats::native_topword::INTENT_DDL
                        .trim_end_matches(';')
                        .to_owned()
                )
            )
            .is_none(),
        "shared lexical receipt layout collision"
    );
    Ok(canonical)
}
#[cfg(any(all(test, feature = "search-turso"), feature = "turso-origin-audit"))]
fn add_unified_stats_objects(canonical: &mut Objects) -> anyhow::Result<()> {
    for (name, ddl) in [
        (
            "native_stats_reply_batches",
            crate::features::stats::native_topword::BATCH_DDL,
        ),
        (
            "native_stats_reply_pages",
            crate::features::stats::native_topword::PAGE_DDL,
        ),
    ] {
        ensure!(
            canonical
                .insert(
                    ("table".into(), name.to_owned()),
                    (name.to_owned(), ddl.trim().trim_end_matches(';').to_owned())
                )
                .is_none(),
            "unified stats receipt object collision"
        );
    }
    Ok(())
}
/// Exact independently authored shared lexical, activity, reaction and stats
/// fragments only. This does not construct an Activation, select a source,
/// backfill, register a writer or authorize a runtime owner.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn canonical_actual_import_personal_objects() -> anyhow::Result<Objects> {
    let mut canonical = canonical_shared_lexical_reports().await?;
    add_unified_stats_objects(&mut canonical)?;
    Ok(canonical)
}

async fn schema_cookie(conn: &Connection) -> anyhow::Result<i64> {
    let mut rows = conn.query("PRAGMA schema_version", ()).await?;
    let cookie = rows
        .next()
        .await?
        .context("missing personal word schema cookie")?
        .get::<i64>(0)?;
    ensure!(
        cookie >= 0 && rows.next().await?.is_none(),
        "invalid personal word schema cookie"
    );
    Ok(cookie)
}

/// Explicit composed owner program. A new activity generation is not an
/// in-place upgrade of the previous words-only composed witness.
#[cfg(all(test, feature = "search-turso"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComposedPersonalMode {
    WordsV1,
    ActivityV2,
    ReactionV3,
    RagActivityV1,
    CursedLocalV1,
    CursedProfileV1,
    CursedLexicalV1,
    CursedUnifiedV1,
    CursedUnifiedIngressV1,
    CursedUnifiedIngressDurableV1,
    CursedUnifiedIngressMixedV1,
    CursedUnifiedIngressEditV1,
    CursedUnifiedIngressVoiceV1,
    CursedUnifiedIngressStatsV1,
    CursedUnifiedActorIndexV1,
}
#[cfg(all(test, feature = "search-turso"))]
impl ComposedPersonalMode {
    pub(crate) fn activity_days(self) -> bool {
        matches!(
            self,
            Self::ActivityV2
                | Self::ReactionV3
                | Self::RagActivityV1
                | Self::CursedLocalV1
                | Self::CursedProfileV1
                | Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn reaction_totals(self) -> bool {
        matches!(
            self,
            Self::ReactionV3
                | Self::CursedLocalV1
                | Self::CursedProfileV1
                | Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn rag(self) -> bool {
        matches!(
            self,
            Self::RagActivityV1
                | Self::CursedLocalV1
                | Self::CursedProfileV1
                | Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn cursed(self) -> bool {
        matches!(
            self,
            Self::CursedLocalV1
                | Self::CursedProfileV1
                | Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn profile(self) -> bool {
        matches!(
            self,
            Self::CursedProfileV1
                | Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn shared_lexical(self) -> bool {
        matches!(
            self,
            Self::CursedLexicalV1
                | Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn unified_stats(self) -> bool {
        matches!(
            self,
            Self::CursedUnifiedV1
                | Self::CursedUnifiedIngressV1
                | Self::CursedUnifiedIngressDurableV1
                | Self::CursedUnifiedIngressMixedV1
                | Self::CursedUnifiedIngressEditV1
                | Self::CursedUnifiedIngressVoiceV1
                | Self::CursedUnifiedIngressStatsV1
                | Self::CursedUnifiedActorIndexV1
        )
    }
    pub(crate) fn actor_index(self) -> bool {
        self == Self::CursedUnifiedActorIndexV1
    }
    pub(crate) fn valid_source(self, plan: NativeProjectionPlan) -> bool {
        (plan.ingress_receipt_v7 == (self == Self::CursedUnifiedIngressV1))
            && (plan.ingress_receipt_v8 == (self == Self::CursedUnifiedIngressDurableV1))
            && (plan.ingress_receipt_v9 == (self == Self::CursedUnifiedIngressMixedV1))
            && (plan.ingress_receipt_v10 == (self == Self::CursedUnifiedIngressEditV1))
            && (plan.ingress_receipt_v11 == (self == Self::CursedUnifiedIngressVoiceV1))
            && (plan.ingress_receipt_v12 == (self == Self::CursedUnifiedIngressStatsV1))
            && (!plan.ingress_receipt_v12 || cfg!(all(feature = "voice", feature = "ask")))
            && (!(plan.ingress_receipt_v7
                || plan.ingress_receipt_v8
                || plan.ingress_receipt_v9
                || plan.ingress_receipt_v10
                || plan.ingress_receipt_v11
                || plan.ingress_receipt_v12)
                || plan.full_cursed_fixture())
            && (plan.shadow_queue_floor.is_none()
                || (plan.full_cursed_fixture()
                    && matches!(
                        self,
                        Self::CursedUnifiedV1
                            | Self::CursedUnifiedIngressV1
                            | Self::CursedUnifiedIngressDurableV1
                            | Self::CursedUnifiedIngressMixedV1
                            | Self::CursedUnifiedIngressEditV1
                            | Self::CursedUnifiedIngressVoiceV1
                            | Self::CursedUnifiedIngressStatsV1
                    )))
            && self.rag() == plan.rag.is_some()
            && self.profile() == plan.profile_observation_floor.is_some()
            && (!self.cursed()
                || plan.rag_source
                    == crate::db::native_stage::NativeRagSource::CursedEmptyFixtureV1
                || (self == Self::CursedUnifiedIngressStatsV1
                    && plan.rag_source
                        == crate::db::native_stage::NativeRagSource::CursedTerminalLegacyFixtureV1
                    && plan.full_cursed_fixture()))
    }
    pub(crate) fn witness_version(self) -> u32 {
        match self {
            Self::WordsV1 => 3,
            Self::ActivityV2 => 4,
            Self::ReactionV3 => 5,
            Self::RagActivityV1 => 6,
            Self::CursedLocalV1 => 8,
            Self::CursedProfileV1 => 9,
            Self::CursedLexicalV1 => 10,
            Self::CursedUnifiedV1 => 11,
            Self::CursedUnifiedIngressV1 => 0, // no durable witness
            Self::CursedUnifiedIngressStatsV1 => 0, // private v12, no external witness
            Self::CursedUnifiedIngressVoiceV1 => 0, // private v11, no external witness
            Self::CursedUnifiedIngressEditV1 => 0, // private v10, no durable witness
            Self::CursedUnifiedIngressMixedV1 => 0, // private v9, no durable witness
            Self::CursedUnifiedIngressDurableV1 => 0, // separate witness format, never the old selector
            Self::CursedUnifiedActorIndexV1 => 12,
        }
    }
}

/// Shared bootstrap kernel, not an Activation or source/owner authority.
/// Both old staged wrappers and the private actual initial composition use
/// the same DDL, source-derived counts/readback and epoch initialization.
struct PersonalBootstrap<'a> {
    chat: i64,
    profile: PgLexicalProfile,
    binding: &'a str,
    policy: &'a str,
    user_reports: bool,
    activity_zone: Option<&'a teloxide::utils::time::TimeContext>,
    reaction_totals: bool,
    shared_lexical: bool,
    unified_stats: bool,
    #[cfg(all(test, feature = "search-turso"))]
    actor_index: bool,
}
impl PersonalBootstrap<'_> {
    async fn prepare(&self, tx: &turso::transaction::Transaction<'_>) -> anyhow::Result<String> {
        #[cfg(any(test, feature = "turso-origin-audit"))]
        if self.shared_lexical {
            tx.execute(shared::COUNTS_DDL, ()).await?;
            tx.execute(shared::RANK_DDL, ()).await?;
            tx.execute(shared::TOKEN_DDL, ()).await?;
        }
        if !self.shared_lexical {
            tx.execute(COUNTS_DDL, ()).await?;
        }
        tx.execute(STATE_DDL, ()).await?;
        if !self.shared_lexical {
            tx.execute(INDEX_DDL, ()).await?;
        }
        if self.activity_zone.is_some() {
            tx.execute(activity::DDL, ()).await?;
        }
        if self.reaction_totals {
            tx.execute(reactions::DDL, ()).await?;
        }
        if self.user_reports {
            tx.execute(crate::features::stats::native_topword::INTENT_DDL, ())
                .await?;
        }

        if self.unified_stats {
            tx.execute(crate::features::stats::native_topword::BATCH_DDL, ())
                .await?;
            tx.execute(crate::features::stats::native_topword::PAGE_DDL, ())
                .await?;
        }

        // A new composed test generation owns this exact index. DDL is
        // part of the existing joint bootstrap transaction, before BOTH seals.
        #[cfg(all(test, feature = "search-turso"))]
        if self.actor_index {
            tx.execute(OWNED_ACTOR_INDEX_DDL, ()).await?;
        }
        let suffix = if self.activity_zone.is_some() {
            activity::SELECT_SUFFIX
        } else {
            ""
        };
        let sql = format!(
            "SELECT user_id,source_channel_id,text{suffix} FROM telegram_messages WHERE chat_id=?1"
        );
        let mut rows = tx.query(&sql, (self.chat,)).await?;
        let mut counts = BTreeMap::new();
        #[cfg(any(test, feature = "turso-origin-audit"))]
        let mut shared_counts = shared::Counts::new();
        let mut days = activity::DayCounts::new();
        while let Some(row) = rows.next().await? {
            let item = LexicalRow::from_row(&row, self.activity_zone)?;
            #[cfg(any(test, feature = "turso-origin-audit"))]
            if self.shared_lexical {
                shared::add_backfill(&mut shared_counts, &item, self.profile)?;
            }
            if !self.shared_lexical {
                add_tokens(&mut counts, Some(&item), self.profile, 1)?;
            }
            activity::add_delta(&mut days, item.activity.as_ref(), 1)?;
        }
        drop(rows);
        #[cfg(any(test, feature = "turso-origin-audit"))]
        if self.shared_lexical {
            shared::insert_backfill(tx, self.chat, &shared_counts).await?;
        }
        for ((user, word), count) in &counts {
            tx.execute(
                "INSERT INTO native_personal_word_counts VALUES(?1,?2,?3,?4)",
                (self.chat, *user, word.as_str(), *count),
            )
            .await?;
        }
        if self.activity_zone.is_some() {
            activity::backfill(tx, self.chat, &days).await?;
        }
        let reaction_digest = if self.reaction_totals {
            Some(reactions::backfill(tx, self.chat).await?)
        } else {
            None
        };
        tx.execute(
            "INSERT INTO native_personal_word_state VALUES(?1,?2,?3,?4,?5,-1,0,0)",
            turso::params![
                self.chat,
                PgLexicalProfile::profile_id(),
                PgLexicalProfile::fingerprint(),
                self.policy,
                self.binding
            ],
        )
        .await?;
        for ((kind, _), (_, ddl)) in objects_selected(
            self.activity_zone.is_some(),
            self.reaction_totals,
            self.shared_lexical,
        ) {
            if kind == "trigger" {
                tx.execute(&ddl, ()).await?;
            }
        }
        // Verify materialized rows against the source-derived canonical map
        // inside this exact snapshot, independently of insert return counts.
        #[cfg(any(test, feature = "turso-origin-audit"))]
        let shared_digest = if self.shared_lexical {
            Some(shared::verify_backfill(tx, self.chat, &shared_counts).await?)
        } else {
            None
        };
        #[cfg(not(any(test, feature = "turso-origin-audit")))]
        let shared_digest: Option<String> = None;
        let digest_input = if let Some(shared_digest) = shared_digest {
            serde_json::to_vec(&(
                shared_digest,
                days.iter().collect::<Vec<_>>(),
                reaction_digest,
            ))?
        } else {
            let mut stored=tx.query("SELECT user_id,word,occurrences FROM native_personal_word_counts WHERE chat_id=?1 ORDER BY user_id,word COLLATE BINARY",(self.chat,)).await?;
            for ((user, word), count) in &counts {
                let row = stored
                    .next()
                    .await?
                    .context("missing backfilled personal word count")?;
                ensure!(
                    row.get::<i64>(0)? == *user
                        && row.get::<String>(1)? == *word
                        && row.get::<i64>(2)? == *count,
                    "backfill personal word count mismatch"
                );
            }
            ensure!(
                stored.next().await?.is_none(),
                "unexpected backfilled personal word count"
            );
            drop(stored);
            let word_rows = counts.iter().collect::<Vec<_>>();
            if let Some(reaction_digest) = reaction_digest {
                serde_json::to_vec(&(word_rows, days.iter().collect::<Vec<_>>(), reaction_digest))?
            } else if self.activity_zone.is_some() {
                serde_json::to_vec(&(word_rows, days.iter().collect::<Vec<_>>()))?
            } else {
                serde_json::to_vec(&word_rows)?
            }
        };
        let digest = Sha256::digest(digest_input)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        Ok(digest)
    }
}
async fn validate_materialized_scope(
    conn: &Connection,
    chat: i64,
    activity_days: bool,
    reaction_totals: bool,
) -> anyhow::Result<()> {
    validate_aggregate_scope(conn, chat).await?;
    if activity_days {
        activity::validate_scope(conn, chat).await?;
    }
    if reaction_totals {
        reactions::validate_scope(conn, chat).await?;
    }
    Ok(())
}
async fn personal_epochs(
    conn: &Connection,
    chat: i64,
    policy: &str,
    binding: &str,
) -> anyhow::Result<(i64, i64)> {
    let mut rows=conn.query("SELECT chat_id,tokenizer_profile,fingerprint,token_policy,binding,schema_cookie,source_epoch,applied_epoch FROM native_personal_word_state",()).await?;
    let row = rows
        .next()
        .await?
        .context("missing personal word activation")?;
    ensure!(
        row.get::<i64>(0)? == chat
            && row.get::<String>(1)? == PgLexicalProfile::profile_id()
            && row.get::<String>(2)? == PgLexicalProfile::fingerprint()
            && row.get::<String>(3)? == policy
            && row.get::<String>(4)? == binding,
        "personal word activation mismatch"
    );
    let cookie = row.get::<i64>(5)?;
    let source = row.get::<i64>(6)?;
    let applied = row.get::<i64>(7)?;
    ensure!(
        cookie >= 0
            && source >= 0
            && applied >= 0
            && applied <= source
            && rows.next().await?.is_none(),
        "invalid personal word epoch"
    );
    drop(rows);
    ensure!(
        schema_cookie(conn).await? == cookie,
        "personal word schema epoch changed"
    );
    Ok((source, applied))
}

/// Cookie CAS only. Caller must still validate its exact independently
/// bound schema/source and materialized state. No owner authority here.
pub(crate) async fn seal_personal_cookie(
    tx: &turso::transaction::Transaction<'_>,
) -> anyhow::Result<()> {
    let cookie = schema_cookie(tx).await?;
    ensure!(
        tx.execute(
            "UPDATE native_personal_word_state SET schema_cookie=?1 WHERE schema_cookie=-1",
            (cookie,)
        )
        .await?
            == 1,
        "personal word schema seal lost"
    );
    Ok(())
}

/// Private actual-import bootstrap ingredients, not a selected fixture
/// Activation. Caller must hold and qualify the exact initial transaction.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn prepare_actual_initial_personal(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    profile: PgLexicalProfile,
    binding: &str,
) -> anyhow::Result<String> {
    ensure!(
        chat < 0 && binding.len() == 64 && binding.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid actual initial personal binding"
    );
    let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
    PersonalBootstrap {
        chat,
        profile,
        binding,
        policy: shared::POLICY,
        user_reports: true,
        activity_zone: Some(&zone),
        reaction_totals: true,
        shared_lexical: true,
        unified_stats: true,
        #[cfg(all(test, feature = "search-turso"))]
        actor_index: false,
    }
    .prepare(tx)
    .await
}
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn validate_actual_initial_personal(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    binding: &str,
) -> anyhow::Result<()> {
    validate_materialized_scope(tx, chat, true, true).await?;
    ensure!(
        personal_epochs(tx, chat, shared::POLICY, binding).await? == (0, 0),
        "actual initial personal epoch mismatch"
    );
    Ok(())
}

/// Actual full66 owner read-only epoch verification uses exactly the same
/// persisted shared-lexical policy and binding as the initial bootstrap.
/// No projection plan, activation/writer capability, or new aggregate policy.
#[cfg(feature = "turso-origin-audit")]
pub(crate) async fn require_actual_shared_personal_epoch(
    conn: &Connection,
    chat: i64,
    binding: &str,
) -> anyhow::Result<i64> {
    let (source, applied) = personal_epochs(conn, chat, shared::POLICY, binding).await?;
    ensure!(
        source == applied,
        "stale actual personal word aggregate; explicit rebuild required"
    );
    Ok(source)
}

/// Exact selected personal word ordering and eligibility kernel. Callers
/// must verify the source/scope/current aggregate epoch before entering.
async fn ranked_top_words_on(
    conn: &Connection,
    chat: i64,
    shared_lexical: bool,
    user: i64,
    stop_words: &[&str],
    limit: usize,
    order: PersonalWordOrder,
) -> anyhow::Result<Vec<(String, i64)>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let sql = if shared_lexical {
        "SELECT word,occurrences FROM native_personal_word_counts INDEXED BY native_personal_word_rank WHERE chat_id=?1 AND user_id=?2 AND personal_eligible=1 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0 ORDER BY occurrences DESC,word COLLATE BINARY ASC"
    } else {
        "SELECT word,occurrences FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0 ORDER BY occurrences DESC,word COLLATE BINARY ASC"
    };
    let mut rows = conn
        .query(sql, (chat, user, TELEGRAM_SERVICE_USER_ID))
        .await?;
    let mut selected: Vec<(String, i64)> = Vec::with_capacity(limit.min(64));
    while let Some(row) = rows.next().await? {
        let word = row.get::<String>(0)?;
        let count = row.get::<i64>(1)?;
        #[cfg(any(test, feature = "turso-origin-audit"))]
        if shared_lexical {
            ensure!(
                shared::eligibility(&word) == 1,
                "invalid shared personal eligibility"
            );
        }
        ensure!(count > 0, "invalid personal word count");
        if stop_words.contains(&word.as_str()) {
            continue;
        }
        if let Some(previous) = selected.last() {
            ensure!(previous.1 >= count, "personal word count order mismatch");
            if previous.1 == count {
                ensure!(
                    order == PersonalWordOrder::StableUtf8V1,
                    "personal word rank needs exact qualified locale tie comparator"
                );
                ensure!(
                    previous.0.as_bytes() < word.as_bytes(),
                    "personal word stable UTF8 order mismatch"
                );
            }
        }
        // Examine the first eligible item outside the requested prefix
        // to reject a count tie even if it would otherwise be truncated.
        if selected.len() == limit {
            break;
        }
        selected.push((word, count));
    }
    Ok(selected)
}

/// Full current materialized activity, falling back only when the exact
/// historical reaction reducer cannot represent a valid legacy source fact.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) async fn actual_personal_report_inputs_on(
    conn: &Connection,
    source: &crate::db::ActualFull66RevisionSource,
    user: i64,
    stop_words: &[&str],
    limit: usize,
) -> anyhow::Result<(
    Option<crate::features::stats::repo::UserActivitySummary>,
    Vec<(String, i64)>,
)> {
    use crate::features::stats::repo::{UserActivityExtras, UserActivitySummary};
    let (chat, _, binding) = source.personal_context();
    ensure!(user > 0, "actual personal report user identity invalid");
    source.verify_cold_schema_on(conn).await?;
    validate_materialized_scope(conn, chat, true, true).await?;
    require_actual_shared_personal_epoch(conn, chat, binding).await?;
    let (mut activity, active_days) = activity::totals(conn, chat, user).await?;
    let summary = match reactions::read_fast(conn, chat, user).await? {
        Some((received, given)) => {
            activity.reactions_received = received;
            Some(UserActivitySummary {
                activity,
                extras: UserActivityExtras {
                    active_days,
                    reactions_given: given,
                    replies_to_bot: 0,
                    post_comments: 0,
                },
            })
        }
        None => None,
    };
    let top_words = ranked_top_words_on(
        conn,
        chat,
        true,
        user,
        stop_words,
        limit,
        PersonalWordOrder::StableUtf8V1,
    )
    .await?;
    Ok((summary, top_words))
}

/// Separate opt-in plan; unchanged old NativeProjectionPlan witness encoding.
/// Scope and receipt are caller-pinned from independent corrective v3 proof.
#[derive(Clone)]
enum ActivationSource {
    Projection(NativeProjectionPlan),
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualFull66Mock {
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
        source: crate::db::ActualFull66RevisionSource,
    },
    #[cfg(all(feature = "turso-origin-audit", unix))]
    ActualFull66V4 {
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        source: crate::db::ActualFull66RevisionSource,
    },
}
#[derive(Clone)]
pub(crate) struct Activation {
    base: ActivationSource,
    chat: i64,
    profile: PgLexicalProfile,
    binding: String,
    canonical: std::sync::Arc<Objects>,
    user_reports: bool,
    activity_zone: Option<teloxide::utils::time::TimeContext>,
    reaction_totals: bool,
    #[cfg(any(test, feature = "turso-origin-audit"))]
    shared_lexical: bool,
    #[cfg(any(test, feature = "turso-origin-audit"))]
    unified_stats: bool,
    #[cfg(all(test, feature = "search-turso"))]
    actor_index: bool,
    #[cfg(all(test, feature = "search-turso"))]
    composed: bool,
}
impl Activation {
    #[allow(dead_code)] // explicit local staged activation only
    pub(crate) async fn new(
        base: NativeProjectionPlan,
        chat: i64,
        profile: PgLexicalProfile,
        receipt_sha256: &str,
    ) -> anyhow::Result<Self> {
        ensure!(
            base.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3
                && chat != 0
                && receipt_sha256.len() == 64
                && receipt_sha256.bytes().all(|c| c.is_ascii_hexdigit()),
            "personal words require the explicit corrective v3 scope and independent receipt"
        );
        let binding = Sha256::digest(serde_json::to_vec(&(
            base,
            chat,
            receipt_sha256,
            PgLexicalProfile::profile_id(),
            PgLexicalProfile::fingerprint(),
            POLICY,
            format!("{:?}", profile.recorded_collation_version()),
        ))?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
        Ok(Self {
            base: ActivationSource::Projection(base),
            chat,
            profile,
            binding,
            canonical: std::sync::Arc::new(canonical_objects(false, false).await?),
            user_reports: false,
            activity_zone: None,
            reaction_totals: false,
            #[cfg(any(test, feature = "turso-origin-audit"))]
            shared_lexical: false,
            #[cfg(any(test, feature = "turso-origin-audit"))]
            unified_stats: false,
            #[cfg(all(test, feature = "search-turso"))]
            actor_index: false,
            #[cfg(all(test, feature = "search-turso"))]
            composed: false,
        })
    }
    /// Optional explicit v3 personal-report receipt program. The existing
    /// archive-only activation and source witness remain byte-stable.
    pub(crate) async fn new_user_reports(
        base: NativeProjectionPlan,
        chat: i64,
        profile: PgLexicalProfile,
        receipt_sha256: &str,
    ) -> anyhow::Result<Self> {
        let mut activation = Self::new(base, chat, profile, receipt_sha256).await?;
        activation.binding = Sha256::digest(format!(
            "{}:personal-user-reports-v1:stable-utf8-v1",
            activation.binding
        ))
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
        let name = "native_topword_reply_intents".to_owned();
        ensure!(
            std::sync::Arc::make_mut(&mut activation.canonical)
                .insert(
                    ("table".into(), name.clone()),
                    (
                        name,
                        crate::features::stats::native_topword::INTENT_DDL
                            .trim_end_matches(';')
                            .to_owned()
                    )
                )
                .is_none(),
            "personal report receipt layout collision"
        );
        activation.user_reports = true;
        Ok(activation)
    }
    /// New explicit day aggregate program. Old lexical, personal-report V1
    /// and composed V1 bindings/DDL remain byte-for-byte unchanged.
    #[allow(dead_code)] // explicit local staged activation only
    pub(crate) async fn new_user_reports_with_activity(
        base: NativeProjectionPlan,
        chat: i64,
        profile: PgLexicalProfile,
        receipt_sha256: &str,
    ) -> anyhow::Result<Self> {
        let mut activation = Self::new_user_reports(base, chat, profile, receipt_sha256).await?;
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
        let fingerprint = activity::timezone_fingerprint(&zone);
        activation.binding = Sha256::digest(serde_json::to_vec(&(
            "native-personal-user-reports-v2-activity-days-v1",
            &activation.binding,
            activity::POLICY,
            &fingerprint,
        ))?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
        let name = "native_topword_reply_intents".to_owned();
        let mut canonical = canonical_objects(true, false).await?;
        ensure!(
            canonical
                .insert(
                    ("table".into(), name.clone()),
                    (
                        name,
                        crate::features::stats::native_topword::INTENT_DDL
                            .trim_end_matches(';')
                            .to_owned()
                    )
                )
                .is_none(),
            "activity report receipt layout collision"
        );
        activation.canonical = std::sync::Arc::new(canonical);
        activation.activity_zone = Some(zone);
        Ok(activation)
    }
    #[cfg(all(test, feature = "search-turso"))]
    async fn new_user_reports_with_reactions(
        base: NativeProjectionPlan,
        chat: i64,
        profile: PgLexicalProfile,
        receipt_sha256: &str,
    ) -> anyhow::Result<Self> {
        let mut activation =
            Self::new_user_reports_with_activity(base, chat, profile, receipt_sha256).await?;
        activation.binding = Sha256::digest(serde_json::to_vec(&(
            "native-personal-user-reports-v3-reaction-totals-v1",
            &activation.binding,
            "snapshot-positive-i128-event-additions-v1",
        ))?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
        let name = "native_topword_reply_intents".to_owned();
        let mut canonical = canonical_objects(true, true).await?;
        ensure!(
            canonical
                .insert(
                    ("table".into(), name.clone()),
                    (
                        name,
                        crate::features::stats::native_topword::INTENT_DDL
                            .trim_end_matches(';')
                            .to_owned()
                    )
                )
                .is_none(),
            "reaction report receipt collision"
        );
        activation.canonical = std::sync::Arc::new(canonical);
        activation.reaction_totals = true;
        Ok(activation)
    }
    pub(crate) fn supports_reaction_totals(&self) -> bool {
        self.reaction_totals
    }
    // Called in the same deferred transaction as activity_totals(). The
    // exact current scope/program is checked even when an unsafe historical
    // source value requires a fall back to the original scan.
    pub(crate) async fn reaction_totals(
        &self,
        conn: &turso::transaction::Transaction<'_>,
        user: i64,
    ) -> anyhow::Result<Option<(i64, i64)>> {
        ensure!(self.reaction_totals, "reaction aggregate mode not selected");
        self.epoch(conn).await?;
        reactions::read_fast(conn, self.chat, user).await
    }
    pub(crate) fn supports_shared_lexical(&self) -> bool {
        #[cfg(any(test, feature = "turso-origin-audit"))]
        {
            self.shared_lexical
        }
        #[cfg(not(any(test, feature = "turso-origin-audit")))]
        {
            false
        }
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn supports_actor_index(&self) -> bool {
        self.actor_index
    }
    pub(crate) fn supports_unified_stats(&self) -> bool {
        #[cfg(any(test, feature = "turso-origin-audit"))]
        {
            self.unified_stats
        }
        #[cfg(not(any(test, feature = "turso-origin-audit")))]
        {
            false
        }
    }
    fn policy(&self) -> &'static str {
        #[cfg(any(test, feature = "turso-origin-audit"))]
        if self.supports_shared_lexical() {
            return shared::POLICY;
        }
        if self.reaction_totals {
            "personal-message-words-v1+activity-days-v1-moscow-05+reaction-totals-v1"
        } else if self.activity_zone.is_some() {
            activity::POLICY
        } else {
            POLICY
        }
    }
    pub(crate) fn supports_activity_days(&self) -> bool {
        self.activity_zone.is_some()
    }
    pub(crate) async fn activity_totals(
        &self,
        conn: &turso::transaction::Transaction<'_>,
        user: i64,
    ) -> anyhow::Result<Option<(crate::features::stats::types::UserActivity, i64)>> {
        if !self.supports_activity_days() {
            return Ok(None);
        }
        self.validate(conn).await?;
        activity::totals(conn, self.chat, user).await.map(Some)
    }

    /// Distinct opt-in combined program; expectations are the independent
    /// canonical revision objects, not a catalog observed from the owner.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn new_composed_user_reports(
        proof: &crate::db::native_stage::AuditedProjectionProof,
        profile: PgLexicalProfile,
        snapshot: &str,
        capture: i64,
        mode: ComposedPersonalMode,
    ) -> anyhow::Result<Self> {
        ensure!(proof.matches(snapshot, capture), "combined origin mismatch");
        ensure!(
            mode.valid_source(proof.plan()),
            "RAG plan requires exact distinct activation mode"
        );
        let mut activation = match mode {
            ComposedPersonalMode::WordsV1 => {
                Self::new_user_reports(proof.plan(), proof.scope(), profile, proof.receipt_sha256())
                    .await?
            }
            ComposedPersonalMode::ActivityV2 | ComposedPersonalMode::RagActivityV1 => {
                Self::new_user_reports_with_activity(
                    proof.plan(),
                    proof.scope(),
                    profile,
                    proof.receipt_sha256(),
                )
                .await?
            }
            ComposedPersonalMode::ReactionV3
            | ComposedPersonalMode::CursedLocalV1
            | ComposedPersonalMode::CursedProfileV1
            | ComposedPersonalMode::CursedLexicalV1
            | ComposedPersonalMode::CursedUnifiedV1
            | ComposedPersonalMode::CursedUnifiedIngressV1
            | ComposedPersonalMode::CursedUnifiedIngressDurableV1
            | ComposedPersonalMode::CursedUnifiedIngressMixedV1
            | ComposedPersonalMode::CursedUnifiedIngressEditV1
            | ComposedPersonalMode::CursedUnifiedIngressVoiceV1
            | ComposedPersonalMode::CursedUnifiedIngressStatsV1
            | ComposedPersonalMode::CursedUnifiedActorIndexV1 => {
                Self::new_user_reports_with_reactions(
                    proof.plan(),
                    proof.scope(),
                    profile,
                    proof.receipt_sha256(),
                )
                .await?
            }
        };
        if mode.shared_lexical() {
            activation.canonical = std::sync::Arc::new(canonical_shared_lexical_reports().await?);
            activation.shared_lexical = true;
        }
        if mode.unified_stats() {
            add_unified_stats_objects(std::sync::Arc::make_mut(&mut activation.canonical))?;
            activation.unified_stats = true;
        }
        if mode.actor_index() {
            let key = ("index".into(), OWNED_ACTOR_INDEX_NAME.into());
            // Canonical stored DDL derived from fixed reviewed SQL in a scratch DB,
            // never from the owner being validated.
            let scratch = turso::Builder::new_local(":memory:").build().await?;
            let c = scratch.connect()?;
            c.execute(
                "CREATE TABLE telegram_messages(chat_id INTEGER,user_id INTEGER,created_at TEXT)",
                (),
            )
            .await?;
            c.execute(OWNED_ACTOR_INDEX_DDL, ()).await?;
            let mut rows = c
                .query(
                    "SELECT type,tbl_name,sql FROM sqlite_schema WHERE name=?1",
                    (OWNED_ACTOR_INDEX_NAME,),
                )
                .await?;
            let r = rows
                .next()
                .await?
                .context("canonical actor index missing")?;
            ensure!(
                r.get::<String>(0)? == "index"
                    && r.get::<String>(1)? == "telegram_messages"
                    && rows.next().await?.is_none(),
                "canonical actor index identity mismatch"
            );
            ensure!(
                std::sync::Arc::make_mut(&mut activation.canonical)
                    .insert(key, ("telegram_messages".into(), r.get::<String>(2)?))
                    .is_none(),
                "actor index program collision"
            );
            activation.actor_index = true;
        }
        let extra = crate::features::search_turso::native_revision::canonical_objects().await?;
        for (key, value) in extra {
            ensure!(
                std::sync::Arc::make_mut(&mut activation.canonical)
                    .insert(key, value)
                    .is_none(),
                "combined activation object collision"
            );
        }
        activation.binding = Sha256::digest(serde_json::to_vec(&(
            match mode {
                ComposedPersonalMode::WordsV1 => "native-personal-search-composed-v1",
                ComposedPersonalMode::ActivityV2 => {
                    "native-personal-search-composed-v2-activity-days-v1"
                }
                ComposedPersonalMode::ReactionV3 => {
                    "native-personal-search-composed-v3-reaction-totals-v1"
                }
                ComposedPersonalMode::RagActivityV1 => {
                    "native-personal-search-composed-rag-activity-v1"
                }
                ComposedPersonalMode::CursedLocalV1 => {
                    "native-personal-search-composed-cursed-local-reactions-rag-v1"
                }
                ComposedPersonalMode::CursedProfileV1 => {
                    "native-personal-search-composed-cursed-profile-v1"
                }
                ComposedPersonalMode::CursedLexicalV1 => {
                    "native-personal-search-composed-cursed-shared-lexical-v1"
                }
                ComposedPersonalMode::CursedUnifiedV1 => {
                    "native-personal-search-composed-cursed-unified-stats-pages-v1"
                }
                ComposedPersonalMode::CursedUnifiedIngressV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-v7"
                }
                ComposedPersonalMode::CursedUnifiedIngressDurableV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-durable-v8"
                }
                ComposedPersonalMode::CursedUnifiedIngressMixedV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-mixed-v9"
                }
                ComposedPersonalMode::CursedUnifiedIngressEditV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-edit-v10"
                }
                ComposedPersonalMode::CursedUnifiedIngressStatsV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-stats-v12"
                }
                ComposedPersonalMode::CursedUnifiedIngressVoiceV1 => {
                    "native-personal-search-composed-cursed-unified-ingress-voice-v11"
                }
                ComposedPersonalMode::CursedUnifiedActorIndexV1 => {
                    "native-personal-search-composed-cursed-unified-stats-actor-index-v1"
                }
            },
            &activation.binding,
            snapshot,
            capture,
        ))?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
        activation.composed = true;
        Ok(activation)
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn composed_objects(&self) -> &Objects {
        &self.canonical
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) fn composed_binding(&self) -> &str {
        &self.binding
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn require_current_epoch(&self, conn: &Connection) -> anyhow::Result<()> {
        self.epoch(conn).await?;
        Ok(())
    }
    pub(crate) fn is_composed(&self) -> bool {
        #[cfg(all(test, feature = "search-turso"))]
        {
            self.composed
        }
        #[cfg(not(all(test, feature = "search-turso")))]
        {
            false
        }
    }
    pub(crate) fn supports_user_reports(&self) -> bool {
        self.user_reports
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn matches_actual_mock(
        &self,
        expected: &std::sync::Arc<crate::db::MockRuntimeAdmission>,
    ) -> bool {
        matches!(&self.base, ActivationSource::ActualFull66Mock { admission, .. } if std::sync::Arc::ptr_eq(admission, expected))
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn is_actual_mock(&self) -> bool {
        matches!(&self.base, ActivationSource::ActualFull66Mock { .. })
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn matches_actual_v4(
        &self,
        expected: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> bool {
        matches!(&self.base, ActivationSource::ActualFull66V4 { owner, .. } if std::sync::Arc::ptr_eq(owner, expected))
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) fn is_actual_full66_plain(&self) -> bool {
        matches!(
            &self.base,
            ActivationSource::ActualFull66Mock { .. } | ActivationSource::ActualFull66V4 { .. }
        )
    }
    pub(crate) fn base_plan(&self) -> anyhow::Result<NativeProjectionPlan> {
        match &self.base {
            ActivationSource::Projection(plan) => Ok(*plan),
            #[cfg(all(feature = "turso-origin-audit", unix))]
            ActivationSource::ActualFull66Mock { .. } | ActivationSource::ActualFull66V4 { .. } => {
                anyhow::bail!("actual full66 personal owner has no synthetic projection plan")
            }
        }
    }
    /// A retained mock owner only; never derives a projection plan or
    /// initializes/backfills a new program. The caller operates on the
    /// admission's same database in its held effect transaction.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn from_actual_mock(
        admission: std::sync::Arc<crate::db::MockRuntimeAdmission>,
    ) -> anyhow::Result<Self> {
        let source = admission.revision_source()?;
        let activation = Self::actual_plain_activation(
            ActivationSource::ActualFull66Mock {
                admission: admission.clone(),
                source: source.clone(),
            },
            &source,
        )?;
        let conn = admission.db().connect()?;
        crate::db::telegram::enable_archive_fk(&conn).await?;
        activation.validate(&conn).await?;
        Ok(activation)
    }

    /// The v4 owner has already entered the exact in-flight predecessor.
    /// No selected projection or DDL initialization can enter this binding.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn from_actual_v4(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
    ) -> anyhow::Result<Self> {
        owner.revalidate_inflight()?;
        let source = owner.revision_source()?;
        let activation = Self::actual_plain_activation(
            ActivationSource::ActualFull66V4 {
                owner: owner.clone(),
                source: source.clone(),
            },
            &source,
        )?;
        let conn = owner.db().connect()?;
        crate::db::telegram::enable_archive_fk(&conn).await?;
        activation.validate(&conn).await?;
        Ok(activation)
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    fn actual_plain_activation(
        base: ActivationSource,
        source: &crate::db::ActualFull66RevisionSource,
    ) -> anyhow::Result<Self> {
        let (chat, profile, binding) = source.personal_context();
        let binding = binding.to_owned();
        let canonical = std::sync::Arc::new(source.canonical_objects().clone());
        let activity_zone = Some(teloxide::utils::time::TimeContext::from_name(
            "Europe/Moscow",
        )?);
        Ok(Self {
            base,
            chat,
            profile,
            binding,
            canonical,
            user_reports: true,
            activity_zone,
            reaction_totals: true,
            shared_lexical: true,
            unified_stats: true,
            #[cfg(all(test, feature = "search-turso"))]
            actor_index: false,
            #[cfg(all(test, feature = "search-turso"))]
            composed: false,
        })
    }
    #[cfg(test)]
    pub(crate) fn lexical_profile(&self) -> PgLexicalProfile {
        self.profile
    }
    pub(crate) fn chat(&self) -> i64 {
        self.chat
    }
    pub(crate) async fn validate(&self, conn: &Connection) -> anyhow::Result<i64> {
        match &self.base {
            ActivationSource::Projection(plan) => {
                plan.validate_exact_objects(conn, self.canonical.as_ref().clone())
                    .await?
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            ActivationSource::ActualFull66Mock { admission, source } => {
                admission.revalidate()?;
                source.verify_cold_schema_on(conn).await?;
                source.verify_mock_owner_on(conn).await?;
            }
            #[cfg(all(feature = "turso-origin-audit", unix))]
            ActivationSource::ActualFull66V4 { owner, source } => {
                owner.revalidate_inflight()?;
                source.verify_cold_schema_on(conn).await?;
                owner.verify_expected_owner_on(conn).await?;
            }
        }
        validate_materialized_scope(
            conn,
            self.chat,
            self.supports_activity_days(),
            self.reaction_totals,
        )
        .await?;
        self.epoch(conn).await
    }
    async fn epoch(&self, conn: &Connection) -> anyhow::Result<i64> {
        let (source, applied) = self.epochs(conn).await?;
        ensure!(
            source == applied,
            "stale personal word aggregate; explicit rebuild required"
        );
        Ok(source)
    }
    async fn epochs(&self, conn: &Connection) -> anyhow::Result<(i64, i64)> {
        personal_epochs(conn, self.chat, self.policy(), &self.binding).await
    }
    /// Initial bounded local activation, all rows/source state in one writer
    /// transaction. Existing active generation cannot be silently replaced.
    #[allow(dead_code)] // explicit local staged activation only
    pub(crate) async fn install(&self, conn: &mut Connection) -> anyhow::Result<String> {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        ensure!(
            !self.is_composed() && self.base_plan()?.rag.is_none(),
            "combined activation requires joint bootstrap"
        );
        self.base_plan()?.validate_relations(&tx).await?;
        let digest = self.prepare(&tx).await?;
        self.seal(&tx).await?;
        tx.commit().await?;
        Ok(digest)
    }
    /// Both bootstrap programs are prepared in a caller-owned immediate
    /// transaction, and no cookie is sealed until all DDL is complete.
    pub(crate) async fn prepare(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> anyhow::Result<String> {
        self.base_plan()?;
        PersonalBootstrap {
            chat: self.chat,
            profile: self.profile,
            binding: &self.binding,
            policy: self.policy(),
            user_reports: self.user_reports,
            activity_zone: self.activity_zone.as_ref(),
            reaction_totals: self.reaction_totals,
            shared_lexical: self.supports_shared_lexical(),
            unified_stats: self.supports_unified_stats(),
            #[cfg(all(test, feature = "search-turso"))]
            actor_index: self.supports_actor_index(),
        }
        .prepare(tx)
        .await
    }
    pub(crate) async fn seal(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> anyhow::Result<()> {
        self.base_plan()?;
        seal_personal_cookie(tx).await?;
        self.validate(tx).await?;
        Ok(())
    }
    /// Index-backed candidate prefix for the existing /me renderer. Do not
    /// substitute UTF-8 byte order for qualified PG collation: any tie in
    /// the visible prefix or its cutoff requires an exact comparator.
    /// A caller must fail closed on this error (not send an empty report).
    #[allow(dead_code)] // internal staged consumer, no command dispatch yet
    pub(crate) async fn qualified_top_words(
        &self,
        conn: &turso::transaction::Transaction<'_>,
        user: i64,
        stop_words: &[&str],
        limit: usize,
    ) -> anyhow::Result<Vec<(String, i64)>> {
        self.ranked_top_words(
            conn,
            user,
            stop_words,
            limit,
            PersonalWordOrder::SourceLocale,
        )
        .await
    }
    /// Opt-in deterministic stable UTF8 presentation; no serving route picks
    /// it until both engines and the changed ordering contract are approved.
    pub(crate) async fn ranked_top_words(
        &self,
        conn: &turso::transaction::Transaction<'_>,
        user: i64,
        stop_words: &[&str],
        limit: usize,
        order: PersonalWordOrder,
    ) -> anyhow::Result<Vec<(String, i64)>> {
        self.validate(conn).await?;
        ranked_top_words_on(
            conn,
            self.chat,
            self.supports_shared_lexical(),
            user,
            stop_words,
            limit,
            order,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn audit_shared_lexical(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> anyhow::Result<String> {
        ensure!(self.supports_shared_lexical(), "no shared lexical mode");
        self.validate(tx).await?;
        let mut rows = tx
            .query(
                "SELECT user_id,source_channel_id,text FROM telegram_messages WHERE chat_id=?",
                (self.chat,),
            )
            .await?;
        let mut counts = shared::Counts::new();
        while let Some(row) = rows.next().await? {
            let item = LexicalRow::from_row(&row, None)?;
            shared::add_backfill(&mut counts, &item, self.profile)?;
        }
        drop(rows);
        shared::verify_backfill(tx, self.chat, &counts).await
    }

    /// Only typed counts; ordering and stopword/eligibility policy remain in
    /// existing consumer (not activated by this projection).
    #[allow(dead_code)] // no consumer selected yet
    pub(crate) async fn counts(
        &self,
        conn: &turso::transaction::Transaction<'_>,
        user: i64,
    ) -> anyhow::Result<BTreeMap<String, i64>> {
        self.validate(conn).await?;
        let sql = if self.supports_shared_lexical() {
            "SELECT word,occurrences FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND personal_eligible=1 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0"
        } else {
            "SELECT word,occurrences FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0"
        };
        let mut rows = conn
            .query(sql, (self.chat, user, TELEGRAM_SERVICE_USER_ID))
            .await?;
        let mut result = BTreeMap::new();
        while let Some(row) = rows.next().await? {
            let n = row.get::<i64>(1)?;
            let word = row.get::<String>(0)?;
            #[cfg(any(test, feature = "turso-origin-audit"))]
            if self.supports_shared_lexical() {
                ensure!(
                    shared::eligibility(&word) == 1,
                    "invalid shared personal eligibility"
                );
            }
            ensure!(
                n > 0 && result.insert(word, n).is_none(),
                "invalid personal word count"
            );
        }
        Ok(result)
    }
}
#[derive(Debug, PartialEq)]
struct LexicalRow {
    user: Option<i64>,
    channel: Option<i64>,
    text: Option<String>,
    activity: Option<activity::RawActivity>,
}
impl LexicalRow {
    fn from_row(
        row: &turso::Row,
        zone: Option<&teloxide::utils::time::TimeContext>,
    ) -> anyhow::Result<Self> {
        let user = row.get(0)?;
        let channel = row.get(1)?;
        let activity = zone
            .map(|zone| activity::RawActivity::from_row(row, user, channel, zone))
            .transpose()?;
        Ok(Self {
            user,
            channel,
            text: row.get(2)?,
            activity,
        })
    }
}
async fn lexical_row(
    conn: &Connection,
    chat: i64,
    message: i32,
    zone: Option<&teloxide::utils::time::TimeContext>,
) -> anyhow::Result<Option<LexicalRow>> {
    let suffix = if zone.is_some() {
        activity::SELECT_SUFFIX
    } else {
        ""
    };
    let sql = format!(
        "SELECT user_id,source_channel_id,text{suffix} FROM telegram_messages WHERE chat_id=?1 AND message_id=?2"
    );
    let mut rows = conn.query(&sql, (chat, i64::from(message))).await?;
    let result = rows
        .next()
        .await?
        .map(|row| LexicalRow::from_row(&row, zone))
        .transpose()?;
    ensure!(
        rows.next().await?.is_none(),
        "nonunique personal word source row"
    );
    Ok(result)
}
fn add_tokens(
    counts: &mut BTreeMap<(i64, String), i64>,
    row: Option<&LexicalRow>,
    profile: PgLexicalProfile,
    sign: i64,
) -> anyhow::Result<()> {
    let Some(LexicalRow {
        user: Some(user),
        channel: None,
        text: Some(text),
        ..
    }) = row
    else {
        return Ok(());
    };
    if *user == TELEGRAM_SERVICE_USER_ID {
        return Ok(());
    }
    visit_message_words(text, profile, |word| {
        if word.chars().count() >= 3 && !word.bytes().all(|b| b.is_ascii_digit()) {
            let n = counts.entry((*user, word.to_owned())).or_default();
            *n = n
                .checked_add(sign)
                .context("personal word delta overflow")?;
        }
        Ok(())
    })
}
/// Exact affected aggregate keys in the initial plain-text effect. Capture
/// expected deltas from the real shared lexical profile and ordinary activity
/// day before the archive write, then compare them both before and after commit.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualMockPersonalEffect {
    chat: i64,
    actor: i64,
    words: BTreeMap<String, (i64, i64)>,
    day: i64,
    day_counts: [i64; 5],
    chat_messages: i64,
}
#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualMockPersonalEffect {
    pub(crate) async fn capture(
        conn: &Connection,
        activation: &Activation,
        actor: i64,
        text: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Self> {
        Self::capture_insert(conn, activation, actor, text, now, true).await
    }

    // Incoming human and outgoing bot inserts share the exact lexical/day
    // projection. Only the ordinary first-activity counter differs.
    async fn capture_insert(
        conn: &Connection,
        activation: &Activation,
        actor: i64,
        text: &str,
        created_at: chrono::DateTime<chrono::Utc>,
        count_chat_message: bool,
    ) -> anyhow::Result<Self> {
        use chrono::Datelike;
        ensure!(
            activation.is_actual_full66_plain() && actor > 0 && actor != TELEGRAM_SERVICE_USER_ID,
            "actual plain text actor not eligible for shared activity"
        );
        let chat = activation.chat;
        let mut counts = BTreeMap::<String, i64>::new();
        visit_message_words(text, activation.profile, |word| {
            let n = counts.entry(word.to_owned()).or_default();
            *n = n.checked_add(1).context("actual lexical count overflow")?;
            Ok(())
        })?;
        let mut words = BTreeMap::new();
        for (word, n) in counts {
            let (occ, messages) = Self::word_on(conn, chat, actor, &word).await?;
            words.insert(
                word,
                (
                    occ.checked_add(n)
                        .context("actual lexical occurrence overflow")?,
                    messages
                        .checked_add(1)
                        .context("actual lexical message overflow")?,
                ),
            );
        }
        let day = i64::from(
            crate::features::stats::turso::editorial_day(
                activation
                    .activity_zone
                    .as_ref()
                    .context("missing actual activity zone")?,
                created_at,
            )?
            .num_days_from_ce(),
        );
        let mut day_counts = Self::day_on(conn, chat, actor, day).await?;
        day_counts[0] = day_counts[0]
            .checked_add(1)
            .context("actual activity overflow")?;
        let chat_messages = Self::chat_messages_on(conn, chat, actor)
            .await?
            .checked_add(i64::from(count_chat_message))
            .context("actual chat messages overflow")?;
        Ok(Self {
            chat,
            actor,
            words,
            day,
            day_counts,
            chat_messages,
        })
    }
    async fn word_on(
        conn: &Connection,
        chat: i64,
        actor: i64,
        word: &str,
    ) -> anyhow::Result<(i64, i64)> {
        let mut rows=conn.query("SELECT occurrences,messages,personal_eligible FROM native_personal_word_counts WHERE chat_id=? AND user_id=? AND word=?",(chat,actor,word)).await?;
        let Some(row) = rows.next().await? else {
            return Ok((0, 0));
        };
        let occ = row.get::<i64>(0)?;
        let count = row.get::<i64>(1)?;
        ensure!(
            occ >= count
                && count > 0
                && row.get::<i64>(2)? == shared::eligibility(word)
                && rows.next().await?.is_none(),
            "actual shared word readback malformed"
        );
        Ok((occ, count))
    }
    async fn day_on(
        conn: &Connection,
        chat: i64,
        actor: i64,
        day: i64,
    ) -> anyhow::Result<[i64; 5]> {
        let mut rows=conn.query("SELECT messages,replies,links,media,voices FROM native_personal_activity_days WHERE chat_id=? AND user_id=? AND editorial_day=?",(chat,actor,day)).await?;
        let Some(row) = rows.next().await? else {
            return Ok([0; 5]);
        };
        let value = [
            row.get::<i64>(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
        ];
        ensure!(
            value[0] > 0
                && value[1..].iter().all(|n| (0..=value[0]).contains(n))
                && rows.next().await?.is_none(),
            "actual activity day readback malformed"
        );
        Ok(value)
    }
    async fn chat_messages_on(conn: &Connection, chat: i64, actor: i64) -> anyhow::Result<i64> {
        let mut rows=conn.query("SELECT message_count FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(chat,actor)).await?;
        let Some(row) = rows.next().await? else {
            return Ok(0);
        };
        let count = row.get::<i64>(0)?;
        ensure!(
            count >= 0 && rows.next().await?.is_none(),
            "actual chat activity readback malformed"
        );
        Ok(count)
    }
    pub(crate) async fn verify_on(&self, conn: &Connection) -> anyhow::Result<()> {
        for (word, expected) in &self.words {
            ensure!(
                Self::word_on(conn, self.chat, self.actor, word).await? == *expected,
                "actual shared lexical effect differs"
            );
        }
        ensure!(
            Self::day_on(conn, self.chat, self.actor, self.day).await? == self.day_counts
                && Self::chat_messages_on(conn, self.chat, self.actor).await? == self.chat_messages,
            "actual activity effect differs"
        );
        Ok(())
    }
}

/// Distinct held proof of one fresh, plain confirmed outgoing health row.
/// The materialized lexical/day source includes bots, with bot eligibility
/// evaluated on read. The separate first-activity chat-user writer excludes
/// bots; retain the complete prior bot chat-user row and require equality.
#[cfg(all(feature = "turso-origin-audit", unix))]
pub(crate) struct ActualHealthPersonalEffect {
    inner: ActualMockPersonalEffect,
    prior_chat_user: Option<Vec<turso::Value>>,
}

#[cfg(all(feature = "turso-origin-audit", unix))]
impl ActualHealthPersonalEffect {
    pub(crate) async fn capture(
        conn: &Connection,
        activation: &Activation,
        actor: i64,
        text: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> anyhow::Result<Self> {
        let inner = ActualMockPersonalEffect::capture_insert(
            conn, activation, actor, text, created_at, false,
        )
        .await?;
        let prior_chat_user = Self::chat_user_on(conn, inner.chat, actor).await?;
        Ok(Self {
            inner,
            prior_chat_user,
        })
    }

    async fn chat_user_on(
        conn: &Connection,
        chat: i64,
        actor: i64,
    ) -> anyhow::Result<Option<Vec<turso::Value>>> {
        let mut rows = conn
            .query(
                "SELECT * FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
                (chat, actor),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let cells = (0..row.column_count())
            .map(|column| row.get_value(column))
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(
            rows.next().await?.is_none(),
            "nonunique actual health chat user"
        );
        Ok(Some(cells))
    }

    pub(crate) async fn verify_on(&self, conn: &Connection) -> anyhow::Result<()> {
        self.inner.verify_on(conn).await?;
        ensure!(
            Self::chat_user_on(conn, self.inner.chat, self.inner.actor).await?
                == self.prior_chat_user,
            "actual health bot chat-user activity changed"
        );
        Ok(())
    }
}

/// Final fence for every qualified owner transaction. A later unported
/// mutation (including a nested poll leaf) cannot commit a stale projection.
pub(crate) async fn ensure_current(
    conn: &turso::transaction::Transaction<'_>,
    activation: Option<&Activation>,
) -> anyhow::Result<()> {
    if let Some(activation) = activation {
        activation.epoch(conn).await?;
    }
    Ok(())
}

/// Shared typed row decoders; usable only by an exact selected V5 rank
/// read after its activation has been validated in the same transaction.
pub(crate) fn rank_day(row: &turso::Row, offset: usize) -> anyhow::Result<(i64, [i64; 5])> {
    activity::rank_day(row, offset)
}
pub(crate) fn rank_received(row: &turso::Row, offset: usize) -> anyhow::Result<Option<i64>> {
    reactions::rank_received(row, offset)
}

/// Capture exact previous row in the same writer transaction, not input DTO.
pub(crate) struct Change<'a> {
    activation: &'a Activation,
    chat: i64,
    message: i32,
    epoch: i64,
    old: Option<LexicalRow>,
    old_reaction: Option<reactions::Fact>,
}
pub(crate) async fn before<'a>(
    conn: &turso::transaction::Transaction<'_>,
    activation: Option<&'a Activation>,
    chat: i64,
    message: i32,
) -> anyhow::Result<Option<Change<'a>>> {
    let Some(activation) = activation else {
        return Ok(None);
    };
    ensure!(
        chat == activation.chat,
        "personal word writer scope mismatch"
    );
    let epoch = activation.epoch(conn).await?;
    Ok(Some(Change {
        activation,
        chat,
        message,
        epoch,
        old: lexical_row(conn, chat, message, activation.activity_zone.as_ref()).await?,
        old_reaction: if activation.reaction_totals {
            reactions::capture_snapshot(conn, chat, i64::from(message)).await?
        } else {
            None
        },
    }))
}
pub(crate) async fn after(
    conn: &turso::transaction::Transaction<'_>,
    change: Option<Change<'_>>,
) -> anyhow::Result<()> {
    let Some(change) = change else { return Ok(()) };
    let new = lexical_row(
        conn,
        change.chat,
        change.message,
        change.activation.activity_zone.as_ref(),
    )
    .await?;
    let differs = change.old != new;
    let next = change
        .epoch
        .checked_add(i64::from(differs))
        .context("personal word epoch overflow")?;
    ensure!(
        change.activation.epochs(conn).await? == (next, change.epoch),
        "personal word source changed outside exact delta"
    );
    if !differs {
        return Ok(());
    }
    #[cfg(any(test, feature = "turso-origin-audit"))]
    if change.activation.supports_shared_lexical() {
        shared::apply_delta(
            conn,
            change.chat,
            change.old.as_ref(),
            new.as_ref(),
            change.activation.profile,
        )
        .await?;
    }
    if !change.activation.supports_shared_lexical() {
        let mut deltas = BTreeMap::new();
        add_tokens(
            &mut deltas,
            change.old.as_ref(),
            change.activation.profile,
            -1,
        )?;
        add_tokens(&mut deltas, new.as_ref(), change.activation.profile, 1)?;
        for ((user, word), delta) in deltas {
            if delta == 0 {
                continue;
            }
            let mut rows=conn.query("SELECT occurrences FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND word=?3",(change.chat,user,word.as_str())).await?;
            let old = rows
                .next()
                .await?
                .map(|row| row.get::<i64>(0))
                .transpose()?;
            ensure!(
                old.is_none_or(|n| n > 0) && rows.next().await?.is_none(),
                "invalid personal word aggregate key"
            );
            drop(rows);
            let count = old
                .unwrap_or(0)
                .checked_add(delta)
                .context("personal word occurrence overflow")?;
            ensure!(count >= 0, "personal word aggregate underflow");
            if count == 0 {
                ensure!(old.is_some() && conn.execute("DELETE FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND word=?3",(change.chat,user,word.as_str())).await?==1,"personal word delete lost key");
            } else {
                conn.execute("INSERT INTO native_personal_word_counts VALUES(?1,?2,?3,?4) ON CONFLICT(chat_id,user_id,word) DO UPDATE SET occurrences=excluded.occurrences",(change.chat,user,word.as_str(),count)).await?;
            }
        }
    }
    if change.activation.supports_activity_days() {
        let mut days = activity::DayCounts::new();
        activity::add_delta(
            &mut days,
            change.old.as_ref().and_then(|row| row.activity.as_ref()),
            -1,
        )?;
        activity::add_delta(
            &mut days,
            new.as_ref().and_then(|row| row.activity.as_ref()),
            1,
        )?;
        activity::apply_delta(conn, change.chat, days).await?;
    }
    if change.activation.reaction_totals {
        let new_reaction =
            reactions::capture_snapshot(conn, change.chat, i64::from(change.message)).await?;
        let mut deltas = reactions::Deltas::new();
        reactions::transition(&mut deltas, change.old_reaction, new_reaction)?;
        reactions::apply(conn, change.chat, deltas).await?;
    }
    ensure!(conn.execute("UPDATE native_personal_word_state SET applied_epoch=?1 WHERE chat_id=?2 AND source_epoch=?1 AND applied_epoch=?3",(next,change.chat,change.epoch)).await?==1,"personal word epoch CAS lost");
    Ok(())
}

/// Capture actual source snapshot, not input Telegram DTO. Old modes simply
/// leave the reaction writer unchanged; the V5 owner must match scope/epoch.
pub(crate) struct ReactionSnapshotChange<'a> {
    activation: &'a Activation,
    chat: i64,
    message: i64,
    epoch: i64,
    raw: Option<turso::Value>,
    fact: Option<reactions::Fact>,
}
pub(crate) async fn before_reaction_snapshot<'a>(
    conn: &turso::transaction::Transaction<'_>,
    activation: Option<&'a Activation>,
    chat: i64,
    message: i32,
) -> anyhow::Result<Option<ReactionSnapshotChange<'a>>> {
    let Some(activation) = activation.filter(|a| a.reaction_totals) else {
        return Ok(None);
    };
    ensure!(activation.chat == chat, "reaction writer scope mismatch");
    let message = i64::from(message);
    Ok(Some(ReactionSnapshotChange {
        activation,
        chat,
        message,
        epoch: activation.epoch(conn).await?,
        raw: reactions::raw_snapshot(conn, chat, message).await?,
        fact: reactions::capture_snapshot(conn, chat, message).await?,
    }))
}
pub(crate) async fn after_reaction_snapshot(
    conn: &turso::transaction::Transaction<'_>,
    change: Option<ReactionSnapshotChange<'_>>,
) -> anyhow::Result<()> {
    let Some(change) = change else { return Ok(()) };
    let raw = reactions::raw_snapshot(conn, change.chat, change.message).await?;
    let fact = reactions::capture_snapshot(conn, change.chat, change.message).await?;
    let changed = change.raw != raw;
    if !changed {
        ensure!(
            change.fact == fact,
            "reaction fact mutated without raw snapshot change"
        );
    }
    let mut deltas = reactions::Deltas::new();
    reactions::transition(&mut deltas, change.fact, fact)?;
    finish_reaction_change(conn, change.activation, change.epoch, changed, deltas).await
}
pub(crate) struct ReactionEventChange<'a> {
    activation: &'a Activation,
    chat: i64,
    epoch: i64,
}
pub(crate) async fn before_reaction_event<'a>(
    conn: &turso::transaction::Transaction<'_>,
    activation: Option<&'a Activation>,
    chat: i64,
) -> anyhow::Result<Option<ReactionEventChange<'a>>> {
    let Some(activation) = activation.filter(|a| a.reaction_totals) else {
        return Ok(None);
    };
    ensure!(activation.chat == chat, "reaction event scope mismatch");
    Ok(Some(ReactionEventChange {
        activation,
        chat,
        epoch: activation.epoch(conn).await?,
    }))
}
/// Only an actual inserted source id can add events. Duplicate suppression
/// provides None and must not advance the source epoch (profile observation
/// may independently affect search revision but not personal fact eligibility).
pub(crate) async fn after_reaction_event(
    conn: &turso::transaction::Transaction<'_>,
    change: ReactionEventChange<'_>,
    inserted: Option<i64>,
) -> anyhow::Result<()> {
    let mut deltas = reactions::Deltas::new();
    if let Some(id) = inserted {
        reactions::transition(
            &mut deltas,
            None,
            reactions::capture_event(conn, change.chat, id).await?,
        )?;
    }
    finish_reaction_change(
        conn,
        change.activation,
        change.epoch,
        inserted.is_some(),
        deltas,
    )
    .await
}
async fn finish_reaction_change(
    conn: &turso::transaction::Transaction<'_>,
    activation: &Activation,
    epoch: i64,
    changed: bool,
    deltas: reactions::Deltas,
) -> anyhow::Result<()> {
    let next = epoch
        .checked_add(i64::from(changed))
        .context("reaction epoch overflow")?;
    ensure!(
        activation.epochs(conn).await? == (next, epoch),
        "reaction source changed outside exact delta"
    );
    if !changed {
        return Ok(());
    }
    reactions::apply(conn, activation.chat, deltas).await?;
    ensure!(conn.execute("UPDATE native_personal_word_state SET applied_epoch=?1 WHERE chat_id=?2 AND source_epoch=?1 AND applied_epoch=?3",(next,activation.chat,epoch)).await?==1,"reaction epoch CAS lost");
    Ok(())
}

// Two disjoint index ranges prove exactly the same non-NULL condition
// as chat_id<>scope without walking every in-scope aggregate key. Preserve
// the exact schema/epoch checks and refuse either foreign side.
async fn validate_aggregate_scope(conn: &Connection, scope: i64) -> anyhow::Result<()> {
    for sql in [
        "SELECT 1 FROM native_personal_word_counts WHERE chat_id<?1 LIMIT 1",
        "SELECT 1 FROM native_personal_word_counts WHERE chat_id>?1 LIMIT 1",
    ] {
        let mut rows = conn.query(sql, (scope,)).await?;
        ensure!(
            rows.next().await?.is_none(),
            "foreign scope in personal word aggregate"
        );
    }
    Ok(())
}

#[cfg(all(test, feature = "turso-origin-audit", unix))]
#[tokio::test]
async fn actual_mock_personal_connection_enables_checked_foreign_keys() -> anyhow::Result<()> {
    let db = turso::Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;
    conn.execute("PRAGMA foreign_keys=OFF", ()).await?;
    crate::db::telegram::enable_archive_fk(&conn).await?;
    let mut rows = conn.query("PRAGMA foreign_keys", ()).await?;
    ensure!(
        rows.next()
            .await?
            .context("missing actual personal FK mode")?
            .get::<i64>(0)?
            == 1
            && rows.next().await?.is_none(),
        "actual personal FK enforcement missing"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn disjoint_scope_range_guard_matches_not_equal() -> anyhow::Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let conn = db.connect()?;
        conn.execute(COUNTS_DDL, ()).await?;
        conn.execute(INDEX_DDL, ()).await?;
        let scope = -42i64;
        conn.execute(
            "INSERT INTO native_personal_word_counts VALUES(?1,10,'allowed',1)",
            (scope,),
        )
        .await?;
        assert!(validate_aggregate_scope(&conn, scope).await.is_ok());
        let foreigns = [
            turso::Value::Integer(i64::MIN),
            turso::Value::Integer(-43),
            turso::Value::Integer(-41),
            turso::Value::Integer(i64::MAX),
            turso::Value::Real(-42.25),
            turso::Value::Text("legacy".into()),
            turso::Value::Blob(vec![0]),
        ];
        for foreign in foreigns {
            conn.execute(
                "INSERT INTO native_personal_word_counts VALUES(?1,11,'foreign',1)",
                turso::params![foreign],
            )
            .await?;
            let mut rows = conn
                .query(
                    "SELECT 1 FROM native_personal_word_counts WHERE chat_id<>?1 LIMIT 1",
                    (scope,),
                )
                .await?;
            assert!(rows.next().await?.is_some());
            drop(rows);
            assert!(validate_aggregate_scope(&conn, scope).await.is_err());
            conn.execute(
                "DELETE FROM native_personal_word_counts WHERE user_id=11",
                (),
            )
            .await?;
            assert!(validate_aggregate_scope(&conn, scope).await.is_ok());
        }
        Ok(())
    }
    #[tokio::test]
    async fn absent_activation_is_noop_on_old_layout() -> anyhow::Result<()> {
        let db = turso::Builder::new_local(":memory:").build().await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        assert!(before(&tx, None, -42, 1).await?.is_none());
        after(&tx, None).await?;
        tx.commit().await?;
        Ok(())
    }
}

// Source-only equivalence gate for the proposed distinct V10 superset.
// No activation, owner DDL, witness or production reader changes.
#[cfg(any(test, feature = "turso-origin-audit"))]
#[path = "personal_topword_facts_gate.rs"]
mod topword_facts_gate;
