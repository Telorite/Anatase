//! Explicit staged archive-derived revision effects only. QR scan and
//! embedding provider workers, legacy/vector indexes and live search
//! generation switching remain separate and unselected. The writable DDL
//! matches the source-linked derived migration contract exactly.
use super::*;
use crate::db::{
    turso_native::{norm_ddl, require_native_identity},
    url_evidence::qr_media_candidate,
};

pub const NATIVE_QR_JOBS_DDL: &str = "CREATE TABLE telegram_qr_scan_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
 message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 file_id TEXT NOT NULL, file_unique_id TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','succeeded','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0) CHECK(lease_generation <= 2147483647),
 lease_expires_at TEXT, retry_at TEXT NOT NULL,
 reference_count INTEGER NOT NULL DEFAULT 0 CHECK(reference_count BETWEEN 0 AND 64),
 error_kind TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 UNIQUE(chat_id,message_id,file_unique_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)";

pub const NATIVE_GEMMA2_DDL: &str = "CREATE TABLE telegram_message_embeddings_gemma2 (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)";

pub const NATIVE_GEMMA2_V2_DDL: &str = "CREATE TABLE telegram_message_embeddings_gemma2 (
 chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL CHECK(message_id BETWEEN -2147483648 AND 2147483647),
 embedding TEXT, embedding_model TEXT,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','retry_wait','ready','failed','ignored')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN -2147483648 AND 2147483647),
 next_attempt_at TEXT NOT NULL, processing_started_at TEXT, lease_expires_at TEXT, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 lease_reclaim_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_reclaim_count >= 0) CHECK(lease_reclaim_count <= 2147483647),
 claim_generation INTEGER NOT NULL DEFAULT 0 CHECK(claim_generation>=0),
 CHECK((status='ready')=(embedding IS NOT NULL AND embedding_model IS NOT NULL)),
 PRIMARY KEY(chat_id,message_id),
 FOREIGN KEY(chat_id,message_id) REFERENCES telegram_messages(chat_id,message_id) ON DELETE CASCADE
)";

pub const NATIVE_GEMMA2_CLOCK_DDL: &str = "CREATE TABLE telegram_gemma2_claim_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 generation INTEGER NOT NULL CHECK(generation>=0)
)";

pub const NATIVE_URL_SHADOW_JOBS_DDL: &str = "CREATE TABLE telegram_url_shadow_refresh_jobs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, instance_id TEXT NOT NULL CHECK(length(instance_id) BETWEEN 1 AND 96),
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, evidence_revision TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','leased','completed','failed')),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0) CHECK(attempts <= 2147483647),
 lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0) CHECK(lease_generation <= 2147483647),
 lease_expires_at TEXT, retry_at TEXT NOT NULL, error_kind TEXT,
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
 UNIQUE(instance_id,chat_id,telegram_user_id,evidence_revision)
)";

// Exact authored native table/index already present in the complete
// migration mapping. Only the isolated synthetic stage may admit them.
#[cfg(test)]
pub(super) const NATIVE_URL_SHADOW_OBSERVATIONS_DDL:&str="CREATE TABLE telegram_url_shadow_observations (
 chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, source_fingerprint TEXT NOT NULL,
 observed_at TEXT NOT NULL, shadow_score INTEGER NOT NULL CHECK(shadow_score BETWEEN -32768 AND 32767),
 evidence TEXT NOT NULL CHECK(json_valid(evidence)) CHECK(json_type(evidence)='object'),
 PRIMARY KEY(chat_id,telegram_user_id)
)";
#[cfg(test)]
pub(super) const NATIVE_URL_SHADOW_OBSERVATIONS_INDEX: &str = "CREATE INDEX telegram_url_shadow_observations_recent_idx ON telegram_url_shadow_observations(chat_id,observed_at DESC)";

pub(super) struct AcceptedRevision {
    pub(super) outgoing: bool,
    pub(super) inserted: bool,
    pub(super) edited: bool,
    pub(super) now: DateTime<Utc>,
}

pub(super) struct DerivedRevisionEffects {
    qr_floor: i64,
    shadow_floor: Option<i64>,
    gemma_generation_floor: Option<i64>,
    #[cfg(test)]
    shadow_observation_fixture: bool,
    #[cfg(test)]
    passive_historical_fixture: bool,
}
impl DerivedRevisionEffects {
    pub(super) fn new(qr_floor: i64) -> Self {
        Self {
            qr_floor,
            shadow_floor: None,
            gemma_generation_floor: None,
            #[cfg(test)]
            shadow_observation_fixture: false,
            #[cfg(test)]
            passive_historical_fixture: false,
        }
    }

    pub(super) fn with_shadow(qr_floor: i64, shadow_floor: i64) -> Self {
        Self {
            qr_floor,
            shadow_floor: Some(shadow_floor),
            gemma_generation_floor: None,
            #[cfg(test)]
            shadow_observation_fixture: false,
            #[cfg(test)]
            passive_historical_fixture: false,
        }
    }
    pub(super) fn with_gemma2_generation(qr_floor: i64, generation_floor: i64) -> Self {
        Self {
            qr_floor,
            shadow_floor: None,
            gemma_generation_floor: Some(generation_floor),
            #[cfg(test)]
            shadow_observation_fixture: false,
            #[cfg(test)]
            passive_historical_fixture: false,
        }
    }
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(super) fn with_actual_mock_floors(
        qr_floor: i64,
        shadow_floor: i64,
        generation_floor: i64,
    ) -> Self {
        Self {
            qr_floor,
            shadow_floor: Some(shadow_floor),
            gemma_generation_floor: Some(generation_floor),
            #[cfg(test)]
            shadow_observation_fixture: false,
            #[cfg(test)]
            passive_historical_fixture: false,
        }
    }
    /// One synthetic owner with both existing queue floors. This uses the
    /// existing independent worker guards; no observation or reader gate.
    #[cfg(test)]
    pub(super) fn with_both_workers_for_test(
        qr_floor: i64,
        shadow_floor: i64,
        generation_floor: i64,
    ) -> Self {
        Self {
            qr_floor,
            shadow_floor: Some(shadow_floor),
            gemma_generation_floor: Some(generation_floor),
            shadow_observation_fixture: false,
            #[cfg(test)]
            passive_historical_fixture: false,
        }
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(super) fn with_passive_historical_fixture(
        qr_floor: i64,
        shadow_floor: i64,
        generation_floor: i64,
    ) -> Self {
        let mut mode = Self::with_both_workers_for_test(qr_floor, shadow_floor, generation_floor);
        mode.passive_historical_fixture = true;
        mode
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(super) fn is_passive_historical_fixture(&self) -> bool {
        self.passive_historical_fixture
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(super) fn with_shadow_retention_fixture(
        qr_floor: i64,
        shadow_floor: i64,
        generation_floor: i64,
    ) -> Self {
        let mut mode =
            Self::with_passive_historical_fixture(qr_floor, shadow_floor, generation_floor);
        mode.shadow_observation_fixture = true;
        mode
    }
    #[cfg(all(test, feature = "search-turso"))]
    pub(super) fn is_shadow_retention_fixture(&self) -> bool {
        self.passive_historical_fixture && self.shadow_observation_fixture
    }

    #[cfg(test)]
    pub(super) fn with_shadow_observation_fixture(qr_floor: i64, shadow_floor: i64) -> Self {
        let mut mode = Self::with_shadow(qr_floor, shadow_floor);
        mode.shadow_observation_fixture = true;
        mode
    }
    #[cfg(test)]
    pub(super) fn is_shadow_observation_fixture(&self) -> bool {
        self.shadow_observation_fixture
    }

    pub(super) fn supports_gemma2_worker(&self) -> bool {
        self.gemma_generation_floor.is_some()
    }

    pub(super) fn supports_qr_worker(&self) -> bool {
        self.shadow_floor.is_some()
    }

    pub(super) async fn require_layout(
        &self,
        conn: &Connection,
        #[cfg(feature = "search-turso")] revision: Option<
            &crate::features::search_turso::native_revision::RevisionGate,
        >,
    ) -> anyhow::Result<()> {
        require_native_identity(
            conn,
            "telegram_qr_scan_jobs",
            NATIVE_QR_JOBS_DDL,
            self.qr_floor,
        )
        .await?;
        if let Some(floor) = self.shadow_floor {
            require_native_identity(
                conn,
                "telegram_url_shadow_refresh_jobs",
                NATIVE_URL_SHADOW_JOBS_DDL,
                floor,
            )
            .await?;
        }
        #[cfg(all(test, not(feature = "moderation")))]
        ensure!(
            !self.shadow_observation_fixture,
            "native shadow observation fixture requires the moderation feature"
        );
        #[cfg(all(test, feature = "moderation"))]
        if self.shadow_observation_fixture {
            use crate::db::telegram::linked_refresh_native::{LINK_DDL, LINK_INDEX};
            use crate::features::decision_audit::repo::embedded::{
                NATIVE_SPAM_LABEL_EVENTS_DDL, require_definition,
            };
            #[cfg(feature = "search-turso")]
            let exact_combined = if self.is_shadow_retention_fixture() {
                revision
                    .context("missing selected32 revision gate")?
                    .audited_shadow_plan_for_test()?
                    .shadow_observation_retention
                    && self.supports_gemma2_worker()
            } else {
                false
            };
            #[cfg(not(feature = "search-turso"))]
            let exact_combined = false;
            ensure!(
                self.supports_qr_worker()
                    && (exact_combined
                        || (!self.passive_historical_fixture && !self.supports_gemma2_worker())),
                "invalid shadow fixture worker closure"
            );
            for (kind, name, ddl) in [
                (
                    "table",
                    "telegram_url_shadow_observations",
                    NATIVE_URL_SHADOW_OBSERVATIONS_DDL,
                ),
                (
                    "index",
                    "telegram_url_shadow_observations_recent_idx",
                    NATIVE_URL_SHADOW_OBSERVATIONS_INDEX,
                ),
                ("table", "telegram_linked_chat_cache", LINK_DDL),
                ("index", "telegram_linked_chat_cache_fresh_idx", LINK_INDEX),
                ("table", "spam_label_events", NATIVE_SPAM_LABEL_EVENTS_DDL),
            ] {
                require_definition(conn, kind, name, ddl).await?;
            }
            let mut rows=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_url_shadow_observations','telegram_linked_chat_cache','spam_label_events') LIMIT 1",()).await?;
            ensure!(
                rows.next().await?.is_none(),
                "unexpected shadow observation fixture trigger"
            );
        }
        let mut rows=conn.query("SELECT type,sql FROM sqlite_schema WHERE name='telegram_message_embeddings_gemma2'",()).await?;
        let row = rows
            .next()
            .await?
            .context("missing exact native Gemma2 queue")?;
        ensure!(
            row.get::<String>(0)? == "table"
                && norm_ddl(&row.get::<String>(1)?)
                    == norm_ddl(if self.supports_gemma2_worker() {
                        NATIVE_GEMMA2_V2_DDL
                    } else {
                        NATIVE_GEMMA2_DDL
                    })
                && rows.next().await?.is_none(),
            "incompatible native Gemma2 queue DDL"
        );
        drop(rows);
        #[cfg(feature = "search-turso")]
        let revision_verified = if let Some(gate) = revision {
            gate.require_writer_tables(conn, &["telegram_message_embeddings_gemma2"])
                .await?;
            true
        } else {
            false
        };
        #[cfg(not(feature = "search-turso"))]
        let revision_verified = false;
        if !revision_verified {
            let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='telegram_message_embeddings_gemma2' LIMIT 1",()).await?;
            ensure!(
                triggers.next().await?.is_none(),
                "unexpected native Gemma2 queue trigger"
            );
        }
        if let Some(floor) = self.gemma_generation_floor {
            ensure!(floor >= 0, "invalid source Gemma2 generation floor");
            let mut rows = conn
                .query(
                    "SELECT type,sql FROM sqlite_schema WHERE name='telegram_gemma2_claim_clock'",
                    (),
                )
                .await?;
            let row = rows
                .next()
                .await?
                .context("missing native Gemma2 claim clock")?;
            ensure!(
                row.get::<String>(0)? == "table"
                    && norm_ddl(&row.get::<String>(1)?) == norm_ddl(NATIVE_GEMMA2_CLOCK_DDL)
                    && rows.next().await?.is_none(),
                "incompatible native Gemma2 claim clock DDL"
            );
            drop(rows);
            let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name='telegram_gemma2_claim_clock' LIMIT 1",()).await?;
            ensure!(
                triggers.next().await?.is_none(),
                "unexpected native Gemma2 claim clock trigger"
            );
            drop(triggers);
            let mut clock = conn
                .query(
                    "SELECT singleton,generation FROM telegram_gemma2_claim_clock",
                    (),
                )
                .await?;
            let row = clock
                .next()
                .await?
                .context("missing native Gemma2 claim clock row")?;
            ensure!(
                row.get::<i64>(0)? == 1
                    && row.get::<i64>(1)? >= floor
                    && clock.next().await?.is_none(),
                "native Gemma2 clock below source floor or nonunique"
            );
        }
        Ok(())
    }

    pub(super) async fn validate_foreign_keys(&self, conn: &Connection) -> anyhow::Result<()> {
        for query in [
            "PRAGMA foreign_key_check(telegram_qr_scan_jobs)",
            "PRAGMA foreign_key_check(telegram_message_embeddings_gemma2)",
        ] {
            let mut rows = conn.query(query, ()).await?;
            ensure!(
                rows.next().await?.is_none(),
                "orphaned native archive-derived row"
            );
        }
        if self.supports_gemma2_worker() {
            let mut rows=conn.query("SELECT (SELECT generation FROM telegram_gemma2_claim_clock WHERE singleton=1),COALESCE(MAX(claim_generation),0) FROM telegram_message_embeddings_gemma2",()).await?;
            let row = rows
                .next()
                .await?
                .context("missing native Gemma2 source high-water")?;
            ensure!(
                row.get::<i64>(0)? >= row.get::<i64>(1)? && rows.next().await?.is_none(),
                "native Gemma2 clock below imported generation high-water"
            );
        }
        Ok(())
    }

    /// The caller holds the same native archive writer transaction and
    /// invokes this only for an accepted archive row/revision. Existing
    /// queue leases are revoked before any edited revision can be committed.
    /// No provider is invoked; no C search generation/vector index mutation.
    pub(super) async fn on_write(
        &self,
        conn: &Connection,
        msg: &Message,
        config: &Config,
        revision: AcceptedRevision,
    ) -> anyhow::Result<()> {
        let AcceptedRevision {
            outgoing,
            inserted,
            edited,
            now,
        } = revision;
        let chat = msg.chat.id.0;
        let id = i64::from(msg.id.0);
        let timestamp = time_text(now);
        let qr_enabled = config.community.moderation.qr_evidence_enabled
            && config
                .chat_by_id(chat)
                .is_some_and(|chat| chat.config.moderation);
        let current = qr_enabled.then(|| qr_media_candidate(msg)).flatten();
        if edited {
            let current_id = current
                .as_ref()
                .map(|candidate| candidate.file_unique_id.as_str());
            // Same PG revocation rule even when scanner is disabled. CHECK
            // on lease_generation rejects overflow atomically with archive.
            conn.execute("UPDATE telegram_qr_scan_jobs SET status='failed',error_kind='message_media_superseded',lease_generation=lease_generation+1,lease_expires_at=NULL,updated_at=?4 WHERE chat_id=?1 AND message_id=?2 AND status IN ('pending','leased') AND (?3 IS NULL OR file_unique_id<>?3)",
                params_from_iter(vec![Value::Integer(chat),Value::Integer(id),nullable_text(current_id),text_value(&timestamp)])).await?;
            if !inserted {
                // Actual PG revision contract fences any previous vector,
                // including a processing row whose worker result is stale.
                conn.execute("DELETE FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=?",(chat,id)).await?;
            }
        }
        if let Some(candidate) = current {
            conn.execute("INSERT INTO telegram_qr_scan_jobs(chat_id,message_id,file_id,file_unique_id,retry_at,created_at,updated_at) VALUES (?1,?2,?3,?4,?5,?5,?5) ON CONFLICT(chat_id,message_id,file_unique_id) DO NOTHING",(chat,id,candidate.file_id,candidate.file_unique_id,timestamp.as_str())).await?;
        }
        // Same PG new incoming and accepted edit enqueue eligibility. Edits
        // without edit_date are a separately characterized source gap, not
        // silently inferred by this standalone staged writer.
        if !outgoing && (inserted || edited) && config.chat_retrieval_embeddings_enabled {
            conn.execute("INSERT INTO telegram_message_embeddings_gemma2(chat_id,message_id,status,next_attempt_at,created_at,updated_at) SELECT m.chat_id,m.message_id,'pending',?3,?3,?3 FROM telegram_messages m LEFT JOIN telegram_user_profiles p ON p.telegram_user_id=m.user_id WHERE m.chat_id=?1 AND m.message_id=?2 AND NULLIF(trim(m.text),'') IS NOT NULL AND m.user_id IS NOT NULL AND COALESCE(p.is_bot,0)=0 AND m.is_automatic_forward=0 AND m.deleted_by_bot_at IS NULL AND m.spam_marked_at IS NULL ON CONFLICT(chat_id,message_id) DO UPDATE SET embedding=NULL,embedding_model=NULL,status='pending',attempts=0,next_attempt_at=excluded.next_attempt_at,processing_started_at=NULL,lease_expires_at=NULL,error_kind=NULL,updated_at=excluded.updated_at WHERE telegram_message_embeddings_gemma2.status<>'processing'",(chat,id,timestamp.as_str())).await?;
        }
        Ok(())
    }
}
