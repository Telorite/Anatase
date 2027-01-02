//! Staged durable membership event and snapshot projection. Does not
//! call Telegram or perform welcome/farewell side effects.
use super::*;

pub const NATIVE_MEMBER_EVENTS_DDL: &str = "CREATE TABLE telegram_chat_member_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL,
    telegram_user_id INTEGER NOT NULL, actor_user_id INTEGER, old_status TEXT NOT NULL,
    new_status TEXT NOT NULL, invite_link TEXT, via_chat_folder_invite_link INTEGER NOT NULL,
    raw_json TEXT NOT NULL, event_at TEXT NOT NULL, created_at TEXT NOT NULL
)";
pub const NATIVE_MEMBER_SNAPSHOTS_DDL: &str = "CREATE TABLE telegram_chat_member_snapshots (
    chat_id INTEGER NOT NULL, telegram_user_id INTEGER NOT NULL, status TEXT NOT NULL,
    is_admin INTEGER NOT NULL, is_present INTEGER NOT NULL, raw_json TEXT NOT NULL,
    observed_at TEXT NOT NULL, PRIMARY KEY(chat_id,telegram_user_id)
)";

pub struct TursoMembershipRepository {
    db: turso::Database,
    gate: Mutex<()>,
    chat_id: i64,
    event_id_floor: i64,
    #[cfg(feature = "search-turso")]
    search_revision:
        Option<std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>>,
}

impl TursoArchiveRepository {
    /// Ordinary startup membership refresh on the archive's own prepared DB.
    /// Only the already bound ingest chat is admitted. No selected revision,
    /// personal archive, independent DB handle, or application startup gate
    /// is accepted here; the caller owns the independently verified floor.
    #[allow(dead_code)] // Ordinary native app composition is still separate.
    pub(crate) async fn refresh_ordinary_startup_members(
        &self,
        bot: &teloxide::adaptors::DefaultParseMode<Bot>,
        config: &Config,
        event_id_floor: i64,
    ) -> anyhow::Result<()> {
        ensure!(
            config.managed_chat_ids().eq(std::iter::once(self.chat_id))
                && config.chat_allows(self.chat_id, |c| c.ingest)
                && self.personal_words.is_none(),
            "ordinary membership startup scope mismatch"
        );
        #[cfg(feature = "search-turso")]
        ensure!(
            self.search_revision.is_none(),
            "selected archive requires its own startup membership gate"
        );
        let membership =
            TursoMembershipRepository::from_database(self.db.clone(), self.chat_id, event_id_floor)
                .await?;
        let users = {
            let _guard = self.gate.lock().await;
            let mut conn = self.connect()?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .await?;
            // Validate both table families in the same read snapshot before
            // any member lookup; no arbitrary filesystem path is opened.
            self.require_layout(&tx).await?;
            self.require_archive_triggers(&tx).await?;
            membership.require_layout(&tx).await?;
            let mut rows = tx.query(
                "SELECT DISTINCT user_id FROM telegram_messages WHERE chat_id=?1 AND user_id IS NOT NULL ORDER BY user_id LIMIT 250",
                (self.chat_id,),
            ).await?;
            let mut users = Vec::new();
            while let Some(row) = rows.next().await? {
                users.push(row.get::<i64>(0)?);
            }
            drop(rows);
            tx.commit().await?;
            users
        };
        // Network is outside the read transaction; the same ordinary DB
        // handle owns both profile and snapshot commits. The existing
        // shared loop preserves best-effort transport and fatal store errors.
        super::super::super::refresh_startup_member_observations(
            bot,
            self.chat_id,
            users,
            |requested, member| {
                let membership = &membership;
                async move {
                    membership
                        .observe_ranked_member(requested, &member, Utc::now(), config)
                        .await
                }
            },
        )
        .await
    }
}

impl TursoMembershipRepository {
    pub async fn open(path: &Path, chat_id: i64, event_id_floor: i64) -> anyhow::Result<Self> {
        ensure!(
            path.is_file(),
            "native membership staging file must be verified offline"
        );
        let db = turso::Builder::new_local(path.to_str().context("non-UTF8 membership path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        Self::from_database(db, chat_id, event_id_floor).await
    }

    pub(crate) async fn from_database(
        db: turso::Database,
        chat_id: i64,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        Self::from_database_inner(
            db,
            chat_id,
            event_id_floor,
            #[cfg(feature = "search-turso")]
            None,
        )
        .await
    }

    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn from_revision_writer(
        writer: &crate::features::search_turso::readiness::RevisionWriterBinding,
        event_id_floor: i64,
    ) -> anyhow::Result<Self> {
        let gate = writer.current_gate().await?;
        anyhow::ensure!(
            gate.personal_activation().is_some(),
            "combined owner required"
        );
        Self::from_database_inner(
            gate.database(),
            writer.scope_chat_id(),
            event_id_floor,
            Some(gate),
        )
        .await
    }

    async fn from_database_inner(
        db: turso::Database,
        chat_id: i64,
        event_id_floor: i64,
        #[cfg(feature = "search-turso")] search_revision: Option<
            std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        >,
    ) -> anyhow::Result<Self> {
        let repo = Self {
            db,
            gate: Mutex::new(()),
            chat_id,
            event_id_floor,
            #[cfg(feature = "search-turso")]
            search_revision,
        };
        let conn = repo.connect()?;
        repo.require_layout(&conn).await?;
        // Event timestamp participates in exact dedup, so imported keys
        // must agree with the source canonical UTC runtime representation.
        let mut rows = conn
            .query("SELECT event_at FROM telegram_chat_member_events", ())
            .await?;
        while let Some(row) = rows.next().await? {
            parse_time(&row.get::<String>(0)?)?;
        }
        Ok(repo)
    }
    fn connect(&self) -> anyhow::Result<Connection> {
        let conn = self.db.connect()?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn)
    }
    async fn require_layout(&self, conn: &Connection) -> anyhow::Result<()> {
        require_native(
            conn,
            "telegram_chat_member_events",
            NATIVE_MEMBER_EVENTS_DDL,
            self.event_id_floor,
        )
        .await?;
        let mut rows=conn.query("SELECT sql FROM sqlite_schema WHERE type='table' AND name='telegram_chat_member_snapshots'",()).await?;
        let actual = rows
            .next()
            .await?
            .context("missing native member snapshot table")?
            .get::<String>(0)?;
        ensure!(
            rows.next().await?.is_none()
                && norm_ddl(&actual) == norm_ddl(NATIVE_MEMBER_SNAPSHOTS_DDL),
            "incompatible native membership snapshot DDL"
        );
        identity::require_layout(conn).await?;
        #[cfg(feature = "search-turso")]
        if let Some(gate) = &self.search_revision {
            return gate
                .require_writer_tables(
                    conn,
                    &[
                        "telegram_chat_member_events",
                        "telegram_chat_member_snapshots",
                        "telegram_chat_users",
                        "telegram_user_profiles",
                        "telegram_username_aliases",
                    ],
                )
                .await;
        }
        let mut triggers=conn.query("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name IN ('telegram_chat_member_events','telegram_chat_member_snapshots','telegram_chat_users','telegram_user_profiles','telegram_username_aliases') LIMIT 1",()).await?;
        ensure!(
            triggers.next().await?.is_none(),
            "unexpected membership trigger"
        );
        Ok(())
    }
    fn scope(&self, chat: i64, config: &Config) -> anyhow::Result<()> {
        ensure!(
            chat == self.chat_id && config.chat_allows(chat, |c| c.ingest),
            "out-of-scope membership archive"
        );
        Ok(())
    }

    pub(in crate::db::telegram) fn validate_member_event_input<'a>(
        &self,
        member: &'a ChatMemberUpdated,
        config: &Config,
    ) -> anyhow::Result<MemberEventProjection<'a>> {
        let p = MemberEventProjection::from_update(member)?;
        self.scope(p.snapshot.chat_id, config)?;
        Ok(p)
    }

    /// The actual event, latest snapshot, chat-user membership/history,
    /// and actor/member profile observations share one local transaction.
    pub async fn save_chat_member_event(
        &self,
        member: &ChatMemberUpdated,
        config: &Config,
    ) -> anyhow::Result<()> {
        let p = self.validate_member_event_input(member, config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.require_layout(&tx).await?;
        self.apply_member_projection(&tx, member, p).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn apply_member_projection(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        member: &ChatMemberUpdated,
        p: MemberEventProjection<'_>,
    ) -> anyhow::Result<()> {
        let s = &p.snapshot;
        let now = clock_text()?;
        let event = time_text(s.observed_at);
        identity::observe_user(tx, &member.from, &now).await?;
        identity::observe_user(tx, &member.new_chat_member.user, &now).await?;
        // PG's NOT EXISTS dedup uses actor and statuses as part of identity.
        // No source UNIQUE constraint; a single native writer transaction
        // serializes the predicate and insert instead of inventing one.
        tx.execute("INSERT INTO telegram_chat_member_events (chat_id,telegram_user_id,actor_user_id,old_status,new_status,
            invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at)
            SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10
            WHERE NOT EXISTS (SELECT 1 FROM telegram_chat_member_events WHERE chat_id=?1 AND telegram_user_id=?2
                AND actor_user_id=?3 AND old_status=?4 AND new_status=?5 AND event_at=?9)",
            params_from_iter(vec![Value::Integer(s.chat_id),Value::Integer(s.user_id),Value::Integer(p.actor_user_id),
                text_value(&p.old_status),text_value(&s.status),nullable_text(p.invite_link),Value::Integer(i64::from(p.via_chat_folder_invite_link)),
                text_value(&serde_json::to_string(&s.raw_json)?),text_value(&event),text_value(&now)])).await?;
        write_snapshot(tx, s, &now).await?;
        let join = !p.was_present && s.is_present;
        let leave = p.was_present && !s.is_present;
        let joined = join.then_some(event.as_str());
        let left = leave.then_some(event.as_str());
        tx.execute("UPDATE telegram_chat_users SET
            first_joined_at=COALESCE(MIN(first_joined_at,?3),first_joined_at,?3),
            last_joined_at=COALESCE(MAX(last_joined_at,?3),last_joined_at,?3),
            last_left_at=COALESCE(MAX(last_left_at,?4),last_left_at,?4),
            last_invite_link=COALESCE(?5,last_invite_link),via_chat_folder_invite_link=?6,
            membership_first_confirmed_at=COALESCE(MIN(membership_first_confirmed_at,?4),membership_first_confirmed_at,?4),
            membership_last_confirmed_at=COALESCE(MAX(membership_last_confirmed_at,?4),membership_last_confirmed_at,?4),
            updated_at=?7 WHERE chat_id=?1 AND telegram_user_id=?2",
            params_from_iter(vec![Value::Integer(s.chat_id),Value::Integer(s.user_id),nullable_text(joined),nullable_text(left),
                nullable_text(p.invite_link),Value::Integer(i64::from(p.via_chat_folder_invite_link)),text_value(&now)])).await?;
        Ok(())
    }
    #[cfg(test)]
    pub(crate) async fn lock_member_fixture(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.lock().await
    }
    #[cfg(test)]
    pub(crate) async fn apply_member_effect_fixture(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        update: &teloxide::types::Update,
        config: &Config,
    ) -> anyhow::Result<()> {
        let teloxide::types::UpdateKind::ChatMember(member) = &update.kind else {
            anyhow::bail!("unsupported membership effect")
        };
        let p = self.validate_member_event_input(member, config)?;
        self.require_layout(tx).await?;
        self.apply_member_projection(tx, member, p).await
    }
    /// Startup's original PG selection: first 250 distinct archived authors
    /// in ascending ID order, not active members, not a stats ranking. Read
    /// the same owner snapshot and verify its program before any Telegram I/O.
    #[cfg(all(test, feature = "search-turso"))]
    pub(crate) async fn startup_author_ids(&self, config: &Config) -> anyhow::Result<Vec<i64>> {
        self.scope(self.chat_id, config)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let users = self.startup_author_ids_on(&tx).await?;
        tx.commit().await?;
        Ok(users)
    }

    #[cfg(all(
        feature = "search-turso",
        any(test, all(feature = "turso-origin-audit", unix))
    ))]
    async fn startup_author_ids_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
    ) -> anyhow::Result<Vec<i64>> {
        self.require_layout(tx).await?;
        let gate = self
            .search_revision
            .as_ref()
            .context("startup requires revision owner")?;
        gate.require_writer_tables(tx, &["telegram_messages"])
            .await?;
        let mut rows = tx.query(
            "SELECT DISTINCT user_id FROM telegram_messages WHERE chat_id=?1 AND user_id IS NOT NULL ORDER BY user_id LIMIT 250",
            (self.chat_id,),
        ).await?;
        let mut users = Vec::new();
        while let Some(row) = rows.next().await? {
            users.push(row.get::<i64>(0)?);
        }
        drop(rows);
        Ok(users)
    }

    /// Existing PG refresh first commits the returned user profile (including
    /// aliases), then separately records the observed member snapshot. Preserve
    /// that ordering and best-effort partial-failure semantics; no fabricated
    /// membership event, no provider and no observation of mismatched user.
    pub(crate) async fn observe_ranked_member(
        &self,
        requested: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.scope(self.chat_id, config)?;
        let observed_at = Self::ranked_observation_time(requested, member, observed_at)?;
        {
            let _guard = self.gate.lock().await;
            let mut conn = self.connect()?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            self.observe_ranked_profile_on(&tx, requested, member, observed_at)
                .await?;
            tx.commit().await?;
        }
        self.save_chat_member_snapshot(member, observed_at, config)
            .await
    }

    fn ranked_observation_time(
        requested: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
    ) -> anyhow::Result<DateTime<Utc>> {
        anyhow::ensure!(
            requested > 0 && i64::try_from(member.user.id.0).ok() == Some(requested),
            "native ranked member response identity mismatch"
        );
        DateTime::from_timestamp_micros(observed_at.timestamp_micros())
            .context("invalid ranked member observation")
    }

    async fn observe_ranked_profile_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        requested: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        self.require_layout(tx).await?;
        super::identity::require_layout(tx).await?;
        // A response can wait behind earlier responses in its bounded
        // batch. Do not assign it a fabricated later freshness timestamp
        // or overwrite a profile observed after this response.
        let mut rows = tx.query(
            "SELECT last_seen_at,updated_at FROM telegram_user_profiles WHERE telegram_user_id=?1",
            (requested,),
        ).await?;
        let newer = if let Some(row) = rows.next().await? {
            let seen = parse_time(&row.get::<String>(0)?)?;
            let updated = parse_time(&row.get::<String>(1)?)?;
            ensure!(rows.next().await?.is_none(), "nonunique ranked profile");
            seen > observed_at || updated > observed_at
        } else {
            false
        };
        drop(rows);
        if !newer {
            super::identity::observe_user(tx, &member.user, &time_text(observed_at)).await?;
        }
        Ok(())
    }

    /// Persist an already obtained ChatMember observation. Mirrors actual
    /// save_chat_member_snapshot (no profile observation or Telegram call).
    pub async fn save_chat_member_snapshot(
        &self,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
        config: &Config,
    ) -> anyhow::Result<()> {
        self.scope(self.chat_id, config)?;
        let observed_at = DateTime::from_timestamp_micros(observed_at.timestamp_micros())
            .context("invalid member observation")?;
        let s = MemberSnapshot::from_observation(self.chat_id, member, observed_at)?;
        let _guard = self.gate.lock().await;
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        self.save_member_snapshot_on(&tx, &s).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn save_member_snapshot_on(
        &self,
        tx: &turso::transaction::Transaction<'_>,
        snapshot: &MemberSnapshot,
    ) -> anyhow::Result<()> {
        self.require_layout(tx).await?;
        write_snapshot(tx, snapshot, &clock_text()?).await
    }

    /// Private adapter for one caller-held synthetic startup membership
    /// operation. No new connection/transaction is opened and the ephemeral
    /// repository cannot escape. The actual owner retains the same DB, exact
    /// operation phase and independently verified checkpoint.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    fn actual_v4_membership_repository(
        owner: &std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        operation: crate::db::ActualMembershipOperation,
        config: &Config,
    ) -> anyhow::Result<Self> {
        owner.require_membership_transition(operation)?;
        let (chat_id, event_id_floor) = owner.membership_floor()?;
        let floors = owner.require_plain_text_archive_config(config)?;
        ensure!(
            floors.0 == chat_id && revision.matches_actual_v4(owner),
            "actual v4 membership owner/scope mismatch"
        );
        let repo = Self {
            db: owner.db().clone(),
            gate: Mutex::new(()),
            chat_id,
            event_id_floor,
            search_revision: Some(revision),
        };
        repo.scope(chat_id, config)?;
        Ok(repo)
    }

    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn actual_v4_startup_author_ids_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        config: &Config,
    ) -> anyhow::Result<Vec<i64>> {
        use crate::db::ActualMembershipOperation::Select;
        let repo = Self::actual_v4_membership_repository(&owner, revision, Select, config)?;
        let users = repo.startup_author_ids_on(tx).await?;
        owner.require_membership_transition(Select)?;
        Ok(users)
    }

    /// Persist only the profile phase with the real observation timestamp
    /// and exact requested/returned identity. The caller publishes this
    /// separate transaction before a snapshot phase may start.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn observe_actual_v4_ranked_profile_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        requested: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
        config: &Config,
    ) -> anyhow::Result<()> {
        use crate::db::ActualMembershipOperation::Profile;
        let repo = Self::actual_v4_membership_repository(&owner, revision, Profile, config)?;
        let observed_at = Self::ranked_observation_time(requested, member, observed_at)?;
        repo.observe_ranked_profile_on(tx, requested, member, observed_at)
            .await?;
        owner.require_membership_transition(Profile)
    }

    /// Persist only the existing membership snapshot reducer; no profile
    /// rewrite or membership event, no artificial revision increment, and no
    /// independent checkpoint/publication authority.
    #[cfg(all(feature = "turso-origin-audit", unix))]
    pub(crate) async fn save_actual_v4_ranked_member_on(
        owner: std::sync::Arc<crate::db::ActualSyntheticRuntimeOwner>,
        revision: std::sync::Arc<crate::features::search_turso::native_revision::RevisionGate>,
        tx: &turso::transaction::Transaction<'_>,
        requested: i64,
        member: &teloxide::types::ChatMember,
        observed_at: DateTime<Utc>,
        config: &Config,
    ) -> anyhow::Result<()> {
        use crate::db::ActualMembershipOperation::Snapshot;
        let repo = Self::actual_v4_membership_repository(&owner, revision, Snapshot, config)?;
        let observed_at = Self::ranked_observation_time(requested, member, observed_at)?;
        let snapshot = MemberSnapshot::from_observation(repo.chat_id, member, observed_at)?;
        repo.save_member_snapshot_on(tx, &snapshot).await?;
        owner.require_membership_transition(Snapshot)
    }
}

fn clock_text() -> anyhow::Result<String> {
    Ok(time_text(
        DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
            .context("invalid membership clock")?,
    ))
}

async fn validate_existing_times(conn: &Connection, s: &MemberSnapshot) -> anyhow::Result<()> {
    let mut rows=conn.query("SELECT observed_at FROM telegram_chat_member_snapshots WHERE chat_id=? AND telegram_user_id=?",(s.chat_id,s.user_id)).await?;
    if let Some(row) = rows.next().await? {
        parse_time(&row.get::<String>(0)?)?;
        ensure!(rows.next().await?.is_none(), "nonunique member snapshot");
    }
    drop(rows);
    let mut rows=conn.query("SELECT member_observed_at,first_joined_at,last_joined_at,last_left_at,membership_first_confirmed_at,membership_last_confirmed_at
        FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",(s.chat_id,s.user_id)).await?;
    if let Some(row) = rows.next().await? {
        for i in 0..6 {
            match row.get_value(i)? {
                Value::Null => {}
                Value::Text(v) => {
                    parse_time(&v)?;
                }
                _ => anyhow::bail!("invalid imported membership time"),
            }
        }
        ensure!(
            rows.next().await?.is_none(),
            "nonunique membership identity"
        );
    }
    Ok(())
}

async fn write_snapshot(conn: &Connection, s: &MemberSnapshot, now: &str) -> anyhow::Result<()> {
    validate_existing_times(conn, s).await?;
    let time = time_text(s.observed_at);
    parse_time(&time)?;
    let confirmed = s.is_present.then_some(time.as_str());
    conn.execute("INSERT INTO telegram_chat_member_snapshots (chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at)
        VALUES(?1,?2,?3,?4,?5,?6,?7)
        ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET status=excluded.status,is_admin=excluded.is_admin,
            is_present=excluded.is_present,raw_json=excluded.raw_json,observed_at=excluded.observed_at
        WHERE excluded.observed_at>=telegram_chat_member_snapshots.observed_at",
        params_from_iter(vec![Value::Integer(s.chat_id),Value::Integer(s.user_id),text_value(&s.status),Value::Integer(i64::from(s.is_admin)),
            Value::Integer(i64::from(s.is_present)),text_value(&serde_json::to_string(&s.raw_json)?),text_value(&time)])).await?;
    // PG GREATEST/LEAST ignore NULL, unlike SQLite scalar MIN/MAX.
    // The fallback COALESCE is required to preserve membership evidence.
    conn.execute("INSERT INTO telegram_chat_users (
        chat_id,telegram_user_id,member_status,is_admin,is_present,member_observed_at,
        membership_first_confirmed_at,membership_last_confirmed_at,created_at,updated_at,
        message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,
        via_chat_folder_invite_link,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?8,?8,0,0,0,0,0,0,0,0,0,0,'{}','[]')
        ON CONFLICT(chat_id,telegram_user_id) DO UPDATE SET
          member_status=CASE WHEN member_observed_at IS NULL OR excluded.member_observed_at>=member_observed_at THEN excluded.member_status ELSE member_status END,
          is_admin=CASE WHEN member_observed_at IS NULL OR excluded.member_observed_at>=member_observed_at THEN excluded.is_admin ELSE is_admin END,
          is_present=CASE WHEN member_observed_at IS NULL OR excluded.member_observed_at>=member_observed_at THEN excluded.is_present ELSE is_present END,
          member_observed_at=COALESCE(MAX(member_observed_at,excluded.member_observed_at),member_observed_at,excluded.member_observed_at),
          membership_first_confirmed_at=COALESCE(MIN(membership_first_confirmed_at,excluded.membership_first_confirmed_at),membership_first_confirmed_at,excluded.membership_first_confirmed_at),
          membership_last_confirmed_at=COALESCE(MAX(membership_last_confirmed_at,excluded.membership_last_confirmed_at),membership_last_confirmed_at,excluded.membership_last_confirmed_at),
          updated_at=excluded.updated_at",
        params_from_iter(vec![Value::Integer(s.chat_id),Value::Integer(s.user_id),text_value(&s.status),Value::Integer(i64::from(s.is_admin)),
            Value::Integer(i64::from(s.is_present)),text_value(&time),nullable_text(confirmed),text_value(now)])).await?;
    Ok(())
}
