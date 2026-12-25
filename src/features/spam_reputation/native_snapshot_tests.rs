//! Synthetic owner-only bridge of the existing PG snapshot contract. This
//! module is compiled only in tests; no worker, public API or admission path.
use super::*;
use crate::{
    config::Config,
    db::{telegram::NATIVE_CHAT_USERS_DDL, turso_time::canonical_pg_timestamp},
    features::decision_audit::repo::embedded::require_definition,
};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use turso::transaction::TransactionBehavior;

const SNAPSHOT: &str = "CREATE TABLE shared_spam_reputation (
 telegram_user_id INTEGER NOT NULL,source_instance_id TEXT NOT NULL,synced_at TEXT NOT NULL,
 PRIMARY KEY(telegram_user_id,source_instance_id)
)";
const INDEX: &str = "CREATE INDEX shared_spam_reputation_source_idx ON shared_spam_reputation(source_instance_id,telegram_user_id)";

// A fixture holds its own config and existing database handle together;
// neither scope nor instance is caller selectable. The actual native owner
// does not admit this profile yet. This tests the missing storage mechanism,
// not full owner wiring, permissions or production eligibility.
struct FixtureOwner {
    config: Config,
    db: turso::Database,
}

impl FixtureOwner {
    async fn sync(
        &self,
        store: &SpamReputationStore,
        now: DateTime<Utc>,
    ) -> anyhow::Result<SyncSummary> {
        let instance = &self.config.community.instance.id;
        let chats = reputation_chat_ids(&self.config);
        anyhow::ensure!(
            self.config.community.spam_reputation.enabled
                && !instance.trim().is_empty()
                && !chats.is_empty(),
            "reputation fixture outside configured instance"
        );
        anyhow::ensure!(
            chats.iter().all(|id| self.config.chat_by_id(*id).is_some()),
            "reputation fixture registry mismatch"
        );
        let mut conn = self.db.connect()?;
        require_definition(&conn, "table", "telegram_chat_users", NATIVE_CHAT_USERS_DDL).await?;
        require_definition(&conn, "table", "shared_spam_reputation", SNAPSHOT).await?;
        require_definition(&conn, "index", "shared_spam_reputation_source_idx", INDEX).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut local = BTreeMap::<i64, bool>::new();
        // Same configured chat set and bool_or semantics as PG. One source
        // transaction, no query of unrelated chats or independent DB opening.
        for chat in chats {
            let mut rows = tx
                .query(
                    "SELECT telegram_user_id,is_spammer FROM telegram_chat_users WHERE chat_id=?",
                    (chat,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let user = row.get::<i64>(0)?;
                let value = row.get::<i64>(1)?;
                anyhow::ensure!(matches!(value, 0 | 1), "invalid native reputation boolean");
                *local.entry(user).or_default() |= value == 1;
            }
        }
        tx.commit().await?;
        store
            .reconcile_instance_decisions(instance, &local.into_iter().collect::<Vec<_>>())
            .await?;
        let active = store.active_decisions().await?;
        self.replace(&active, now).await?;
        Ok(SyncSummary {
            spammer_count: active
                .iter()
                .map(|(id, _)| id)
                .collect::<HashSet<_>>()
                .len(),
            source_decision_count: active.len(),
        })
    }

    async fn replace(&self, incoming: &[(i64, String)], now: DateTime<Utc>) -> anyhow::Result<()> {
        let mut conn = self.db.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let mut rows = tx.query("SELECT telegram_user_id,source_instance_id FROM shared_spam_reputation ORDER BY telegram_user_id,source_instance_id", ()).await?;
        let mut current = Vec::new();
        while let Some(row) = rows.next().await? {
            current.push((row.get::<i64>(0)?, row.get::<String>(1)?));
        }
        drop(rows);
        if current == incoming {
            tx.commit().await?;
            return Ok(());
        }
        let ts = canonical_pg_timestamp(now)?;
        let result: anyhow::Result<()> = async {
            tx.execute("DELETE FROM shared_spam_reputation", ()).await?;
            for (id, source) in incoming {
                tx.execute("INSERT INTO shared_spam_reputation(telegram_user_id,source_instance_id,synced_at) VALUES(?,?,?)", turso::params![*id, source.as_str(), ts.as_str()]).await?;
            }
            Ok(())
        }.await;
        match result {
            Ok(()) => tx.commit().await?,
            Err(err) => {
                tx.rollback().await?;
                return Err(err);
            }
        }
        Ok(())
    }

    async fn state(&self) -> Vec<(i64, String, String)> {
        let conn = self.db.connect().unwrap();
        let mut rows = conn.query("SELECT telegram_user_id,source_instance_id,synced_at FROM shared_spam_reputation ORDER BY telegram_user_id,source_instance_id", ()).await.unwrap();
        let mut result = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            result.push((
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get(2).unwrap(),
            ));
        }
        result
    }
}

async fn owner(path: &Path, instance: &str, chat_id: i64, review: Option<i64>) -> FixtureOwner {
    let mut config = crate::config::test_config();
    config.community.instance.id = instance.into();
    config.community.spam_reputation.enabled = true;
    let main = config.community.chats.get_mut("main").unwrap();
    main.id = chat_id;
    main.review_destination = false;
    if let Some(review_id) = review {
        let mut second = main.clone();
        second.id = review_id;
        second.ingest = false;
        second.moderation = false;
        second.manual_moderation = false;
        second.review_destination = true;
        config.community.chats.insert("review".into(), second);
    }
    config.chat_registry =
        crate::community::registry::ChatRegistry::new(&config.community).unwrap();
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .experimental_multiprocess_wal(false)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    for ddl in [NATIVE_CHAT_USERS_DDL, SNAPSHOT, INDEX] {
        conn.execute(ddl, ()).await.unwrap();
    }
    FixtureOwner { config, db }
}
async fn record(owner: &FixtureOwner, chat: i64, user: i64, flag: i64) {
    let conn = owner.db.connect().unwrap();
    conn.execute("INSERT INTO telegram_chat_users(chat_id,telegram_user_id,first_seen_at,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,is_admin,via_chat_folder_invite_link,created_at,updated_at,is_spammer,spam_score,spam_message_count,spam_types,spam_profile_labels) VALUES(?1,?2,?3,1,0,0,0,0,0,0,0,?3,?3,?4,0,0,'{}','[]')", turso::params![chat,user,"2026-01-01 00:00:00+00:00",flag]).await.unwrap();
}

#[tokio::test]
async fn synthetic_native_reputation_snapshot_two_owners() {
    let dir = tempfile::tempdir().unwrap();
    let shared = dir.path().join("shared.sqlite");
    let first = owner(&dir.path().join("first.db"), "first", -1001, None).await;
    let mut second = owner(&dir.path().join("second.db"), "second", -1002, Some(-1003)).await;
    let a = SpamReputationStore::connect(&shared).await.unwrap();
    let b = SpamReputationStore::connect(&shared).await.unwrap();
    let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let later = now + chrono::Duration::seconds(1);
    record(&first, -1001, 21, 1).await;
    record(&first, -1001, 22, 1).await;
    record(&first, -1999, 99, 1).await;
    record(&second, -1002, 21, 0).await;
    record(&second, -1003, 21, 1).await;
    record(&second, -1002, 23, 1).await;
    let _ = first.sync(&a, now).await.unwrap();
    let _ = second.sync(&b, now).await.unwrap();
    assert_eq!(
        first.sync(&a, now).await.unwrap(),
        SyncSummary {
            spammer_count: 3,
            source_decision_count: 4
        }
    );
    let expected = vec![
        (21, "first".into()),
        (21, "second".into()),
        (22, "first".into()),
        (23, "second".into()),
    ];
    assert_eq!(a.active_decisions().await.unwrap(), expected);
    let before = first.state().await;
    first
        .sync(&a, later + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert_eq!(
        first.state().await,
        before,
        "unchanged snapshots retain exact timestamps"
    );
    second.sync(&b, later).await.unwrap();
    assert_eq!(second.state().await, before);
    // Duplicate synthetic primary key after deletion tests rollback of a
    // partially written local snapshot without modifying permissions.
    let invalid = vec![expected[0].clone(), expected[0].clone()];
    assert!(first.replace(&invalid, later).await.is_err());
    assert_eq!(first.state().await, before);
    // Explicit false retracts only own decision; absence remains distinct.
    let c = first.db.connect().unwrap();
    c.execute(
        "UPDATE telegram_chat_users SET is_spammer=0 WHERE chat_id=-1001 AND telegram_user_id=21",
        (),
    )
    .await
    .unwrap();
    c.execute(
        "DELETE FROM telegram_chat_users WHERE chat_id=-1001 AND telegram_user_id=22",
        (),
    )
    .await
    .unwrap();
    first.sync(&a, later).await.unwrap();
    second.sync(&b, later).await.unwrap();
    assert_eq!(first.state().await, second.state().await);
    assert_eq!(
        a.active_decisions().await.unwrap(),
        vec![
            (21, "second".into()),
            (22, "first".into()),
            (23, "second".into())
        ]
    );
    second.config.community.spam_reputation.enabled = false;
    let unchanged = second.state().await;
    assert!(second.sync(&b, later).await.is_err());
    assert_eq!(second.state().await, unchanged);
    drop(a);
    drop(b);
    let reopened = SpamReputationStore::connect(&shared).await.unwrap();
    assert_eq!(reopened.active_decisions().await.unwrap().len(), 3);
}
