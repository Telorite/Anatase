//! Explicit ignored-test materialization on distinct, immutable offline copies.
//! No activation, epochs state, owner triggers, or production admission.
use super::*;
use crate::features::stats::{repo::UserActivitySummary, types::UserActivity};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FactsProof {
    pub rows_scanned: usize,
    pub lexical_rows: usize,
    pub activity_rows: usize,
    pub reaction_rows: i64,
    pub lexical_digest: String,
    pub activity_digest: String,
    pub reaction_digest: String,
    pub timezone_fingerprint: String,
    pub lexical_fingerprint: String,
    pub policy: String,
}

/// Canonical scope-local source fold; no candidate cutoff or visibility filtering.
async fn source_facts(
    conn: &Connection,
    chat: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<(shared::Counts, activity::DayCounts, usize, String)> {
    let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow")?;
    let sql = format!(
        "SELECT user_id,source_channel_id,text{} FROM telegram_messages WHERE chat_id=?1",
        activity::SELECT_SUFFIX
    );
    let mut rows = conn.query(&sql, (chat,)).await?;
    let mut words = shared::Counts::new();
    let mut days = activity::DayCounts::new();
    let mut n = 0usize;
    while let Some(row) = rows.next().await? {
        let item = LexicalRow::from_row(&row, Some(&zone))?;
        shared::add_backfill(&mut words, &item, profile)?;
        activity::add_delta(&mut days, item.activity.as_ref(), 1)?;
        n = n.checked_add(1).context("source cardinality overflow")?;
    }
    Ok((words, days, n, activity::timezone_fingerprint(&zone)))
}

async fn validate_scope_count(conn: &Connection, table: &str, chat: i64) -> anyhow::Result<i64> {
    ensure!(
        [COUNTS, activity::TABLE, "native_personal_reaction_totals"].contains(&table),
        "unknown projection table"
    );
    let mut rows = conn
        .query(
            &format!("SELECT count(*),coalesce(sum(chat_id<>?1),0) FROM {table}"),
            (chat,),
        )
        .await?;
    let r = rows.next().await?.context("missing scope cardinality")?;
    ensure!(
        r.get::<i64>(1)? == 0 && rows.next().await?.is_none(),
        "foreign scope projection row"
    );
    Ok(r.get(0)?)
}

async fn proof(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    words: &shared::Counts,
    days: &activity::DayCounts,
    n: usize,
    tz: String,
    reaction_digest: String,
) -> anyhow::Result<FactsProof> {
    let lexical_digest = shared::verify_backfill(tx, chat, words).await?;
    activity::verify_backfill(tx, chat, days).await?;
    ensure!(
        validate_scope_count(tx, COUNTS, chat).await? == i64::try_from(words.len())?,
        "lexical cardinality differs"
    );
    ensure!(
        validate_scope_count(tx, activity::TABLE, chat).await? == i64::try_from(days.len())?,
        "activity cardinality differs"
    );
    let mut hash = Sha256::new();
    for (&(actor, day), counts) in days {
        hash.update(actor.to_le_bytes());
        hash.update(day.to_le_bytes());
        for count in counts {
            hash.update(count.to_le_bytes());
        }
    }
    Ok(FactsProof {
        rows_scanned: n,
        lexical_rows: words.len(),
        activity_rows: days.len(),
        reaction_rows: validate_scope_count(tx, "native_personal_reaction_totals", chat).await?,
        lexical_digest,
        activity_digest: hash.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        reaction_digest,
        timezone_fingerprint: tz,
        lexical_fingerprint: PgLexicalProfile::fingerprint().into(),
        policy: shared::POLICY.into(),
    })
}

/// Builder only. Caller has byte-verified a NEW isolated copy. Exactly five
/// authored objects; state/trigger/receipt objects are intentionally absent.
pub(crate) async fn materialize(
    conn: &mut Connection,
    chat: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<FactsProof> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    for ddl in [shared::COUNTS_DDL, activity::DDL, reactions::DDL] {
        tx.execute(ddl, ()).await?;
    }
    let (words, days, n, tz) = source_facts(&tx, chat, profile).await?;
    shared::insert_backfill(&tx, chat, &words).await?;
    activity::backfill(&tx, chat, &days).await?;
    let digest = reactions::backfill(&tx, chat).await?;
    for ddl in [shared::RANK_DDL, shared::TOKEN_DDL] {
        tx.execute(ddl, ()).await?;
    }
    let p = proof(&tx, chat, &words, &days, n, tz, digest).await?;
    tx.commit().await?;
    Ok(p)
}

/// Recompute every materialized row from canonical source on reopened read-only
/// copy; no write, no new state, full set cardinality and deterministic digests.
pub(crate) async fn independently_verify(
    conn: &mut Connection,
    chat: i64,
    profile: PgLexicalProfile,
) -> anyhow::Result<FactsProof> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .await?;
    let (words, days, n, tz) = source_facts(&tx, chat, profile).await?;
    let digest = reactions::verify_backfill(&tx, chat).await?;
    let p = proof(&tx, chat, &words, &days, n, tz, digest).await?;
    tx.commit().await?;
    Ok(p)
}

pub(crate) async fn personal_counts(
    conn: &Connection,
    chat: i64,
    user: i64,
    stops: &[String],
) -> anyhow::Result<BTreeMap<String, i64>> {
    let mut rows=conn.query("SELECT word,occurrences FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND personal_eligible=1 AND ?2<>?3 AND coalesce((SELECT is_bot FROM telegram_user_profiles WHERE telegram_user_id=?2),0)=0",(chat,user,TELEGRAM_SERVICE_USER_ID)).await?;
    let stops: std::collections::HashSet<_> = stops.iter().map(String::as_str).collect();
    let mut result = BTreeMap::new();
    while let Some(row) = rows.next().await? {
        let word = row.get::<String>(0)?;
        let count = row.get::<i64>(1)?;
        ensure!(
            shared::eligibility(&word) == 1 && count > 0,
            "invalid projected count"
        );
        if !stops.contains(word.as_str()) {
            ensure!(
                result.insert(word, count).is_none(),
                "duplicate projected count"
            );
        }
    }
    Ok(result)
}

pub(crate) async fn personal_activity(
    conn: &Connection,
    chat: i64,
    user: i64,
) -> anyhow::Result<Option<UserActivitySummary>> {
    use crate::features::stats::repo::UserActivityExtras;
    let (mut activity, active_days): (UserActivity, i64) =
        activity::totals(conn, chat, user).await?;
    let Some((received, given)) = reactions::read_fast(conn, chat, user).await? else {
        return Ok(None);
    };
    activity.reactions_received = received;
    Ok(Some(UserActivitySummary {
        activity,
        extras: UserActivityExtras {
            active_days,
            reactions_given: given,
            replies_to_bot: 0,
            post_comments: 0,
        },
    }))
}

#[tokio::test]
async fn synthetic_projection_recomputes_complete_facts_and_rejects_mutations() -> anyhow::Result<()>
{
    let db = turso::Builder::new_local(":memory:").build().await?;
    let mut c = db.connect()?;
    c.execute(&format!("CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,source_channel_id INTEGER,text TEXT{})",activity::SCRATCH_COLUMNS),()).await?;
    c.execute("CREATE TABLE telegram_message_reaction_counts(chat_id INTEGER,message_id INTEGER,total_count INTEGER)",()).await?;
    c.execute("CREATE TABLE telegram_message_reactions(id INTEGER,chat_id INTEGER,message_id INTEGER,user_id INTEGER,old_reactions TEXT,new_reactions TEXT)",()).await?;
    c.execute(
        "CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY,is_bot INTEGER)",
        (),
    )
    .await?;
    c.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,created_at,has_photo) VALUES(-42,1,1,'ёж ёж Linux','2026-01-02T01:59:59Z',1),(-42,2,1,'ёж Linux','2026-01-02T02:00:00Z',0),(-43,1,1,'foreign','2026-01-01T00:00:00Z',0)",()).await?;
    c.execute(
        "INSERT INTO telegram_message_reaction_counts VALUES(-42,1,2)",
        (),
    )
    .await?;
    let profile = crate::features::lexical_profile::fixture_profile();
    let p = materialize(&mut c, -42, profile).await?;
    assert_eq!(p.rows_scanned, 2);
    assert_eq!(p.activity_rows, 2);
    assert_eq!(p.reaction_rows, 1);
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    // Valid-looking aggregate mutation (no CHECK failure) must still reject.
    c.execute(
        "UPDATE native_personal_word_counts SET occurrences=occurrences+1 WHERE word='linux'",
        (),
    )
    .await?;
    assert!(independently_verify(&mut c, -42, profile).await.is_err());
    c.execute(
        "UPDATE native_personal_word_counts SET occurrences=occurrences-1 WHERE word='linux'",
        (),
    )
    .await?;
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    c.execute(
        "UPDATE native_personal_activity_days SET messages=messages+1",
        (),
    )
    .await?;
    assert!(independently_verify(&mut c, -42, profile).await.is_err());
    c.execute(
        "UPDATE native_personal_activity_days SET messages=messages-1",
        (),
    )
    .await?;
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    c.execute(
        "UPDATE native_personal_reaction_totals SET received='3'",
        (),
    )
    .await?;
    assert!(independently_verify(&mut c, -42, profile).await.is_err());
    c.execute(
        "UPDATE native_personal_reaction_totals SET received='2'",
        (),
    )
    .await?;
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    c.execute(
        "INSERT INTO native_personal_word_counts VALUES(-43,1,'foreign',1,1,1)",
        (),
    )
    .await?;
    assert!(independently_verify(&mut c, -42, profile).await.is_err());
    c.execute(
        "DELETE FROM native_personal_word_counts WHERE chat_id=-43",
        (),
    )
    .await?;
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    assert!(materialize(&mut c, -42, profile).await.is_err());
    assert_eq!(p, independently_verify(&mut c, -42, profile).await?);
    Ok(())
}
