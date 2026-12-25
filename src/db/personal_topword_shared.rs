//! Shared lexical aggregate bootstrap; live delta is scoped to selected test or retained actual mock owner. No postings/FK or phrase
//! accelerator in this first stage: all phrases retain the source scan.
use super::{
    topword_facts_gate::{self as lexical, Dual},
    *,
};

pub(super) use super::shared_schema::{COUNTS_DDL, RANK_DDL, TOKEN_DDL};
pub(super) const POLICY: &str =
    "shared-message-words-dual-v1+activity-days-v1-moscow-05+reaction-totals-v1";

pub(super) type Counts = BTreeMap<(i64, String), Dual>;

pub(super) fn eligibility(word: &str) -> i64 {
    i64::from(lexical::personal_eligible(word))
}

pub(super) fn add_backfill(
    out: &mut Counts,
    row: &LexicalRow,
    profile: PgLexicalProfile,
) -> anyhow::Result<()> {
    let facts = lexical::facts(Some(row), profile)?;
    if facts.words.is_empty() {
        return Ok(());
    }
    let actor = facts.actor.context("missing shared lexical actor")?;
    for (word, n) in facts.words {
        out.entry((actor, word)).or_default().add(n, 1)?;
    }
    Ok(())
}

pub(super) async fn insert_backfill(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    counts: &Counts,
) -> anyhow::Result<()> {
    let mut stmt = tx
        .prepare("INSERT INTO native_personal_word_counts VALUES(?,?,?,?,?,?)")
        .await?;
    for ((user, word), dual) in counts {
        ensure!(
            dual.occurrences >= dual.messages && dual.messages > 0,
            "invalid shared backfill dual"
        );
        ensure!(
            stmt.execute((
                chat,
                *user,
                word.as_str(),
                dual.occurrences,
                dual.messages,
                eligibility(word)
            ))
            .await?
                == 1,
            "shared backfill insert"
        );
    }
    Ok(())
}

// Independently compare full typed readback to source-derived counts.
// No existing witness formats are modified; this digest is V10-only.
pub(super) async fn verify_backfill(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    counts: &Counts,
) -> anyhow::Result<String> {
    let mut rows=tx.query("SELECT user_id,word,occurrences,messages,personal_eligible FROM native_personal_word_counts WHERE chat_id=? ORDER BY user_id,word COLLATE BINARY",(chat,)).await?;
    let mut sha = Sha256::new();
    for ((user, word), dual) in counts {
        let r = rows.next().await?.context("missing shared lexical count")?;
        let expected = (
            *user,
            word.as_str(),
            dual.occurrences,
            dual.messages,
            eligibility(word),
        );
        ensure!(
            r.get::<i64>(0)? == expected.0
                && r.get::<String>(1)? == expected.1
                && r.get::<i64>(2)? == expected.2
                && r.get::<i64>(3)? == expected.3
                && r.get::<i64>(4)? == expected.4,
            "shared lexical backfill mismatch"
        );
        // Length-separated digest without retaining a duplicate serialized map.
        let bytes = serde_json::to_vec(&expected)?;
        sha.update(u64::try_from(bytes.len())?.to_be_bytes());
        sha.update(bytes);
    }
    ensure!(
        rows.next().await?.is_none(),
        "unexpected shared lexical count"
    );
    Ok(sha.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

// Exact existing personal before/after hook calls this within the pending
// source epoch, BEFORE activity/reaction updates and the one existing CAS.
// No posting fact table and no separate owner; old/new source rows are
// obtained by existing writer, not a second connection. Prepared once
// per actual source transition (transaction-lifetime, not global cache).
#[cfg(any(test, feature = "turso-origin-audit"))]
pub(super) async fn apply_delta(
    tx: &turso::transaction::Transaction<'_>,
    chat: i64,
    old: Option<&LexicalRow>,
    new: Option<&LexicalRow>,
    profile: PgLexicalProfile,
) -> anyhow::Result<()> {
    let from = lexical::facts(old, profile)?;
    let into = lexical::facts(new, profile)?;
    let deltas = lexical::author_deltas(&from, &into)?;
    if deltas.is_empty() {
        return Ok(());
    }
    let mut select=tx.prepare("SELECT occurrences,messages,personal_eligible FROM native_personal_word_counts INDEXED BY sqlite_autoindex_native_personal_word_counts_1 WHERE chat_id=? AND user_id=? AND word=?").await?;
    // Lazy prepare only used DML shapes.
    let mut insert = None;
    let mut update = None;
    let mut delete = None;
    for ((actor, word), change) in deltas {
        let mut rows = select.query((chat, actor, word)).await?;
        let prior = rows
            .next()
            .await?
            .map(|r| {
                Ok::<_, anyhow::Error>((
                    Dual {
                        occurrences: r.get(0)?,
                        messages: r.get(1)?,
                    },
                    r.get::<i64>(2)?,
                ))
            })
            .transpose()?;
        ensure!(rows.next().await?.is_none(), "duplicate shared lexical key");
        drop(rows);
        let bit = eligibility(word);
        let mut value = if let Some((v, e)) = prior {
            ensure!(
                v.occurrences >= v.messages && v.messages > 0 && e == bit,
                "invalid shared lexical prior"
            );
            v
        } else {
            Dual::default()
        };
        value.add(change.occurrences, change.messages)?;
        ensure!(
            value.occurrences >= value.messages
                && value.messages >= 0
                && (value.messages > 0 || value.occurrences == 0),
            "shared lexical underflow or inconsistent dual"
        );
        let changed = match (prior, value.messages) {
            (Some(_), 0) => {
                if delete.is_none() {
                    delete=Some(tx.prepare("DELETE FROM native_personal_word_counts INDEXED BY sqlite_autoindex_native_personal_word_counts_1 WHERE chat_id=? AND user_id=? AND word=?").await?);
                }
                delete
                    .as_mut()
                    .context("missing delete statement")?
                    .execute((chat, actor, word))
                    .await?
            }
            (Some(_), _) => {
                if update.is_none() {
                    update=Some(tx.prepare("UPDATE native_personal_word_counts INDEXED BY sqlite_autoindex_native_personal_word_counts_1 SET occurrences=?,messages=? WHERE chat_id=? AND user_id=? AND word=?").await?);
                }
                update
                    .as_mut()
                    .context("missing update statement")?
                    .execute((value.occurrences, value.messages, chat, actor, word))
                    .await?
            }
            (None, n) if n > 0 => {
                if insert.is_none() {
                    insert = Some(
                        tx.prepare("INSERT INTO native_personal_word_counts VALUES(?,?,?,?,?,?)")
                            .await?,
                    );
                }
                insert
                    .as_mut()
                    .context("missing insert statement")?
                    .execute((chat, actor, word, value.occurrences, value.messages, bit))
                    .await?
            }
            (None, _) => anyhow::bail!("missing shared lexical delta base"),
        };
        ensure!(changed == 1, "shared lexical DML lost key");
    }
    Ok(())
}
