//! Read-only ordinary stats over an already audited, synthetic Native79 copy.
//! Does not add runtime/source ownership, routing, or authorization.
use super::*;
use sha2::{Digest, Sha256};
use std::fs;

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

const DENSE_PINS: [(&str, &str, u64); 2] = [
    (
        "target.db",
        "f5b623197555c7b1de34cee6d294517b7c13e8bc21dabc532a1f5e009134ca13",
        1691648,
    ),
    (
        "target.db-wal",
        "5274ba9a61fcf9cf25015bb19b406541662fdb3c4504efbfaab9750baac8b53b",
        1268992,
    ),
];

fn copy_dense_fixture() -> anyhow::Result<(tempfile::TempDir, PathBuf)> {
    let source = PathBuf::from(std::env::var("ANATASE_TEST_NATIVE79_DENSE_RUNTIME_DIR")?);
    let temp = tempfile::tempdir()?;
    for (name, expected, size) in DENSE_PINS {
        let path = source.join(name);
        let meta = fs::symlink_metadata(&path)?;
        ensure!(
            meta.file_type().is_file() && meta.len() == size,
            "synthetic fixture only"
        );
        let bytes = fs::read(&path)?;
        ensure!(digest(&bytes) == expected, "synthetic fixture only");
        fs::write(temp.path().join(name), bytes)?;
    }
    Ok((temp, source))
}

#[tokio::test]
#[ignore = "requires exact generated dense native79 post-floor pair"]
async fn dense_import_stats_ordinary_readers() -> anyhow::Result<()> {
    let (temp, source) = copy_dense_fixture()?;
    let path = temp.path().join("target.db");
    let db = Builder::new_local(path.to_str().context("fixture path")?)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("BEGIN", ()).await?;
    let chat = -1004242;
    let counts = |rows: Vec<TopMessage>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.messages, r.reactions_received))
            .collect::<Vec<_>>()
    };
    // These are independently enumerated from original authored synthetic
    // messages, not derived from returned query rows. Bot author 7104 is excluded.
    let all = [
        (7002, 5, 0),
        (7001, 3, 0),
        (7199, 1, 10),
        (7101, 1, 0),
        (7102, 1, 0),
        (7103, 1, 0),
    ];
    let ascending = [
        (7101, 1, 0),
        (7102, 1, 0),
        (7103, 1, 0),
        (7199, 1, 10),
        (7001, 3, 0),
        (7002, 5, 0),
    ];
    for k in [0_i64, 1, 2, 6, 20] {
        let n = (k as usize).min(all.len());
        assert_eq!(
            counts(ranked_message_users_current(&conn, chat, k, false, None).await?),
            all[..n]
        );
        assert_eq!(
            counts(ranked_message_users_current(&conn, chat, k, true, None).await?),
            ascending[..n]
        );
    }
    let window = ReportWindow::new(
        timestamp("2026-01-01T00:00:00.123456Z")?,
        timestamp("2026-01-01T00:00:03.123456Z")?,
        0,
    );
    // Exact microsecond lower bound includes 101 and 201; the upper
    // bound excludes 207. Whole seconds include 102,202,203 but not 104.
    assert_eq!(
        counts(ranked_message_users_current(&conn, chat, 20, false, Some(window)).await?),
        [(7002, 3, 0), (7199, 1, 10), (7001, 1, 0)]
    );
    assert!(
        ranked_message_users_current(&conn, chat - 1, 20, false, None)
            .await?
            .is_empty()
    );
    let profile = crate::features::lexical_profile::fixture_profile();
    let words = |rows: Vec<TopWordUserRow>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.occurrences, r.messages))
            .collect::<Vec<_>>()
    };
    let expected = [
        (7002, 4, 4),
        (7001, 1, 1),
        (7101, 1, 1),
        (7102, 1, 1),
        (7103, 1, 1),
    ];
    for k in [0_i64, 1, 2, 5, 20] {
        assert_eq!(
            words(top_word_users_current(&conn, chat, "synthetic", k, profile).await?),
            expected[..(k as usize).min(expected.len())]
        );
    }
    assert_eq!(
        words(top_word_users_current(&conn, chat, "synthetic pending", 20, profile).await?),
        [(7002, 2, 2)]
    );
    assert!(
        top_word_users_current(&conn, chat, "syntheti", 20, profile)
            .await?
            .is_empty()
    );
    let personal = personal_word_counts_current(&conn, chat, 7002, &[], profile).await?;
    assert_eq!(
        personal.0,
        BTreeMap::from([
            ("claimed".to_owned(), 1),
            ("link".to_owned(), 1),
            ("never".to_owned(), 1),
            ("ordinary".to_owned(), 1),
            ("pending".to_owned(), 2),
            ("removed".to_owned(), 1),
            ("revised".to_owned(), 1),
            ("source".to_owned(), 1),
            ("synthetic".to_owned(), 4),
        ])
    );
    let me = user_activity_current(&conn, chat, 7001, false).await?;
    assert_eq!(
        me.activity,
        UserActivity {
            messages: 3,
            replies: 0,
            links: 1,
            media: 0,
            voices: 0,
            reactions_received: 0
        }
    );
    assert_eq!(me.extras.active_days, 2);
    let mut view = conn.query(
        "SELECT 1 FROM sqlite_schema WHERE type='view' AND name='telegram_message_reaction_totals'", (),
    ).await?;
    ensure!(
        view.next().await?.is_none(),
        "direct-final fixture must not manufacture a view"
    );
    drop(view);
    let (authors, reactions) = top_reacted_pair_v2_fixture(&conn, chat, 20).await?;
    assert_eq!(authors, [7199]);
    assert_eq!(
        reactions
            .iter()
            .map(|r| (r.message_id, r.total_count))
            .collect::<Vec<_>>(),
        [(101, 10)]
    );
    // Aggregate 10, not the sum of the additional two actor observations.
    let (foreign, rows) = top_reacted_pair_v2_fixture(&conn, chat - 1, 20).await?;
    assert!(foreign.is_empty() && rows.is_empty());
    conn.execute("COMMIT", ()).await?;
    drop(conn);
    drop(db);
    for (name, expected, _) in DENSE_PINS {
        ensure!(
            digest(&fs::read(source.join(name))?) == expected,
            "original fixture changed"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires exact generated dense native79 post-floor pair"]
async fn dense_import_canonical_activity_sources() -> anyhow::Result<()> {
    let (temp, source) = copy_dense_fixture()?;
    let path = temp.path().join("target.db");
    const CHAT: i64 = -1004242;
    let at = "2026-01-02 00:00:00+00:00";
    // Deliberately separate current-state and compatibility-source facts on a
    // disposable synthetic copy. These inserts do not pretend to be a bot,
    // alter an actual fixture, or perform a migration of a live database.
    {
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .build()
            .await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        let state_sql = "INSERT INTO telegram_message_reaction_state
            (chat_id,message_id,actor_kind,actor_id,event_at,origin,bot_id,source_id,reactions,total_count)
            VALUES(?1,?2,?3,?4,?5,0,0,0,?6,?7)";
        let reactions = |count: usize| {
            serde_json::to_string(
                &["👍", "❤️", "🔥"][..count]
                    .iter()
                    .map(|emoji| serde_json::json!({"type":"emoji","emoji":emoji}))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        // Actor-only current total 2+1=3 for msg104, no legacy snapshot.
        // msg501 has a present zero aggregate overriding an actor count2.
        for (mid, kind, actor, count) in [
            (104_i64, 1_i64, 7001_i64, 2usize),
            (104, 2, -1007777, 1),
            (501, 0, 0, 0),
            (501, 1, 7002, 2),
        ] {
            let payload = reactions(count);
            assert_eq!(
                tx.execute(
                    state_sql,
                    turso::params![CHAT, mid, kind, actor, at, payload, count as i64]
                )
                .await?,
                1
            );
        }
        // A compatibility snapshot of 9 for msg501 deliberately differs
        // from the canonical zero. Old readers must retain 9.
        assert_eq!(
            tx.execute(
                "INSERT INTO telegram_message_reaction_counts
            (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at)
            VALUES(?1,501,'[]',9,'{}',?2,?2)",
                (CHAT, "2026-01-01 23:59:59.999999+00:00")
            )
            .await?,
            1
        );
        // Report snapshots count present aggregate state rows by event_at,
        // independently of total_count, message archive and actor updates.
        for (chat, mid, event_at) in [
            (CHAT, 99901_i64, "2026-01-01 23:59:59.999999+00:00"),
            (CHAT, 99902, "2026-01-02 00:00:01+00:00"),
            (CHAT - 1, 99903, at),
        ] {
            assert_eq!(
                tx.execute(
                    state_sql,
                    turso::params![chat, mid, 0_i64, 0_i64, event_at, "[]", 0_i64]
                )
                .await?,
                1
            );
        }
        for mid in [99904_i64, 99905] {
            assert_eq!(
                tx.execute(
                    "INSERT INTO telegram_message_reaction_counts
                (chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at)
                VALUES(?1,?2,'[]',0,'{}',?3,?3)",
                    (CHAT, mid, "2026-01-02 00:00:01+00:00")
                )
                .await?,
                1
            );
        }
        tx.commit().await?;
    }
    let db = Builder::new_local(path.to_str().context("fixture path")?)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    conn.execute("BEGIN", ()).await?;
    let legacy = ReactionRankingSource::Legacy;
    let canonical = ReactionRankingSource::OrderedFixture;
    let counts = |rows: Vec<TopMessage>| {
        rows.into_iter()
            .map(|r| (r.user_id, r.messages, r.reactions_received))
            .collect::<Vec<_>>()
    };
    let old = [
        (7002, 5, 0),
        (7001, 3, 9),
        (7199, 1, 10),
        (7101, 1, 0),
        (7102, 1, 0),
        (7103, 1, 0),
    ];
    let new = [
        (7002, 5, 3),
        (7001, 3, 0),
        (7199, 1, 10),
        (7101, 1, 0),
        (7102, 1, 0),
        (7103, 1, 0),
    ];
    let broad = ReportWindow::new(
        timestamp("2025-12-23T00:00:00Z")?,
        timestamp("2026-01-03T00:00:00Z")?,
        0,
    );
    for (mode, expected) in [(legacy, old), (canonical, new)] {
        for ascending in [false, true] {
            let mut reference = expected.to_vec();
            if ascending {
                reference.sort_by_key(|&(user, messages, reactions)| (messages, reactions, user));
            }
            for k in [1, 2, 6, 20] {
                let n = k.min(reference.len());
                // Assert that the optimized group path itself succeeds;
                // a successful raw fallback must not mask a grouped defect.
                let grouped = ranked_alltime_grouped(&conn, CHAT, k, ascending, mode)
                    .await?
                    .context("grouped fixture must qualify")?;
                assert_eq!(counts(grouped), reference[..n]);
                assert_eq!(
                    counts(
                        ranked_message_users_from(&conn, CHAT, k as i64, ascending, None, mode)
                            .await?
                    ),
                    reference[..n]
                );
                assert_eq!(
                    counts(
                        ranked_message_users_from(
                            &conn,
                            CHAT,
                            k as i64,
                            ascending,
                            Some(broad),
                            mode
                        )
                        .await?
                    ),
                    reference[..n]
                );
            }
        }
    }
    for (user, old_received, new_received) in
        [(7002_i64, 0, 3), (7001, 9, 0), (7199, 10, 10), (7104, 0, 0)]
    {
        let a = user_activity_current(&conn, CHAT, user, false).await?;
        let b = user_activity_from(&conn, CHAT, user, false, canonical).await?;
        assert_eq!(a.activity.reactions_received, old_received);
        assert_eq!(b.activity.reactions_received, new_received);
        let mut expected = a.clone();
        expected.activity.reactions_received = new_received;
        assert_eq!(b, expected);
    }
    let (author_ids, rows) = top_reacted_pair_v2_fixture(&conn, CHAT, 20).await?;
    assert_eq!(author_ids, [7199, 7002]);
    assert_eq!(
        rows.iter()
            .map(|r| (r.message_id, r.total_count))
            .collect::<Vec<_>>(),
        [(101, 10), (104, 3)]
    );
    let legacy_rows = top_reacted_current(&conn, CHAT, 20).await?;
    assert_eq!(
        legacy_rows
            .iter()
            .map(|r| (r.message_id, r.total_count))
            .collect::<Vec<_>>(),
        [(101, 10), (501, 9)]
    );
    assert!(
        ranked_message_users_from(&conn, CHAT - 1, 20, false, None, canonical)
            .await?
            .is_empty()
    );
    assert_eq!(
        user_activity_from(&conn, CHAT - 1, 7002, false, canonical)
            .await?
            .activity,
        UserActivity::default()
    );
    use super::super::{repo::AggregateSnapshotSource, turso_chat, types::StatsPeriod};
    // Fixtures contain two original aggregates (one zero), current state
    // only and compatibility-only records, stale timestamps, actors and a
    // foreign chat. Canonical and legacy intentionally disagree.
    for (chat, start, end, legacy_count, canonical_count) in [
        (CHAT, "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", 1, 1),
        (CHAT, "2026-01-01T00:00:01Z", "2026-01-01T00:00:02Z", 1, 1),
        (
            CHAT,
            "2026-01-01T23:59:59.999999Z",
            "2026-01-02T00:00:00Z",
            1,
            1,
        ),
        (CHAT, "2026-01-02T00:00:00Z", "2026-01-02T00:00:01Z", 0, 1),
        (CHAT, "2026-01-02T00:00:01Z", "2026-01-02T00:00:02Z", 2, 1),
        (CHAT, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00Z", 0, 0),
        (
            CHAT - 1,
            "2026-01-02T00:00:00Z",
            "2026-01-02T00:00:01Z",
            0,
            1,
        ),
    ] {
        let window = ReportWindow::new(timestamp(start)?, timestamp(end)?, 20_455);
        let legacy = turso_chat::report(&conn, chat, StatsPeriod::Day, window).await?;
        let canonical = turso_chat::report_from(
            &conn,
            chat,
            StatsPeriod::Day,
            window,
            AggregateSnapshotSource::Canonical,
        )
        .await?;
        assert_eq!(
            legacy.summary.messages_with_reaction_count_update, legacy_count,
            "legacy snapshot event contract {chat} {start}..{end}"
        );
        assert_eq!(
            canonical.summary.messages_with_reaction_count_update, canonical_count,
            "canonical snapshot event contract {chat} {start}..{end}"
        );
        assert_eq!(
            legacy.summary.reaction_additions,
            canonical.summary.reaction_additions
        );
        assert_eq!(legacy.summary.messages, canonical.summary.messages);
    }
    conn.execute("COMMIT", ()).await?;
    drop(conn);
    drop(db);
    for (name, expected, _) in DENSE_PINS {
        ensure!(
            digest(&fs::read(source.join(name))?) == expected,
            "original fixture changed"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires exact generated dense native79 post-floor pair"]
async fn dense_import_canonical_rank_ties_after_reopen() -> anyhow::Result<()> {
    let (temp, source) = copy_dense_fixture()?;
    let path = temp.path().join("target.db");
    let path = path.to_str().context("fixture path")?;
    const CHAT: i64 = -1004242;
    const AT: &str = "2026-01-02 00:00:00+00:00";
    // Real imported rows: 101 and 201 have identical microsecond archive
    // times, 202 is newer, and 500 belongs to December. Their message IDs
    // deliberately do not sort in the same order as their archive times.
    // Only the disposable copy receives independent synthetic state facts;
    // no writer/owner or event replay is claimed here.
    {
        let db = Builder::new_local(path).build().await?;
        let mut conn = db.connect()?;
        let tx = conn
            .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
            .await?;
        let state = "INSERT INTO telegram_message_reaction_state
            (chat_id,message_id,actor_kind,actor_id,event_at,origin,bot_id,source_id,reactions,total_count)
            VALUES(?1,?2,?3,?4,?5,0,0,0,?6,?7)";
        let actor_payload = |count: usize| {
            serde_json::to_string(
                &["👍", "❤️", "🔥", "👏", "🎉", "😁"][..count]
                    .iter()
                    .map(|emoji| serde_json::json!({"type":"emoji","emoji":emoji}))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        for (mid, kind, actor, count) in [
            (500_i64, 0_i64, 0_i64, 10usize),
            (201, 0, 0, 10),
            (201, 1, 7002, 2),
            (202, 1, 7001, 6),
            (202, 2, -1007777, 4),
            (505, 0, 0, 99), // nonhuman author, must never enter either rank
        ] {
            let payload = if kind == 0 {
                "[]".to_owned()
            } else {
                actor_payload(count)
            };
            assert_eq!(
                tx.execute(
                    state,
                    turso::params![CHAT, mid, kind, actor, AT, payload, count as i64]
                )
                .await?,
                1
            );
        }
        tx.commit().await?;
    }

    for after_removal in [false, true] {
        if after_removal {
            let db = Builder::new_local(path).build().await?;
            let mut conn = db.connect()?;
            let tx = conn
                .transaction_with_behavior(turso::transaction::TransactionBehavior::Immediate)
                .await?;
            // One aggregate becomes zero despite a retained actor, and one
            // channel actor withdraws its state; the old compatibility source
            // is intentionally untouched. No new history event is asserted.
            assert_eq!(tx.execute("UPDATE telegram_message_reaction_state SET total_count=0 WHERE chat_id=?1 AND message_id=201 AND actor_kind=0 AND actor_id=0", (CHAT,)).await?, 1);
            assert_eq!(tx.execute("UPDATE telegram_message_reaction_state SET reactions='[]',total_count=0 WHERE chat_id=?1 AND message_id=202 AND actor_kind=2 AND actor_id=-1007777", (CHAT,)).await?, 1);
            tx.commit().await?;
        }
        let db = Builder::new_local(path).read_only(true).build().await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        // Rank oracle uses authored facts, not SQL returned by the reader.
        // Message comparator: total DESC, created_at DESC, message ID DESC.
        // Refresh comparator: maximum by author, then author ID ASC.
        type ExpectedRanks<'a> = (&'a [i64], &'a [(i32, i64)], &'a [(i64, i64, i64)]);
        let (authors, messages, expected_activity): ExpectedRanks<'_> = if after_removal {
            (
                &[7001, 7199, 7002],
                &[(101, 10), (500, 10), (202, 6)],
                &[
                    (7002, 5, 6),
                    (7001, 3, 10),
                    (7199, 1, 10),
                    (7101, 1, 0),
                    (7102, 1, 0),
                    (7103, 1, 0),
                ],
            )
        } else {
            (
                &[7001, 7002, 7199],
                &[(202, 10), (201, 10), (101, 10), (500, 10)],
                &[
                    (7002, 5, 10),
                    (7001, 3, 20),
                    (7199, 1, 10),
                    (7101, 1, 0),
                    (7102, 1, 0),
                    (7103, 1, 0),
                ],
            )
        };
        for limit in [0_i64, 1, 2, 3, 4, 20] {
            let (ids, rows) = top_reacted_pair_v2_fixture(&conn, CHAT, limit).await?;
            let k = usize::try_from(limit)?;
            assert_eq!(ids.as_slice(), &authors[..k.min(authors.len())]);
            assert_eq!(
                rows.iter()
                    .map(|r| (r.message_id, r.total_count))
                    .collect::<Vec<_>>()
                    .as_slice(),
                &messages[..k.min(messages.len())]
            );
            let old = top_reacted_current(&conn, CHAT, limit).await?;
            assert_eq!(
                old.iter()
                    .map(|r| (r.message_id, r.total_count))
                    .collect::<Vec<_>>()
                    .as_slice(),
                &[(101, 10)][..k.min(1)]
            );
        }
        let canonical = ReactionRankingSource::OrderedFixture;
        let grouped = ranked_alltime_grouped(&conn, CHAT, 20, false, canonical)
            .await?
            .context("table-backed grouped path must qualify")?;
        assert_eq!(
            grouped
                .into_iter()
                .map(|r| (r.user_id, r.messages, r.reactions_received))
                .collect::<Vec<_>>()
                .as_slice(),
            expected_activity
        );
        let ordinary = ranked_message_users_from(&conn, CHAT, 20, false, None, canonical).await?;
        assert_eq!(
            ordinary
                .into_iter()
                .map(|r| (r.user_id, r.messages, r.reactions_received))
                .collect::<Vec<_>>()
                .as_slice(),
            expected_activity
        );
        for &(user, _, expected) in expected_activity {
            assert_eq!(
                user_activity_from(&conn, CHAT, user, false, canonical)
                    .await?
                    .activity
                    .reactions_received,
                expected
            );
        }
        conn.execute("COMMIT", ()).await?;
    }
    for (name, expected, _) in DENSE_PINS {
        ensure!(
            digest(&fs::read(source.join(name))?) == expected,
            "original fixture changed"
        );
    }
    Ok(())
}
