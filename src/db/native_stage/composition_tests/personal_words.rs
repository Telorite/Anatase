//! Exact independent corrective v3 fixture; no production DB or provider calls.
use super::*;
use crate::{
    db::{
        personal_words::{self, Activation},
        telegram::TursoArchiveRepository,
    },
    features::{
        lexical_profile::{PgLexicalObservation, PgLexicalProfile},
        stats::{repo::TELEGRAM_SERVICE_USER_ID, turso_word::visit_message_words},
    },
};
use turso::transaction::TransactionBehavior;
const AUTHOR: i64 = 998801;
const MSG: i32 = 998802;
const PARENT: i32 = 998810;
const POLL_ID: &str = "personal-word-poll-fixture";
fn profile() -> PgLexicalProfile {
    PgLexicalProfile::verify(PgLexicalObservation {
        server_version_num: 160014,
        server_encoding: "UTF8",
        provider: "c",
        collate: "en_US.utf8",
        ctype: "en_US.utf8",
        collation_version: Some("2.36"),
        actual_collation_version: Some("2.36"),
        libc: "glibc 2.36-9+deb12u13",
        fingerprint: PgLexicalProfile::fingerprint(),
    })
    .unwrap()
}
fn message(text: &str, edit: Option<i64>) -> teloxide::types::Message {
    let mut m = json!({"message_id":MSG,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":AUTHOR,"is_bot":false,"first_name":"fixture"},"text":text});
    if let Some(edit) = edit {
        m["edit_date"] = json!(edit);
    }
    serde_json::from_value(m).unwrap()
}
fn poll_wire(question: &str) -> Json {
    json!({"id":POLL_ID,"question":question,"type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"allows_revoting":true,"total_voter_count":0,"options":[{"persistent_id":"orig0","text":"Ноль","voter_count":0},{"persistent_id":"orig1","text":"Первый","voter_count":0}]})
}
fn poll_parent() -> teloxide::types::Message {
    serde_json::from_value(json!({"message_id":PARENT,"date":1767225600,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture"},"poll":poll_wire("Старый вопрос")})).unwrap()
}
fn option() -> teloxide::types::Message {
    serde_json::from_value(json!({"message_id":PARENT+1,"date":1767225601,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":AUTHOR,"is_bot":false,"first_name":"fixture"},"poll_option_added":{"poll_message":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":PARENT,"date":0},"option_persistent_id":"new","option_text":"Новый вариант"}})).unwrap()
}
async fn owner(
    db: turso::Database,
    plan: NativeProjectionPlan,
    activation: Activation,
) -> anyhow::Result<TursoArchiveRepository> {
    TursoArchiveRepository::from_database_with_personal_words(
        db,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.unwrap(),
        plan.gemma_generation_floor.unwrap(),
        activation,
    )
    .await
}
async fn epochs(conn: &Connection) -> (i64, i64) {
    let mut rows = conn
        .query(
            "SELECT source_epoch,applied_epoch FROM native_personal_word_state",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let result = (row.get(0).unwrap(), row.get(1).unwrap());
    assert!(rows.next().await.unwrap().is_none());
    result
}
async fn poll_text_at(conn: &Connection, id: i32) -> (String, Option<i64>) {
    let mut rows = conn
        .query(
            "SELECT text,poll_update_id FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (CHAT, i64::from(id)),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    (row.get(0).unwrap(), row.get(1).unwrap())
}
pub(super) async fn parity(conn: &Connection) {
    // Independent historical scan, no projection delta or stored aggregates
    // used as oracle; unfiltered bot fact population by design.
    let mut rows=conn.query("SELECT user_id,text FROM telegram_messages WHERE chat_id=?1 AND user_id IS NOT NULL AND source_channel_id IS NULL AND user_id<>?2 AND text IS NOT NULL",(CHAT,TELEGRAM_SERVICE_USER_ID)).await.unwrap();
    let mut expected = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        let u = row.get::<i64>(0).unwrap();
        let text = row.get::<String>(1).unwrap();
        visit_message_words(&text, profile(), |word| {
            if word.chars().count() >= 3 && !word.bytes().all(|b| b.is_ascii_digit()) {
                *expected.entry((u, word.to_owned())).or_insert(0i64) += 1;
            }
            Ok(())
        })
        .unwrap();
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT chat_id,user_id,word,occurrences FROM native_personal_word_counts",
            (),
        )
        .await
        .unwrap();
    let mut actual = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        assert_eq!(row.get::<i64>(0).unwrap(), CHAT);
        assert!(
            actual
                .insert(
                    (row.get::<i64>(1).unwrap(), row.get::<String>(2).unwrap()),
                    row.get::<i64>(3).unwrap()
                )
                .is_none()
        );
    }
    assert_eq!(actual, expected);
    if count(
        conn,
        "SELECT count(*) FROM sqlite_schema WHERE name='native_personal_activity_days'",
        (),
    )
    .await
        == 1
    {
        activity_parity(conn).await;
    }
}

async fn activity_parity(conn: &Connection) {
    // Independent raw historical row scan; don't use the delta projector
    // or the activity-day reader to produce its expected values.
    use chrono::Datelike;
    let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow").unwrap();
    let mut rows=conn.query("SELECT user_id,created_at,reply_to_message_id IS NOT NULL,coalesce(has_links,0),coalesce(has_photo OR has_video OR has_document OR has_audio OR has_voice OR has_sticker OR has_animation,0),coalesce(has_voice,0) FROM telegram_messages WHERE chat_id=?1 AND user_id IS NOT NULL AND source_channel_id IS NULL AND user_id<>?2",(CHAT,TELEGRAM_SERVICE_USER_ID)).await.unwrap();
    let mut expected = BTreeMap::<(i64, i64), [i64; 5]>::new();
    while let Some(row) = rows.next().await.unwrap() {
        let stamp =
            crate::features::stats::turso::timestamp(&row.get::<String>(1).unwrap()).unwrap();
        let day = i64::from(
            crate::features::stats::turso::editorial_day(&zone, stamp)
                .unwrap()
                .num_days_from_ce(),
        );
        let metrics = expected.entry((row.get(0).unwrap(), day)).or_default();
        metrics[0] += 1;
        for (i, metric) in metrics.iter_mut().enumerate().take(5).skip(1) {
            *metric += row.get::<i64>(i + 1).unwrap();
        }
    }
    drop(rows);
    let mut actual = BTreeMap::new();
    let mut rows=conn.query("SELECT chat_id,user_id,editorial_day,messages,replies,links,media,voices FROM native_personal_activity_days",()).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        assert_eq!(row.get::<i64>(0).unwrap(), CHAT);
        assert!(
            actual
                .insert(
                    (row.get(1).unwrap(), row.get(2).unwrap()),
                    [
                        row.get(3).unwrap(),
                        row.get(4).unwrap(),
                        row.get(5).unwrap(),
                        row.get(6).unwrap(),
                        row.get(7).unwrap()
                    ]
                )
                .is_none()
        );
    }
    assert_eq!(actual, expected);
}

/// Same actual poll leaves on the composed archive, not alternate SQL paths.
pub(super) async fn verify_composed_poll(
    repo: &TursoArchiveRepository,
    conn: &Connection,
    activation: &Activation,
) -> anyhow::Result<()> {
    let cfg = config();
    let before = activation.validate(conn).await?;
    let mut plain = serde_json::to_value(poll_parent())?;
    plain["message_id"] = json!(PARENT + 2);
    plain["poll"]["id"] = json!("personal-word-plain-poll");
    plain["poll"]["question"] = json!("Чистый вопрос");
    let plain = serde_json::from_value::<teloxide::types::Message>(plain)?;
    repo.persist_incoming(&plain, &cfg, Some(998808)).await?;
    assert_eq!(
        poll_text_at(conn, PARENT + 2).await,
        ("Чистый вопрос\nНоль\nПервый".into(), None)
    );
    assert_eq!(epochs(conn).await, (before + 2, before + 2));
    parity(conn).await;
    let snapshot: teloxide::types::Update =
        serde_json::from_value(json!({"update_id":998810,"poll":poll_wire("Новый вопрос")}))?;
    repo.apply_poll_update(&snapshot, BOT_ID, &cfg).await?;
    repo.persist_incoming(&option(), &cfg, Some(998812)).await?;
    repo.persist_incoming(&poll_parent(), &cfg, Some(998809))
        .await?;
    let (text, seq) = poll_text_at(conn, PARENT).await;
    assert_eq!(seq, Some(998810));
    assert!(text.contains("Новый вопрос") && text.contains("Новый вариант"));
    assert!(activation.validate(conn).await? > before + 2);
    parity(conn).await;
    Ok(())
}
#[test]
#[ignore = "actual independently audited corrective v3 receipt + isolated copied native archive personal aggregate"]
fn actual_native_personal_words_append_edit_poll_delete_reopen() {
    run_on_stack(run);
}
async fn run() {
    run_mode(false).await;
}

#[test]
#[ignore = "actual corrective v3 receipt + isolated V2 native personal activity lifecycle"]
fn actual_native_personal_activity_append_edit_poll_delete_reopen() {
    run_on_stack(run_activity);
}
async fn run_activity() {
    run_mode(true).await;
}

async fn exercise_activity_changes(db: &turso::Database, activation: &Activation) {
    let mut conn = db.connect().unwrap();
    let mut epoch = activation.validate(&conn).await.unwrap();
    // Same exact source delta hook as all actual archive paths. Explicit
    // timestamp/key/flag edits exercise future migration/repair leaves.
    for assignments in [
        "created_at='2013-01-01 00:59:59+00:00'",
        "created_at='2013-01-01 01:00:00+00:00'",
        "created_at='2026-03-10 01:59:59.999999+00:00'",
        "created_at='2026-03-10 02:00:00+00:00'",
        "reply_to_message_id=101",
        "reply_to_message_id=102",
        "has_photo=1,has_voice=1,has_links=1",
        "has_photo=0",
        "user_id=998899",
        "user_id=998801",
        "source_channel_id=-99",
        "source_channel_id=NULL",
    ] {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let before = personal_words::before(&tx, Some(activation), CHAT, MSG)
            .await
            .unwrap();
        tx.execute(
            &format!(
                "UPDATE telegram_messages SET {assignments} WHERE chat_id=?1 AND message_id=?2"
            ),
            (CHAT, i64::from(MSG)),
        )
        .await
        .unwrap();
        personal_words::after(&tx, before).await.unwrap();
        epoch += 1;
        assert_eq!(epochs(&tx).await, (epoch, epoch));
        parity(&tx).await;
        tx.commit().await.unwrap();
    }
    // A raw identical UPDATE must not invalidate either projection.
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let before = personal_words::before(&tx, Some(activation), CHAT, MSG)
        .await
        .unwrap();
    tx.execute(
        "UPDATE telegram_messages SET has_links=has_links WHERE chat_id=?1 AND message_id=?2",
        (CHAT, i64::from(MSG)),
    )
    .await
    .unwrap();
    personal_words::after(&tx, before).await.unwrap();
    assert_eq!(epochs(&tx).await, (epoch, epoch));
    tx.commit().await.unwrap();

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let (visible, days) = activation
        .activity_totals(&tx, AUTHOR)
        .await
        .unwrap()
        .unwrap();
    assert!(visible.messages > 0 && days > 0);
    tx.execute(
        "UPDATE telegram_user_profiles SET is_bot=1 WHERE telegram_user_id=?1",
        (AUTHOR,),
    )
    .await
    .unwrap();
    let (hidden, days) = activation
        .activity_totals(&tx, AUTHOR)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((hidden.messages, days), (0, 0));
    tx.execute(
        "UPDATE telegram_user_profiles SET is_bot=0 WHERE telegram_user_id=?1",
        (AUTHOR,),
    )
    .await
    .unwrap();
    assert_eq!(
        activation
            .activity_totals(&tx, AUTHOR)
            .await
            .unwrap()
            .unwrap()
            .0,
        visible
    );
    assert_eq!(epochs(&tx).await, (epoch, epoch));
    tx.rollback().await.unwrap();

    // Missed raw activity leaf must fail final epoch fence, and malformed
    // source values must fail before applying any partial projection.
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    tx.execute(
        "UPDATE telegram_messages SET has_voice=1-has_voice WHERE chat_id=?1 AND message_id=?2",
        (CHAT, i64::from(MSG)),
    )
    .await
    .unwrap();
    assert_eq!(epochs(&tx).await, (epoch + 1, epoch));
    assert!(
        personal_words::ensure_current(&tx, Some(activation))
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    for assignments in ["created_at='not a timestamp'", "has_links=2"] {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let before = personal_words::before(&tx, Some(activation), CHAT, MSG)
            .await
            .unwrap();
        tx.execute(
            &format!(
                "UPDATE telegram_messages SET {assignments} WHERE chat_id=?1 AND message_id=?2"
            ),
            (CHAT, i64::from(MSG)),
        )
        .await
        .unwrap();
        assert!(personal_words::after(&tx, before).await.is_err());
        tx.rollback().await.unwrap();
    }
    assert!(conn.execute("UPDATE native_personal_activity_days SET messages=messages+1 WHERE chat_id=?1 AND user_id=?2",(CHAT,AUTHOR)).await.is_err());

    // Deliberate inconsistent pending delta, verify checked overflow and
    // underflow don't falsely advance applied epoch.
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let before = personal_words::before(&tx, Some(activation), CHAT, MSG)
        .await
        .unwrap();
    tx.execute(
        "DELETE FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
        (CHAT, i64::from(MSG)),
    )
    .await
    .unwrap();
    tx.execute(
        "DELETE FROM native_personal_activity_days WHERE chat_id=?1 AND user_id=?2",
        (CHAT, AUTHOR),
    )
    .await
    .unwrap();
    assert!(personal_words::after(&tx, before).await.is_err());
    tx.rollback().await.unwrap();

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await
        .unwrap();
    let extra = MSG + 50;
    let before = personal_words::before(&tx, Some(activation), CHAT, extra)
        .await
        .unwrap();
    tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) SELECT chat_id,?1,user_id,0,'new activity','{}',0,0,0,0,0,0,0,0,0,created_at,updated_at,0 FROM telegram_messages WHERE chat_id=?2 AND message_id=?3",(i64::from(extra),CHAT,i64::from(MSG))).await.unwrap();
    tx.execute(
        "UPDATE native_personal_activity_days SET messages=?1 WHERE chat_id=?2 AND user_id=?3",
        (i64::MAX, CHAT, AUTHOR),
    )
    .await
    .unwrap();
    assert!(personal_words::after(&tx, before).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(activation.validate(&conn).await.unwrap(), epoch);
    parity(&conn).await;
}

async fn run_mode(activity_days: bool) {
    let (source, activated, hashes, expected, plan, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
    let dir = tempfile::tempdir().unwrap();
    let copied = dir.path().join("activated.db");
    let projected = dir.path().join("personal.db");
    copy_pair(&activated, &copied);
    {
        let db = database(&copied).await;
        let c = db.connect().unwrap();
        create_projection(&c, &projected, plan, &expected).await;
    }
    let activation = if activity_days {
        Activation::new_user_reports_with_activity(plan, CHAT, profile(), &origin.receipt_sha)
            .await
            .unwrap()
    } else {
        Activation::new(plan, CHAT, profile(), &origin.receipt_sha)
            .await
            .unwrap()
    };
    let digest;
    {
        let db = database(&projected).await;
        let mut c = db.connect().unwrap();
        plan.validate_relations(&c).await.unwrap();
        digest = activation.install(&mut c).await.unwrap();
        assert_eq!(digest.len(), 64);
        assert_eq!(activation.validate(&c).await.unwrap(), 0);
        parity(&c).await;
        assert!(plan.validate_relations(&c).await.is_err());
        assert!(activation.install(&mut c).await.is_err());
        if activity_days {
            assert!(
                Activation::new_user_reports(plan, CHAT, profile(), &origin.receipt_sha)
                    .await
                    .unwrap()
                    .validate(&c)
                    .await
                    .is_err()
            );
            assert!(
                Activation::new_user_reports_with_activity(
                    plan,
                    CHAT,
                    profile(),
                    &origin.receipt_sha
                )
                .await
                .unwrap()
                .validate(&c)
                .await
                .is_ok()
            );
        }
        assert_eq!(activation.validate(&c).await.unwrap(), 0);
        assert!(
            Activation::new(plan, CHAT, profile(), &"a".repeat(64))
                .await
                .unwrap()
                .validate(&c)
                .await
                .is_err()
        );
    }
    let cfg = config();
    {
        let db = database(&projected).await;
        // Old owner refuses this exact additive trigger program.
        assert!(
            TursoArchiveRepository::from_database_with_gemma2_worker(
                db.clone(),
                CHAT,
                plan.archive.message,
                plan.archive.edit,
                plan.qr_revision_floor.unwrap(),
                plan.gemma_generation_floor.unwrap()
            )
            .await
            .is_err()
        );
        let repo = owner(db.clone(), plan, activation.clone()).await.unwrap();
        let c = db.connect().unwrap();
        let original = message("ЁЖИК ёжик alpha https://example.test/hidden 123", None);
        assert!(
            repo.persist_incoming(&original, &cfg, Some(998801))
                .await
                .unwrap()
                .inserted
        );
        let epoch = activation.validate(&c).await.unwrap();
        assert_eq!(epoch, 1);
        parity(&c).await;
        {
            let mut reader = db.connect().unwrap();
            let read = reader
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .await
                .unwrap();
            assert_eq!(
                activation
                    .qualified_top_words(&read, AUTHOR, &[], 1)
                    .await
                    .unwrap(),
                vec![("ёжик".into(), 2)]
            );
            assert_eq!(
                activation
                    .qualified_top_words(&read, AUTHOR, &["ёжик"], 1)
                    .await
                    .unwrap(),
                vec![("alpha".into(), 1)]
            );
            read.commit().await.unwrap();
        }

        repo.persist_incoming(&original, &cfg, Some(998801))
            .await
            .unwrap();
        assert_eq!(activation.validate(&c).await.unwrap(), epoch);
        let edit = message("alpha beta Бета", Some(1767225700));
        assert!(
            repo.persist_incoming(&edit, &cfg, Some(998802))
                .await
                .unwrap()
                .applied
        );
        assert_eq!(activation.validate(&c).await.unwrap(), epoch + 1);
        parity(&c).await;
        {
            let mut reader = db.connect().unwrap();
            let read = reader
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .await
                .unwrap();
            let err = activation
                .qualified_top_words(&read, AUTHOR, &[], 1)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("locale tie comparator"));
            // Removing one tied token still leaves another; selecting an
            // arbitrary first item from this equal-count group is forbidden.
            assert!(
                activation
                    .qualified_top_words(&read, AUTHOR, &["alpha"], 1)
                    .await
                    .is_err()
            );
            use crate::features::stats::types::PersonalWordOrder::StableUtf8V1;
            let expected = [("alpha".into(), 1), ("beta".into(), 1), ("бета".into(), 1)];
            for k in 0..=4 {
                assert_eq!(
                    activation
                        .ranked_top_words(&read, AUTHOR, &[], k, StableUtf8V1)
                        .await
                        .unwrap(),
                    expected[..k.min(expected.len())]
                );
            }
            assert_eq!(
                activation
                    .ranked_top_words(&read, AUTHOR, &["alpha"], 1, StableUtf8V1)
                    .await
                    .unwrap(),
                vec![("beta".into(), 1)]
            );
            read.commit().await.unwrap();
        }

        repo.persist_incoming(&message("stale", Some(1767225650)), &cfg, Some(998803))
            .await
            .unwrap();
        assert_eq!(activation.validate(&c).await.unwrap(), epoch + 1);
        // A parent with no pending events reaches set_parent_projection's
        // separate text-producing leaf. Explicitly observe both epoch sides.
        let mut plain = serde_json::to_value(poll_parent()).unwrap();
        plain["message_id"] = json!(PARENT + 2);
        plain["poll"]["id"] = json!("personal-word-plain-poll");
        plain["poll"]["question"] = json!("Чистый вопрос");
        let plain = serde_json::from_value::<teloxide::types::Message>(plain).unwrap();
        let before = activation.validate(&c).await.unwrap();
        repo.persist_incoming(&plain, &cfg, Some(998808))
            .await
            .unwrap();
        assert_eq!(
            poll_text_at(&c, PARENT + 2).await,
            ("Чистый вопрос\nНоль\nПервый".into(), None)
        );
        assert_eq!(epochs(&c).await, (before + 2, before + 2));
        parity(&c).await;
        // Poll text can be changed twice within the same archive transaction:
        // standalone pending snapshot replay and option overlay direct leaves.
        let snapshot: teloxide::types::Update =
            serde_json::from_value(json!({"update_id":998810,"poll":poll_wire("Новый вопрос")}))
                .unwrap();
        repo.apply_poll_update(&snapshot, BOT_ID, &cfg)
            .await
            .unwrap();
        repo.persist_incoming(&option(), &cfg, Some(998812))
            .await
            .unwrap();
        repo.persist_incoming(&poll_parent(), &cfg, Some(998809))
            .await
            .unwrap();
        let (text, seq) = poll_text_at(&c, PARENT).await;
        assert_eq!(seq, Some(998810));
        assert!(
            text.contains("Новый вопрос") && text.contains("Новый вариант"),
            "pending replay must actually mutate both poll text leaves: {text}"
        );
        let (source, applied) = epochs(&c).await;
        assert_eq!(source, applied);
        parity(&c).await;
        let e = activation.validate(&c).await.unwrap();
        let next: teloxide::types::Update =
            serde_json::from_value(json!({"update_id":998813,"poll":poll_wire("Третий вопрос")}))
                .unwrap();
        repo.apply_poll_update(&next, BOT_ID, &cfg).await.unwrap();
        assert_eq!(
            poll_text_at(&c, PARENT).await,
            ("Третий вопрос\nНоль\nПервый".into(), Some(998813))
        );
        parity(&c).await;
        assert!(activation.validate(&c).await.unwrap() > e);
        if activity_days {
            exercise_activity_changes(&db, &activation).await;
        }
    }
    {
        let db = database(&projected).await;
        let mut c = db.connect().unwrap();
        c.execute("PRAGMA foreign_keys=ON", ()).await.unwrap();
        let repo = owner(db.clone(), plan, activation.clone()).await.unwrap();
        let epoch = activation.validate(&c).await.unwrap();
        // Simulate a future text leaf without its before/after hook. The
        // same final fence used by qualified writers sees source!=applied;
        // rollback leaves both epochs and the authoritative text untouched.
        {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            tx.execute("UPDATE telegram_messages SET text='missed writer leaf' WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MSG))).await.unwrap();
            assert_eq!(epochs(&tx).await, (epoch + 1, epoch));
            assert!(
                personal_words::ensure_current(&tx, Some(&activation))
                    .await
                    .is_err()
            );
            tx.rollback().await.unwrap();
            assert_eq!(epochs(&c).await, (epoch, epoch));
            parity(&c).await;
        }
        // State corruption/reset is itself refused, not "repaired" into a
        // clean-looking but unverifiable aggregate generation.
        for sql in [
            "UPDATE native_personal_word_state SET binding='bad'",
            "UPDATE native_personal_word_state SET applied_epoch=source_epoch+1",
            "DELETE FROM native_personal_word_state",
        ] {
            assert!(c.execute(sql, ()).await.is_err());
            assert_eq!(epochs(&c).await, (epoch, epoch));
            assert_eq!(activation.validate(&c).await.unwrap(), epoch);
        }
        // A foreign-scope source row and its lexical edit do not change
        // this activation; moving it into scope must invalidate it.
        {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            tx.execute("INSERT INTO telegram_messages(chat_id,message_id,user_id,is_automatic_forward,text,raw_json,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation,has_links,is_forwarded,created_at,updated_at,edit_count) SELECT ?1,?2,user_id,0,'foreign text','{}',0,0,0,0,0,0,0,0,0,created_at,updated_at,0 FROM telegram_messages WHERE chat_id=?3 AND message_id=?4",(CHAT-1,999999_i64,CHAT,i64::from(MSG))).await.unwrap();
            tx.execute("UPDATE telegram_messages SET text='foreign edit' WHERE chat_id=?1 AND message_id=999999",(CHAT-1,)).await.unwrap();
            assert_eq!(activation.validate(&tx).await.unwrap(), epoch);
            parity(&tx).await;
            tx.execute(
                "UPDATE telegram_messages SET chat_id=?1 WHERE chat_id=?2 AND message_id=999999",
                (CHAT, CHAT - 1),
            )
            .await
            .unwrap();
            assert!(activation.validate(&tx).await.is_err());
            tx.rollback().await.unwrap();
            assert_eq!(activation.validate(&c).await.unwrap(), epoch);
        }
        // A raw count write in a clean epoch cannot create false parity.
        assert!(c.execute("UPDATE native_personal_word_counts SET occurrences=occurrences+1 WHERE chat_id=?1 AND user_id=?2",(CHAT,AUTHOR)).await.is_err());
        assert_eq!(activation.validate(&c).await.unwrap(), epoch);
        // Deliberate inconsistent pending delta in disposable transactions:
        // underflow and overflow fail instead of adopting partial source.
        for overflow in [false, true] {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            assert!(
                personal_words::before(&tx, Some(&activation), CHAT - 1, MSG)
                    .await
                    .is_err()
            );
            let change = personal_words::before(&tx, Some(&activation), CHAT, MSG)
                .await
                .unwrap();
            tx.execute(
                "UPDATE telegram_messages SET text=?1 WHERE chat_id=?2 AND message_id=?3",
                (
                    if overflow {
                        "alpha alpha beta Бета"
                    } else {
                        "beta Бета"
                    },
                    CHAT,
                    i64::from(MSG),
                ),
            )
            .await
            .unwrap();
            if overflow {
                tx.execute("UPDATE native_personal_word_counts SET occurrences=?1 WHERE chat_id=?2 AND user_id=?3 AND word='alpha'",(i64::MAX,CHAT,AUTHOR)).await.unwrap();
            } else {
                tx.execute("DELETE FROM native_personal_word_counts WHERE chat_id=?1 AND user_id=?2 AND word='alpha'",(CHAT,AUTHOR)).await.unwrap();
            }
            assert!(personal_words::after(&tx, change).await.is_err());
            tx.rollback().await.unwrap();
            assert_eq!(activation.validate(&c).await.unwrap(), epoch);
            parity(&c).await;
        }
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let initial = activation.counts(&tx, AUTHOR).await.unwrap();
        assert!(initial.contains_key("alpha"));
        tx.execute(
            "UPDATE telegram_user_profiles SET is_bot=1 WHERE telegram_user_id=?1",
            (AUTHOR,),
        )
        .await
        .unwrap();
        assert!(activation.counts(&tx, AUTHOR).await.unwrap().is_empty());
        tx.execute(
            "UPDATE telegram_user_profiles SET is_bot=0 WHERE telegram_user_id=?1",
            (AUTHOR,),
        )
        .await
        .unwrap();
        assert_eq!(activation.counts(&tx, AUTHOR).await.unwrap(), initial);
        tx.execute("UPDATE telegram_messages SET deleted_by_bot_at=updated_at WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MSG))).await.unwrap();
        assert_eq!(activation.validate(&tx).await.unwrap(), epoch);
        let change = personal_words::before(&tx, Some(&activation), CHAT, MSG)
            .await
            .unwrap();
        tx.execute(
            "DELETE FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (CHAT, i64::from(MSG)),
        )
        .await
        .unwrap();
        personal_words::after(&tx, change).await.unwrap();
        parity(&tx).await;
        tx.rollback().await.unwrap();
        assert_eq!(activation.validate(&c).await.unwrap(), epoch);
        parity(&c).await;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        let change = personal_words::before(&tx, Some(&activation), CHAT, MSG)
            .await
            .unwrap();
        tx.execute(
            "DELETE FROM telegram_messages WHERE chat_id=?1 AND message_id=?2",
            (CHAT, i64::from(MSG)),
        )
        .await
        .unwrap();
        personal_words::after(&tx, change).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(activation.validate(&c).await.unwrap(), epoch + 1);
        parity(&c).await;
        // A drop/restore of the identical trigger program cannot hide a
        // lexical write that occurred while the trigger was absent.
        {
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await
                .unwrap();
            let mut rows = tx
                .query(
                    "SELECT sql FROM sqlite_schema WHERE name='native_personal_word_source_update'",
                    (),
                )
                .await
                .unwrap();
            let original = rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap();
            drop(rows);
            tx.execute("DROP TRIGGER native_personal_word_source_update", ())
                .await
                .unwrap();
            tx.execute("UPDATE telegram_messages SET text='hidden bypass' WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(PARENT))).await.unwrap();
            tx.execute(&original, ()).await.unwrap();
            assert!(activation.validate(&tx).await.is_err());
            tx.rollback().await.unwrap();
            assert_eq!(activation.validate(&c).await.unwrap(), epoch + 1);
            parity(&c).await;
        }
        // A raw source bypass must not allow stale reads or later adoption.
        c.execute(
            "UPDATE telegram_messages SET text='raw bypass' WHERE chat_id=?1 AND message_id=?2",
            (CHAT, i64::from(PARENT)),
        )
        .await
        .unwrap();
        assert!(activation.validate(&c).await.is_err());
        assert!(
            repo.persist_incoming(&message("new write", None), &cfg, Some(998820))
                .await
                .is_err()
        );
        assert!(owner(db.clone(), plan, activation.clone()).await.is_err());
    }
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        hashes
    );
}
