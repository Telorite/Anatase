//! Test-only checkpoint exporter. No real bot polling or external provider.
use super::*;

#[test]
#[ignore = "requires independent corrective v3 receipt + disposable PG16 lexical fixture and new synthetic output directory"]
fn actual_synthetic_post_ack_reverse_checkpoint() {
    run_on_stack(run);
}

async fn run() {
    use crate::features::search_turso::readiness::{self, ShadowPin};
    let (source, activated, hashes, expected, plan, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    let before = [
        hash(&source),
        hash(&wal(&source)),
        hash(&activated),
        hash(&wal(&activated)),
    ];
    assert_eq!(before, hashes);
    let out = PathBuf::from(
        std::env::var("ANATASE_SYNTHETIC_REVERSE_CHECKPOINT")
            .expect("new synthetic output directory"),
    );
    // Never open or overwrite an existing DB, even for test input.
    std::fs::create_dir(&out).expect("new synthetic output directory required");
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("activated.db");
    copy_pair(&activated, &copy);
    let baseline = out.join("before.db");
    let post = out.join("after.db");
    {
        let db = database(&copy).await;
        let c = db.connect().unwrap();
        create_projection(&c, &baseline, plan, &expected).await;
        create_projection(&c, &post, plan, &expected).await;
    }
    let before_db = database(&baseline).await;
    let native = database(&post).await;
    {
        let a = before_db.connect().unwrap();
        let b = native.connect().unwrap();
        for table in plan.tables() {
            assert_eq!(
                row_bag(&a, table).await,
                row_bag(&b, table).await,
                "baseline mismatch: {table}"
            );
        }
    }
    let proof = AuditedProjectionProof {
        native: native.clone(),
        plan,
        origin_snapshot: origin.snapshot.clone(),
        capture_seq: 0,
        scope: CHAT,
        receipt_sha256: origin.receipt_sha.clone(),
    };
    proof.validate_initial().await.unwrap();
    // Existing profile gate validates the disposable loopback PG16 URL.
    // Bind exact sub-microsecond DateTime values through real SQLx/PG to
    // verify the inbox's new clock policy at the rounding boundary.
    let profile = revision_writer::profile().await.unwrap();
    let pool = sqlx::PgPool::connect(&std::env::var("ANATASE_TEST_SHADOW_PG_URL").unwrap())
        .await
        .unwrap();
    for raw in [
        "2026-01-01T00:00:00.000000999Z",
        "2026-01-01T00:00:00.123456789Z",
        "2026-01-01T00:00:00.999999999Z",
        "2026-01-01T00:00:01.000000001Z",
    ] {
        let instant = chrono::DateTime::parse_from_rfc3339(raw)
            .unwrap()
            .with_timezone(&chrono::Utc);
        let pg_instant: chrono::DateTime<chrono::Utc> =
            sqlx::query_scalar("SELECT $1::timestamptz")
                .bind(instant)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            crate::db::turso_time::canonical_pg_timestamp(instant).unwrap(),
            crate::db::turso_time::canonical_timestamp(pg_instant)
        );
    }
    pool.close().await;
    let pin = ShadowPin {
        instance_id: "synthetic-reverse-recovery".into(),
        scope_chat_id: CHAT,
        snapshot_id: origin.snapshot.clone(),
        capture_seq: 0,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(profile),
    };
    let gens = dir.path().join("generations");
    std::fs::create_dir(&gens).unwrap();
    let (publisher, gate) = readiness::activate_verified_composed_projection(
        proof,
        pin,
        &gens,
        &dir.path().join("ready.json"),
    )
    .await
    .unwrap();
    publisher.refresh().await.unwrap();
    let reader = publisher.open_revision_current().await.unwrap();
    // Actual local ASR and Telegram mock: two confirmed jobs and a new
    // document accepted by mock Telegram whose local receipt is unknown.
    let state = crate::features::voice::pipeline::exercise_composed_voice_for_reverse(
        personal_config(),
        &reader,
        CHAT,
        BOT_ID,
    )
    .await;
    // Accepted edit on an ordinary message, through the actual dispatcher.
    let local = Local::start_for(CHAT).await;
    let id = 999971;
    let original = message(id, PERSONAL_A, "fixture before edit");
    dispatch_to(&state, &local, original.clone()).await.unwrap();
    let mut edited = original["message"].clone();
    edited["text"] = json!("fixture after edit");
    edited["edit_date"] = json!(1767225601);
    let event = json!({"update_id":id+1,"edited_message":edited});
    dispatch_to(&state, &local, event.clone()).await.unwrap();
    dispatch_to(&state, &local, event).await.unwrap();
    let updates: Vec<i64> = (998901..=998906).chain([id, id + 1]).collect();
    let c = native.connect().unwrap();
    for update in &updates {
        assert_eq!(count(&c,"SELECT count(*) FROM telegram_update_inbox WHERE bot_id=? AND update_id=? AND status=\x27done\x27 AND processed_at IS NOT NULL",(BOT_ID,*update)).await,1);
    }
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=? AND text=\x27fixture after edit\x27",(CHAT,id)).await,1);
    assert_eq!(
        count(
            &c,
            "SELECT count(*) FROM telegram_message_edits WHERE chat_id=? AND message_id=?",
            (CHAT, id)
        )
        .await,
        1
    );
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id=998903 AND status=\x27sent\x27 AND full_text_delivery_state=\x27confirmed\x27 AND full_text_message_id>0 AND full_text_file_id IS NOT NULL",(CHAT,)).await,1);
    assert_eq!(count(&c,"SELECT count(*) FROM voice_transcription_jobs WHERE chat_id=? AND message_id=998905 AND status=\x27delivery_unknown\x27 AND full_text_delivery_state=\x27unknown\x27 AND full_text_message_id IS NULL AND full_text_file_id IS NULL",(CHAT,)).await,1);
    // The app-originated archive write is the real document receipt row.
    assert_eq!(count(&c,"SELECT count(*) FROM telegram_messages m JOIN voice_transcription_jobs j ON j.chat_id=m.chat_id AND j.full_text_message_id=m.message_id WHERE j.chat_id=? AND j.message_id=998903 AND m.user_id=? AND m.has_document=1",(CHAT,BOT_ID)).await,1);
    assert!(sequence_floor(&c, "telegram_messages").await > plan.archive.message);
    assert!(sequence_floor(&c, "voice_transcription_jobs").await > plan.voice_queue_floor.unwrap());
    gate.require_live_owner_snapshot(&c).await.unwrap();
    // Freeze the test owner before handing the DB files to the recovery test.
    drop(c);
    drop(state);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(native);
    drop(before_db);
    // This is a MODELLED server-side acknowledge boundary, based on actual
    // done rows above. No real getUpdates ack or external effect is replayed.
    std::fs::write(
        out.join("checkpoint.json"),
        serde_json::to_vec_pretty(&json!({
            "format":"anatase-synthetic-post-ack-v1", "snapshot_id":origin.snapshot,
            "receipt_sha256":origin.receipt_sha, "scope":CHAT,"bot_id":BOT_ID,
            "done_update_ids":updates,"modelled_next_offset":id+2,
            "tables":plan.tables(), "source_fixture_hashes":before
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated))
        ],
        before
    );
}
