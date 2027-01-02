//! Exact corrective21 witness, using real archive/Gemma/voice methods on
//! the one audited selected handle. No external ASR, embedding or Telegram.
use super::*;
use crate::{
    db::telegram::TursoArchiveRepository,
    features::{
        chat_read_api::types::{MessageMatch, MessageSearchRequest, MessageSort},
        jobs::claim::CasResult,
        search_turso::readiness::{self, NativeSearchPublisher, PgSearchLexicalPin, ShadowPin},
        voice::{
            cleanup::CleanupResult,
            repo::{VoiceJobPhase, VoiceJobRepository, embedded::TursoVoiceRepository},
            types::{AsrTranscript, CleanTranscript, TranscriptRenderMode, VoiceMedia},
        },
    },
};
use anyhow::{Context, ensure};

const ACTOR: i64 = 900000001;
const MESSAGE: i32 = 850001;
fn message(id: i32, edit: Option<i64>, name: &str, body: Option<&str>) -> Message {
    message_for_actor(ACTOR, id, edit, name, body)
}
#[cfg_attr(not(feature = "public-mcp"), allow(dead_code))]
fn message_for_actor(
    actor: i64,
    id: i32,
    edit: Option<i64>,
    name: &str,
    body: Option<&str>,
) -> Message {
    let mut wire = json!({"message_id":id,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":actor,"is_bot":false,"first_name":"Revision Fixture","username":name}});
    if let Some(ts) = edit {
        wire["edit_date"] = json!(ts);
    }
    if let Some(text) = body {
        wire["text"] = json!(text);
    } else {
        wire["voice"] = json!({"file_id":"synthetic-revision-voice","file_unique_id":"synthetic-voice-unique","duration":4,"mime_type":"audio/ogg"});
    }
    serde_json::from_value(wire).unwrap()
}
pub(super) fn request(query: &str) -> MessageSearchRequest {
    MessageSearchRequest {
        query: query.into(),
        user_id: Some(ACTOR),
        date_from: None,
        date_to: None,
        reply_to_message_id: None,
        is_automatic_forward: None,
        is_forwarded: None,
        has_reply: None,
        has_links: None,
        has_media: None,
        has_photo: None,
        has_video: None,
        has_document: None,
        has_audio: None,
        has_voice: None,
        has_sticker: None,
        has_animation: None,
        has_video_note: None,
        has_live_photo: None,
        match_mode: MessageMatch::Literal,
        sort: MessageSort::Oldest,
        limit: 10,
        offset: 0,
        include_forwards: false,
    }
}
pub(super) async fn profile() -> anyhow::Result<PgSearchLexicalPin> {
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "synthetic loopback fixture required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    let observed =
        crate::features::lexical_profile::probe_synthetic_pg_profile(&pool, true).await?;
    let result = PgSearchLexicalPin::from_synthetic_observation(&observed);
    pool.close().await;
    result
}

pub(super) async fn run(
    proof: AuditedProjectionProof,
    directory: &Path,
    mcp_probe: bool,
    composed: bool,
) -> anyhow::Result<()> {
    let plan = proof.plan;
    let native = proof.database();
    // Only the standalone isolated MCP probe exercises the semantic model;
    // the composed personal-word qualification remains its original lexical
    // mode and does not receive test-only bulk source rows.
    let semantic_probe = mcp_probe && !composed;
    let semantic_model = crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID;
    let pin = ShadowPin {
        instance_id: "corrective21-revision".into(),
        scope_chat_id: CHAT,
        snapshot_id: proof.origin_snapshot.clone(),
        capture_seq: proof.capture_seq,
        public_metadata: true,
        gemma2_model: None, // original verified lexical owner baseline
        pg_lexical_profile: Some(profile().await?),
    };
    let out = directory.join("revision-generations");
    std::fs::create_dir(&out)?;
    let manifest = directory.join("revision-ready.json");
    // The full-import path cannot be tricked into qualifying a partial file.
    let generic = NativeSearchPublisher::new(native.clone(), pin.clone(), &out, &manifest)?;
    assert!(generic.refresh().await.is_err());
    assert!(!manifest.exists());
    let (publisher, gate) = if composed {
        readiness::activate_verified_composed_projection(
            proof.clone(),
            pin.clone(),
            &out,
            &manifest,
        )
        .await?
    } else {
        readiness::activate_verified_projection(proof.clone(), pin.clone(), &out, &manifest).await?
    };
    let personal = gate.personal_activation();
    assert_eq!(personal.is_some(), composed);
    if let Some(activation) = &personal {
        let conn = native.connect()?;
        assert_eq!(activation.validate(&conn).await?, 0);
        super::personal_words::parity(&conn).await;
        assert!(
            readiness::reopen_verified_projection(proof.clone(), pin.clone(), &out, &manifest)
                .await
                .is_err()
        );
        assert!(
            TursoArchiveRepository::from_database_with_personal_words(
                native.clone(),
                CHAT,
                plan.archive.message,
                plan.archive.edit,
                plan.qr_revision_floor.context("QR floor")?,
                plan.gemma_generation_floor.context("Gemma floor")?,
                activation.clone()
            )
            .await
            .is_err()
        );
    }
    assert_eq!(gate.current().await?.revision(), 0);
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    assert!(reader.qualified_writer_gate(CHAT - 1).await.is_err());
    let clock = || DateTime::<Utc>::from_timestamp(1767225600, 0).unwrap();
    let qr = plan.qr_revision_floor.context("QR floor")?;
    let generation = plan.gemma_generation_floor.context("Gemma floor")?;
    let voice_floor = plan.voice_queue_floor.context("voice floor")?;
    // Ordinary gates still refuse the activated schema, while typed readers
    // derive a same-handle scope and exact authored program on each write.
    assert!(
        TursoArchiveRepository::from_database_with_gemma2_worker(
            native.clone(),
            CHAT,
            plan.archive.message,
            plan.archive.edit,
            qr,
            generation
        )
        .await
        .is_err()
    );
    assert!(
        TursoVoiceRepository::from_database_with_clock(native.clone(), &[CHAT], voice_floor, clock)
            .await
            .is_err()
    );
    let repo = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        qr,
        generation,
    )
    .await?;
    let voice =
        TursoVoiceRepository::from_revision_reader_with_clock(&reader, CHAT, voice_floor, clock)
            .await?;
    let mut cfg = config();
    cfg.chat_retrieval_embeddings_enabled = true;
    let old_name = "revision_fixture_user";
    let new_name = "revision_fixture_renamed";

    // Incoming -> native Gemma queue. Real claim/ready path uses deterministic
    // fixture vector, not an external provider or direct SQL mark-ready.
    let initial = gate.current().await?;
    let outcome = repo
        .persist_incoming(
            &message(
                MESSAGE,
                None,
                old_name,
                Some(if composed {
                    "revision fixture old composedfixturebefore"
                } else {
                    "revision fixture old"
                }),
            ),
            &cfg,
            None,
        )
        .await?;
    assert!(outcome.inserted && outcome.applied);
    assert!(gate.current().await?.revision() > initial.revision());
    if let Some(activation) = &personal {
        assert_eq!(activation.validate(&native.connect()?).await?, 1);
        check_rank(&native, activation, "composedfixturebefore", 1).await?;
    }
    assert!(
        reader
            .search_messages(&request("revision fixture old"))
            .await
            .is_err()
    );
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    assert_eq!(
        reader
            .search_messages(&request("revision fixture old"))
            .await?
            .total_count,
        1
    );
    let before = gate.current().await?;
    let jobs = repo.claim_gemma2_jobs(64).await?;
    let job = jobs
        .iter()
        .find(|job| job.message_id == MESSAGE)
        .context("actual Gemma claim")?;
    assert!(gate.current().await?.revision() > before.revision());
    assert!(
        reader
            .search_messages(&request("revision fixture old"))
            .await
            .is_err()
    );
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    let before = gate.current().await?;
    assert_eq!(
        repo.mark_gemma2_ready(job, &[0.125_f32; 512], "fixture-512")
            .await?,
        CasResult::Applied
    );
    assert!(gate.current().await?.revision() > before.revision());
    let before = gate.current().await?;
    assert_eq!(
        repo.mark_gemma2_ready(job, &[0.125_f32; 512], "fixture-512")
            .await?,
        CasResult::LeaseLost
    );
    assert_eq!(gate.current().await?, before);
    assert!(
        reader
            .search_messages(&request("revision fixture old"))
            .await
            .is_err()
    );

    // Accepted edit invalidates old text + ready vector. A stale edit still
    // observes profile names. Repeated same profile writes are conservative
    // invalidation but unchanged reviewed search content.
    let before = gate.current().await?;
    assert!(
        repo.persist_incoming(
            &message(
                MESSAGE,
                Some(1700000100),
                old_name,
                Some(if composed {
                    "revision fixture new composedfixtureafter"
                } else {
                    "revision fixture new"
                })
            ),
            &cfg,
            None
        )
        .await?
        .applied
    );
    assert!(gate.current().await?.revision() > before.revision());
    let conn = native.connect()?;
    if let Some(activation) = &personal {
        assert_eq!(activation.validate(&conn).await?, 2);
        check_rank(&native, activation, "composedfixturebefore", 0).await?;
        check_rank(&native, activation, "composedfixtureafter", 1).await?;
    }
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_message_embeddings_gemma2 WHERE chat_id=? AND message_id=850001 AND status='ready'",(CHAT,)).await,0);
    publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    assert_eq!(
        reader
            .search_messages(&request("revision fixture old"))
            .await?
            .total_count,
        0
    );
    let before = gate.current().await?;
    assert!(
        !repo
            .persist_incoming(
                &message(
                    MESSAGE,
                    Some(1700000050),
                    new_name,
                    Some("stale revision fixture")
                ),
                &cfg,
                None
            )
            .await?
            .applied
    );
    assert!(gate.current().await?.revision() > before.revision());
    assert!(
        reader
            .search_messages(&request("revision fixture new"))
            .await
            .is_err()
    );
    let first = publisher.refresh().await?;
    let reader = publisher.open_revision_current().await?;
    let page = reader
        .search_messages(&request("revision fixture new"))
        .await?;
    assert_eq!(page.total_count, 1);
    assert_eq!(
        page.messages[0].author_url.as_deref(),
        Some("https://t.me/revision_fixture_renamed")
    );
    let before = gate.current().await?;
    assert!(
        !repo
            .persist_incoming(
                &message(
                    MESSAGE,
                    Some(1700000050),
                    new_name,
                    Some("stale revision fixture")
                ),
                &cfg,
                None
            )
            .await?
            .applied
    );
    assert!(gate.current().await?.revision() > before.revision());
    assert!(
        reader
            .search_messages(&request("revision fixture new"))
            .await
            .is_err()
    );
    assert_eq!(
        publisher.refresh().await?.content_digest,
        first.content_digest
    );
    let reader = publisher.open_revision_current().await?;

    // Actual archive error after profile/message writes rolls back revision as
    // well. Test setup only changes a nonprojected activity counter.
    let mut rows = conn
        .query(
            "SELECT message_count FROM telegram_chat_users WHERE chat_id=? AND telegram_user_id=?",
            (CHAT, ACTOR),
        )
        .await?;
    let count_before = rows.next().await?.context("activity row")?.get::<i64>(0)?;
    drop(rows);
    let before = gate.current().await?;
    conn.execute(
        "UPDATE telegram_chat_users SET message_count=? WHERE chat_id=? AND telegram_user_id=?",
        (i64::MAX, CHAT, ACTOR),
    )
    .await?;
    assert_eq!(gate.current().await?, before);
    assert!(
        repo.persist_incoming(
            &message(
                850002,
                None,
                "revision_fixture_rollback",
                Some("must rollback")
            ),
            &cfg,
            None
        )
        .await
        .is_err()
    );
    assert_eq!(gate.current().await?, before);
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=850002",
            (CHAT,)
        )
        .await,
        0
    );
    assert_eq!(
        reader
            .search_messages(&request("revision fixture new"))
            .await?
            .messages[0]
            .author_url
            .as_deref(),
        Some("https://t.me/revision_fixture_renamed")
    );
    conn.execute(
        "UPDATE telegram_chat_users SET message_count=? WHERE chat_id=? AND telegram_user_id=?",
        (count_before, CHAT, ACTOR),
    )
    .await?;
    if let Some(activation) = &personal {
        assert_eq!(activation.validate(&conn).await?, 2);
        super::personal_words::parity(&conn).await;
        let before = gate.current().await?;
        super::personal_words::verify_composed_poll(&repo, &conn, activation).await?;
        assert!(gate.current().await?.revision() > before.revision());
        assert!(
            reader
                .search_messages(&request("revision fixture new"))
                .await
                .is_err()
        );
        publisher.refresh().await?;
    }

    // Real voice queue, successful completed transcript, duplicate finalizer
    // must not change token. No ASR or Telegram request is made.
    let voice_message = message(850003, None, new_name, None);
    assert!(
        repo.persist_incoming(&voice_message, &cfg, None)
            .await?
            .applied
    );
    let media = VoiceMedia::from_message(&voice_message).context("voice media")?;
    let id = voice
        .enqueue_voice_job(&media)
        .await?
        .context("voice queue")?;
    let before = gate.current().await?;
    assert!(voice.enqueue_voice_job(&media).await?.is_none());
    assert_eq!(gate.current().await?, before);
    let voice_job = voice.claim_voice_job(id).await?.context("voice claim")?;
    assert!(voice.begin_voice_preview(&voice_job).await?);
    assert!(voice.save_progress_message(&voice_job, 850004).await?);
    assert!(
        voice
            .mark_voice_job_phase(&voice_job, VoiceJobPhase::Transcribing)
            .await?
    );
    let asr = AsrTranscript {
        provider: "fixture".into(),
        model: "fixture".into(),
        request_id: None,
        text: "revision voice synthetic".into(),
        segments: vec![],
        raw_json: json!({}),
    };
    assert!(voice.save_asr_result(&voice_job, &asr, &[]).await?);
    assert!(
        voice
            .mark_voice_job_phase(&voice_job, VoiceJobPhase::Cleaning)
            .await?
    );
    assert!(
        voice
            .mark_voice_job_phase(&voice_job, VoiceJobPhase::Delivering)
            .await?
    );
    let clean = CleanupResult {
        provider: "fixture".into(),
        model: "fixture".into(),
        transcript: CleanTranscript {
            mode: TranscriptRenderMode::Short,
            text: asr.text.clone(),
            chapters: vec![],
            short_summary: None,
        },
    };
    let before = gate.current().await?;
    assert!(
        voice
            .save_voice_result(&voice_job, &clean, "revision voice synthetic", None)
            .await?
    );
    assert!(gate.current().await?.revision() > before.revision());
    let before = gate.current().await?;
    assert!(
        !voice
            .save_voice_result(&voice_job, &clean, "revision voice synthetic", None)
            .await?
    );
    assert_eq!(gate.current().await?, before);
    assert!(
        reader
            .search_messages(&request("revision fixture new"))
            .await
            .is_err()
    );
    publisher.refresh().await?;
    let page = publisher
        .open_revision_current()
        .await?
        .search_messages(&request("revision voice synthetic"))
        .await?;
    assert_eq!(page.total_count, 1);
    assert_eq!(page.messages[0].message_id, 850003);
    assert_eq!(
        page.messages[0].transcription.as_deref(),
        Some("revision voice synthetic")
    );

    // Reconstruct from the retained in-memory proof and verified manifest,
    // not from a fabricated full-import ledger. This proves same-process
    // typed constructor re-admission, not durable process restart.
    let reopened = if composed {
        readiness::reopen_verified_composed_projection(proof.clone(), pin.clone(), &out, &manifest)
            .await?
    } else {
        readiness::reopen_verified_projection(proof.clone(), pin.clone(), &out, &manifest).await?
    };
    if let Some(activation) = &personal {
        check_rank(&native, activation, "composedfixtureafter", 1).await?;
        super::personal_words::parity(&conn).await;
    }
    let reader = reopened.open_revision_current().await?;
    let reopened_archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        qr,
        generation,
    )
    .await?;
    let _reopened_voice =
        TursoVoiceRepository::from_revision_reader_with_clock(&reader, CHAT, voice_floor, clock)
            .await?;
    assert_eq!(
        reader
            .search_messages(&request("revision voice synthetic"))
            .await?
            .total_count,
        1
    );
    let envelope: Json = serde_json::from_slice(&std::fs::read(&manifest)?)?;
    assert_eq!(
        envelope["revision_token"]["projection_receipt_sha256"],
        proof.receipt_sha256()
    );
    proof.verify_no_import_marker(&conn).await?;
    #[cfg(feature = "public-mcp")]
    if mcp_probe {
        use crate::features::chat_read_api::{catalog::PublicCatalog, types::ChatReadScope};
        use crate::mcp::tools::native_public::{
            NativePublicMcpServer, PUBLIC_READ_ACTOR, pg_count_oracle, verify_http_fixture,
        };
        // A dedicated synthetic actor keeps the independent PG expected
        // values apart from the preexisting actual composite row bags. All
        // archive writes use the qualified same-owner repo. Textless voice
        // has no transcript; hidden and forwarded variants are deliberate.
        for (mid, body) in [
            (
                851001,
                Some("repeat, repeat! repeat² repeat_ _repeat repeat. a a a"),
            ),
            (851002, None),
            (851003, Some("repeat hidden deleted")),
            (851004, Some("repeat hidden spam")),
            (851005, Some("repeat forwarded")),
        ] {
            let msg = message_for_actor(
                PUBLIC_READ_ACTOR,
                mid,
                None,
                "native_public_count_fixture",
                body,
            );
            ensure!(
                reopened_archive
                    .persist_incoming(&msg, &cfg, None)
                    .await?
                    .inserted,
                "native public fixture archive insert"
            );
        }
        // Archive ingestion records arrival time, not Telegram Message.date.
        // Match the independent historical PG fixture's stored arrival time
        // only in the disposable native projection before asserting dates.
        let arrival = crate::db::turso_time::canonical_timestamp(
            DateTime::<Utc>::from_timestamp(1700000000, 0).unwrap(),
        );
        assert_eq!(conn.execute("UPDATE telegram_messages SET created_at=?1 WHERE chat_id=?2 AND user_id=?3 AND message_id BETWEEN 851001 AND 851005",(arrival.as_str(),CHAT,PUBLIC_READ_ACTOR)).await?,5);
        // Test-only source mutations, not additional production writer
        // APIs. Existing exact revision triggers cover these columns.
        conn.execute("UPDATE telegram_messages SET deleted_by_bot_at='2023-11-15T00:00:00Z' WHERE chat_id=? AND message_id=851003",(CHAT,)).await?;
        conn.execute("UPDATE telegram_messages SET spam_marked_at='2023-11-15T00:00:00Z' WHERE chat_id=? AND message_id=851004",(CHAT,)).await?;
        conn.execute(
            "UPDATE telegram_messages SET is_forwarded=1 WHERE chat_id=? AND message_id=851005",
            (CHAT,),
        )
        .await?;
        assert_eq!(count(&conn,"SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=851002 AND text IS NULL AND has_voice=1",(CHAT,)).await,1);
        // A separate synthetic actor exercises the same audited archive
        // ingestion, without altering the fixed counting oracle's scope.
        for (mid, key, payload) in [
            (
                852001,
                "rich_message",
                json!({"blocks":[{"type":"paragraph","text":"Visible synthetic rich"},{"type":"photo","photo":[{"file_id":"fixture-private-file","file_unique_id":"fixture-private-unique","width":10,"height":10}]}]}),
            ),
            (
                852002,
                "poll",
                json!({"id":"fixture-private-poll","question":"Synthetic poll","type":"regular","is_anonymous":false,"is_closed":false,"allows_multiple_answers":true,"total_voter_count":3,"options":[{"persistent_id":"fixture-private-option","text":"Choice","voter_count":3}]}),
            ),
        ] {
            let raw = json!({"message_id":mid,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},"from":{"id":900000091_i64,"is_bot":false,"first_name":"Projection fixture"},(key):payload});
            let msg: Message = serde_json::from_value(raw)?;
            ensure!(
                reopened_archive
                    .persist_incoming(&msg, &cfg, None)
                    .await?
                    .inserted,
                "audited public projection fixture archive insert"
            );
        }
        if !composed {
            crate::mcp::tools::native_public::threads_fixture::seed(
                &reopened_archive,
                &cfg,
                &conn,
                CHAT,
            )
            .await?;
        }
        reopened.refresh().await?;
        // Execute the canonical PG count service on independent fixed
        // synthetic rows with the same observable cases. No provider/auth
        // or production source/view data is read.
        let mut oracle = pg_count_oracle(CHAT).await?;
        if !composed {
            oracle
                .extend(crate::mcp::tools::native_public::threads_fixture::pg_oracle(CHAT).await?);
        }
        // Real reviewed manifest columns, only synthetic instance/scope
        // substitutions. No public catalog expansion, no raw table access.
        let scope = ChatReadScope::new(pin.instance_id.clone(), CHAT, None)?;
        let catalog_path = directory.join("native-public-mcp-fixture.toml");
        let load = |requested: &ChatReadScope| -> anyhow::Result<PublicCatalog> {
            let mut manifest: toml::Value =
                toml::from_str(include_str!("../../../../config/mcp_db_manifest.toml"))?;
            let section = manifest
                .get_mut("scope")
                .and_then(toml::Value::as_table_mut)
                .context("reviewed manifest scope")?;
            section.insert(
                "instance_id".into(),
                toml::Value::String(requested.instance_id().to_owned()),
            );
            section.insert(
                "discussion_chat_id".into(),
                toml::Value::Integer(requested.discussion_chat_id()),
            );
            if let Some(channel) = requested.source_channel_id() {
                section.insert("source_channel_id".into(), toml::Value::Integer(channel));
            } else {
                section.remove("source_channel_id");
            }
            std::fs::write(&catalog_path, toml::to_string(&manifest)?)?;
            PublicCatalog::load(
                catalog_path.to_str().context("fixture catalog path")?,
                requested,
            )
        };
        for wrong in [
            ChatReadScope::new("other-instance", CHAT, None)?,
            ChatReadScope::new(pin.instance_id.clone(), CHAT - 1, None)?,
            ChatReadScope::new(pin.instance_id.clone(), CHAT, Some(CHAT - 1))?,
        ] {
            // Different catalog first; then a self-consistent reviewed fake
            // catalog whose scope still does not match the bound generation.
            assert!(
                NativePublicMcpServer::new(
                    wrong.clone(),
                    load(&scope)?,
                    reopened.open_revision_current().await?
                )
                .await
                .is_err()
            );
            assert!(
                NativePublicMcpServer::new(
                    wrong.clone(),
                    load(&wrong)?,
                    reopened.open_revision_current().await?
                )
                .await
                .is_err()
            );
        }
        for (table, column) in [
            ("telegram_messages", "is_forwarded"),
            ("telegram_messages", "reply_to_user_id"),
            ("telegram_user_profiles", "username"),
        ] {
            let mut insufficient = load(&scope)?;
            insufficient
                .tables
                .get_mut(table)
                .unwrap()
                .columns
                .remove(column);
            assert!(
                NativePublicMcpServer::new(
                    scope.clone(),
                    insufficient,
                    reopened.open_revision_current().await?
                )
                .await
                .is_err()
            );
        }
        let server = NativePublicMcpServer::new(
            scope.clone(),
            load(&scope)?,
            reopened.open_revision_current().await?,
        )
        .await?;
        if !composed {
            oracle.extend(
                crate::mcp::tools::native_public::history_fixture::verify(&server, &conn, CHAT)
                    .await?,
            );
        }
        verify_http_fixture(server, oracle, async {
            // Real same-handle accepted archive mutation must stale the
            // already-open public session, never fall back to another source.
            let outcome = reopened_archive
                .persist_incoming(
                    &message(850006, None, new_name, Some("revision public invalidation")),
                    &cfg,
                    None,
                )
                .await?;
            ensure!(
                outcome.inserted && outcome.applied,
                "expected actual archive mutation"
            );
            Ok(())
        })
        .await?;
        // A fresh generation is explicitly rebuilt; no silent runtime switch.
        reopened.refresh().await?;
        assert_eq!(
            reopened
                .open_revision_current()
                .await?
                .search_messages(&request("revision public invalidation"))
                .await?
                .total_count,
            1
        );
        if semantic_probe {
            use crate::mcp::tools::native_public::semantic_fixture;
            // The independently audited lexical baseline deliberately carries
            // an incompatible synthetic encoder. Reset that one known job
            // under the already activated revision program, never relabel its
            // vector. A separate semantic generation derives the same owner
            // gate and scope, and cannot overwrite the original manifest.
            ensure!(conn.execute("UPDATE telegram_message_embeddings_gemma2 SET status='pending',embedding=NULL,embedding_model=NULL WHERE chat_id=? AND message_id=201 AND status='ready' AND embedding_model='synthetic-512'",(CHAT,)).await?==1,"unexpected original semantic fixture model");
            semantic_fixture::seed(&conn, CHAT).await?;
            let mut semantic_pin = pin.clone();
            semantic_pin.gemma2_model = Some(semantic_model.to_owned());
            let semantic_out = directory.join("semantic-generations");
            std::fs::create_dir(&semantic_out)?;
            let semantic_ready = directory.join("semantic-ready.json");
            let semantic_publisher = NativeSearchPublisher::new_revision(
                gate.clone(),
                semantic_pin,
                &semantic_out,
                &semantic_ready,
            )?;
            semantic_publisher.refresh().await?;
            let semantic = NativePublicMcpServer::new(
                scope.clone(),
                load(&scope)?,
                semantic_publisher.open_revision_current().await?,
            )
            .await?;
            semantic_fixture::verify(&semantic, async {
                let outcome = reopened_archive
                    .persist_incoming(
                        &message(
                            850007,
                            None,
                            new_name,
                            Some("revision semantic inference invalidation"),
                        ),
                        &cfg,
                        None,
                    )
                    .await?;
                ensure!(
                    outcome.inserted && outcome.applied,
                    "expected same-owner semantic invalidation"
                );
                Ok(())
            })
            .await?;
        }
    }
    #[cfg(not(feature = "public-mcp"))]
    ensure!(!mcp_probe, "MCP probe requires public-mcp");
    if let Some(activation) = &personal {
        super::personal_words::parity(&conn).await;
        check_rank(&native, activation, "composedfixtureafter", 1).await?;
    }
    // Tampered schema: explicit bound-reader and exact writer route refuse
    // before data mutation, no arbitrary trigger allowlist.
    conn.execute(
        "DROP TRIGGER _anatase_native_search_revision_v1_telegram_messages_upd",
        (),
    )
    .await?;
    assert!(
        reader
            .search_messages(&request("revision voice synthetic"))
            .await
            .is_err()
    );
    assert!(
        reopened_archive
            .persist_incoming(
                &message(850005, None, new_name, Some("must refuse")),
                &cfg,
                None
            )
            .await
            .is_err()
    );
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=850005",
            (CHAT,)
        )
        .await,
        0
    );
    if composed {
        // Restore the exact canonical definition, independently generated
        // from the trusted program; the sealed cookie must still refuse.
        let ddl = crate::features::search_turso::native_revision::canonical_objects()
            .await?
            .remove(&(
                "trigger".into(),
                "_anatase_native_search_revision_v1_telegram_messages_upd".into(),
            ))
            .context("canonical revision trigger")?
            .1;
        conn.execute(&ddl, ()).await?;
        assert!(
            readiness::reopen_verified_composed_projection(
                proof.clone(),
                pin.clone(),
                &out,
                &manifest
            )
            .await
            .is_err()
        );
        assert!(personal.as_ref().unwrap().validate(&conn).await.is_err());
    }
    Ok(())
}

async fn check_rank(
    native: &turso::Database,
    activation: &crate::db::personal_words::Activation,
    token: &str,
    expected: i64,
) -> anyhow::Result<()> {
    use crate::features::stats::types::PersonalWordOrder;
    let mut conn = native.connect()?;
    let read = conn
        .transaction_with_behavior(turso::transaction::TransactionBehavior::Deferred)
        .await?;
    let words = activation
        .ranked_top_words(&read, ACTOR, &[], 10_000, PersonalWordOrder::StableUtf8V1)
        .await?;
    assert_eq!(
        words
            .iter()
            .find(|(word, _)| word == token)
            .map(|(_, n)| *n)
            .unwrap_or(0),
        expected
    );
    read.commit().await?;
    Ok(())
}

/// Dedicated witness test independent of the retained in-memory proof used
/// by the full writer test. The durable DB is reopened after *every* clone
/// of its original owner handle is dropped.
pub(super) async fn durable_restart(
    proof: AuditedProjectionProof,
    directory: &Path,
    projected_file: &Path,
    unqualified_full_source: turso::Database,
) -> anyhow::Result<()> {
    let plan = proof.plan();
    let document_v3 = plan.voice_epoch == NativeVoiceProjectionEpoch::DocumentV3;
    let pin = ShadowPin {
        instance_id: if document_v3 {
            "corrective21-document-v3-durable"
        } else {
            "corrective21-durable"
        }
        .into(),
        scope_chat_id: CHAT,
        snapshot_id: proof.origin_snapshot.clone(),
        capture_seq: proof.capture_seq,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(profile().await?),
    };
    let receipt_sha = proof.receipt_sha256().to_owned();
    let receipt_bytes = std::fs::read(std::env::var(if document_v3 {
        "ANATASE_COMPOSITION_V3_RECEIPT"
    } else {
        "ANATASE_COMPOSITION_V2_RECEIPT"
    })?)?;
    let out = directory.join("durable-generations");
    std::fs::create_dir(&out)?;
    let ready = directory.join("durable-ready.json");
    let witness = directory.join("durable-activation.json");
    let (publisher, gate) =
        readiness::activate_verified_projection(proof.clone(), pin.clone(), &out, &ready).await?;
    publisher.refresh().await?;
    let approved =
        readiness::seal_projection_witness(&pin, &publisher, &receipt_bytes, &witness).await?;
    assert_eq!(hash(&witness), approved);
    let envelope: Json = serde_json::from_slice(&std::fs::read(&witness)?)?;
    assert_eq!(envelope["version"], if document_v3 { 2 } else { 1 });
    if document_v3 {
        assert_eq!(envelope["plan"]["voice_epoch"], "document_v3");
    } else {
        assert!(envelope["plan"].get("voice_epoch").is_none());
    }
    assert!(
        readiness::seal_projection_witness(&pin, &publisher, &receipt_bytes, &witness,)
            .await
            .is_err()
    );
    let reader = publisher.open_revision_current().await?;
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("QR floor")?,
        plan.gemma_generation_floor.context("Gemma floor")?,
    )
    .await?;
    archive
        .persist_incoming(
            &message(
                MESSAGE,
                None,
                "restart_fixture",
                Some("durable restart message"),
            ),
            &config(),
            None,
        )
        .await?;
    assert!(gate.current().await?.revision() > 0);
    // Mutation without publication: a valid witness cannot authorize stale
    // search generation. No automatic refresh or marker reset on refusal.
    assert!(
        readiness::reopen_durable_projection(
            proof.database(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    publisher.refresh().await?;
    let last = gate.current().await?;
    drop(archive);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(proof);

    // Independent owner handle, no old proof supplied to the restart API.
    let native = database(projected_file).await;
    // Even an independently supplied digest for a malformed witness
    // cannot permit version/plan mismatch. For v3 explicitly substitute
    // the real prior approved migration receipt and prove epoch refusal.
    let mut wrong_version = envelope.clone();
    wrong_version["version"] = json!(if document_v3 { 1 } else { 2 });
    let altered = directory.join("wrong-version-witness.json");
    std::fs::write(&altered, serde_json::to_vec(&wrong_version)?)?;
    let error = readiness::reopen_durable_projection(
        native.clone(),
        pin.clone(),
        &out,
        &ready,
        &altered,
        &hash(&altered),
        &receipt_sha,
        &receipt_bytes,
    )
    .await
    .err()
    .context("mismatched witness version must refuse")?;
    assert!(
        error
            .to_string()
            .contains("mismatched activation witness version")
    );
    if document_v3 {
        let v2_receipt_path = PathBuf::from(std::env::var("ANATASE_COMPOSITION_V2_RECEIPT")?);
        assert_eq!(hash(&v2_receipt_path), CORRECTIVE_RECEIPT_SHA);
        let v2_receipt = std::fs::read(&v2_receipt_path)?;
        let mut wrong_epoch = envelope.clone();
        wrong_epoch["receipt_sha256"] = json!(CORRECTIVE_RECEIPT_SHA);
        let altered = directory.join("prior-epoch-receipt-witness.json");
        std::fs::write(&altered, serde_json::to_vec(&wrong_epoch)?)?;
        let error = readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &altered,
            &hash(&altered),
            CORRECTIVE_RECEIPT_SHA,
            &v2_receipt,
        )
        .await
        .err()
        .context("v2 receipt with v3 plan must refuse")?;
        assert!(
            error
                .to_string()
                .contains("different corrective schema epoch")
        );
    }
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &directory.join("missing.json"),
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &"0".repeat(64),
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &"0".repeat(64),
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            b"{}",
        )
        .await
        .is_err()
    );
    let mut wrong_pin = pin.clone();
    wrong_pin.scope_chat_id -= 1;
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            wrong_pin,
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection(
            unqualified_full_source,
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );

    let reopened = readiness::reopen_durable_projection(
        native.clone(),
        pin.clone(),
        &out,
        &ready,
        &witness,
        &approved,
        &receipt_sha,
        &receipt_bytes,
    )
    .await?;
    let reader = reopened.open_revision_current().await?;
    assert_eq!(
        reader
            .search_messages(&request("durable restart message"))
            .await?
            .total_count,
        1
    );
    // The generation published before final close must still carry the same
    // epoch and monotonic revision; no startup reset or invented import row.
    let ready_json: Json = serde_json::from_slice(&std::fs::read(&ready)?)?;
    assert_eq!(ready_json["revision_token"], serde_json::to_value(last)?);
    let conn = native.connect()?;
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name='_turso_migration_meta'",
            ()
        )
        .await,
        0
    );

    let voice = TursoVoiceRepository::from_revision_reader_with_clock(
        &reader,
        CHAT,
        plan.voice_queue_floor.context("voice floor")?,
        || DateTime::<Utc>::from_timestamp(1767312300, 0).unwrap(), // Jan 2, 2026 after imported file lease
    )
    .await?;
    assert_eq!(voice.supports_file_delivery(), document_v3);
    if document_v3 {
        for sql in [
            "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=110 AND full_text_delivery_state IS NULL AND full_text_message_id IS NULL AND full_text_file_id='old-file-identity'",
            "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=111 AND status='sent' AND full_text_delivery_state='confirmed' AND full_text_message_id=8111 AND full_text_file_id='confirmed-file-identity'",
            "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=112 AND status='delivery_unknown' AND full_text_delivery_state='rejected' AND full_text_message_id IS NULL",
            "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=113 AND status='delivery_unknown' AND full_text_delivery_state='unknown' AND full_text_message_id IS NULL",
            "SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivering' AND full_text_delivery_state='sending' AND attempts=3",
        ] {
            assert_eq!(count(&conn, sql, ()).await, 1);
        }
        let mut rows = conn
            .query(
                "SELECT id FROM voice_transcription_jobs WHERE chat_id=? AND message_id=114",
                (CHAT,),
            )
            .await?;
        let recovered_id: i64 = rows
            .next()
            .await?
            .context("expected imported sending job")?
            .get(0)?;
        assert!(rows.next().await?.is_none());
        drop(rows);
        // Recovery uses the real same-owner repository, with no Telegram
        // mock send or provider. The imported ambiguous document must
        // become terminal debt, not a reclaimed job or a forged receipt.
        assert!(voice.recover_expired_voice_deliveries().await? >= 1);
        assert_eq!(count(&conn,"SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivery_unknown' AND full_text_delivery_state='unknown' AND full_text_message_id IS NULL AND full_text_file_id IS NULL AND attempts=3 AND lease_expires_at IS NULL",()).await,1);
        assert_eq!(voice.recover_expired_voice_deliveries().await?, 0);
        assert!(voice.claim_voice_job(recovered_id).await?.is_none());
        assert!(
            reader
                .search_messages(&request("durable restart message"))
                .await
                .is_err()
        );
        reopened.refresh().await?;
        // Close all owner references again, prove the recovery itself is
        // durable and the terminal job is still unclaimable after reopen.
        drop(voice);
        drop(reader);
        drop(reopened);
        drop(conn);
        drop(native);
        let native = database(projected_file).await;
        let reopened = readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await?;
        let reader = reopened.open_revision_current().await?;
        let voice = TursoVoiceRepository::from_revision_reader_with_clock(
            &reader,
            CHAT,
            plan.voice_queue_floor.context("voice floor")?,
            || DateTime::<Utc>::from_timestamp(1767312600, 0).unwrap(),
        )
        .await?;
        assert!(voice.supports_file_delivery());
        assert!(voice.claim_voice_job(recovered_id).await?.is_none());
        assert_eq!(voice.recover_expired_voice_deliveries().await?, 0);
        let conn = native.connect()?;
        assert_eq!(count(&conn,"SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivery_unknown' AND full_text_delivery_state='unknown' AND attempts=3",()).await,1);
        conn.execute("CREATE TABLE fixture_unqualified_runtime(id INTEGER)", ())
            .await?;
        assert!(
            readiness::reopen_durable_projection(
                native.clone(),
                pin,
                &out,
                &ready,
                &witness,
                &approved,
                &receipt_sha,
                &receipt_bytes,
            )
            .await
            .is_err()
        );
        return Ok(());
    }

    // Tampered catalog on non-search source is still forbidden; revision
    // trigger checking alone would miss this extra unrelated relation.
    conn.execute("CREATE TABLE fixture_unqualified_runtime(id INTEGER)", ())
        .await?;
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin,
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await
        .is_err()
    );
    Ok(())
}

/// Separate combined witness test: a fresh physical owner after every clone
/// is dropped. It refuses old witness modes and the full imported source.
pub(super) async fn composed_durable_restart(
    proof: AuditedProjectionProof,
    directory: &Path,
    projected_file: &Path,
    unqualified_full_source: turso::Database,
    activity_days: bool,
) -> anyhow::Result<()> {
    use crate::db::personal_words::{self, Activation, ComposedPersonalMode};
    use readiness::ProjectionMode;
    let personal_mode = if activity_days {
        ComposedPersonalMode::ActivityV2
    } else {
        ComposedPersonalMode::WordsV1
    };
    let mode = ProjectionMode::Composed(personal_mode);
    let wrong_mode = ProjectionMode::Composed(if activity_days {
        ComposedPersonalMode::WordsV1
    } else {
        ComposedPersonalMode::ActivityV2
    });
    use turso::transaction::TransactionBehavior;
    let plan = proof.plan();
    assert_eq!(plan.voice_epoch, NativeVoiceProjectionEpoch::DocumentV3);
    let profile = profile().await?;
    let lexical = profile.verify()?.lexical();
    let pin = ShadowPin {
        instance_id: if activity_days {
            "corrective21-composed-v4-durable"
        } else {
            "corrective21-composed-v3-durable"
        }
        .into(),
        scope_chat_id: CHAT,
        snapshot_id: proof.origin_snapshot.clone(),
        capture_seq: proof.capture_seq,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(profile),
    };
    let receipt_sha = proof.receipt_sha256().to_owned();
    let receipt_path = PathBuf::from(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")?);
    assert_eq!(hash(&receipt_path), CORRECTIVE_V3_RECEIPT_SHA);
    let receipt_bytes = std::fs::read(&receipt_path)?;
    let out = directory.join("composed-generations");
    std::fs::create_dir(&out)?;
    let ready = directory.join("composed-ready.json");
    let witness = directory.join("composed-activation.json");

    // Prepare distinct, independently projected fixtures for single-mode
    // and malformed partial states. No copy of an open live WAL or source
    // supplied by the caller is used; the parent test has verified typed
    // rows against the pinned full synthetic import.
    let (_, _, _, expected, _, _) = corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    for (name, malformed, single_activity) in [
        ("single-personal-v1", false, false),
        ("single-personal-v2", false, true),
        ("partial-personal", true, activity_days),
    ] {
        let path = directory.join(format!("{name}.db"));
        let source = unqualified_full_source.connect()?;
        create_projection(&source, &path, plan, &expected).await;
        drop(source);
        let db = database(&path).await;
        let single = if single_activity {
            Activation::new_user_reports_with_activity(plan, CHAT, lexical, &receipt_sha).await?
        } else {
            Activation::new_user_reports(plan, CHAT, lexical, &receipt_sha).await?
        };
        let mut conn = db.connect()?;
        if malformed {
            conn.execute("CREATE TABLE native_personal_word_state(id INTEGER)", ())
                .await?;
        } else {
            single.install(&mut conn).await?;
            assert_eq!(single.validate(&conn).await?, 0);
        }
        let partial = AuditedProjectionProof::from_durable_witness(
            db.clone(),
            plan,
            pin.snapshot_id.clone(),
            pin.capture_seq,
            CHAT,
            receipt_sha.clone(),
        );
        assert!(
            readiness::activate_verified_projection_mode(partial, pin.clone(), &out, &ready, mode)
                .await
                .is_err()
        );
        assert_eq!(count(&conn,"SELECT count(*) FROM sqlite_schema WHERE name='_anatase_native_search_revision_v1'",()).await,0);
        if !malformed {
            assert_eq!(single.validate(&conn).await?, 0);
        }
        assert!(!ready.exists());
    }

    let (publisher, gate) = readiness::activate_verified_projection_mode(
        proof.clone(),
        pin.clone(),
        &out,
        &ready,
        mode,
    )
    .await?;
    let activation = gate
        .personal_activation()
        .context("missing combined personal owner")?;
    let native = gate.database();
    let conn = native.connect()?;
    assert_eq!(activation.validate(&conn).await?, 0);
    assert_eq!(activation.supports_activity_days(), activity_days);
    assert_eq!(gate.current().await?.revision(), 0);
    assert_eq!(count(&conn,"SELECT count(*) FROM native_personal_word_state p JOIN _anatase_native_search_revision_v1 r ON p.schema_cookie=r.schema_cookie WHERE p.schema_cookie>=0",()).await,1);
    assert!(
        readiness::activate_verified_projection_mode(
            proof.clone(),
            pin.clone(),
            &out,
            &ready,
            mode
        )
        .await
        .is_err()
    );
    assert!(
        activation
            .clone()
            .install(&mut native.connect()?)
            .await
            .is_err()
    );
    assert_eq!(activation.validate(&conn).await?, 0);
    publisher.refresh().await?;
    assert!(
        readiness::seal_projection_witness(&pin, &publisher, &receipt_bytes, &witness)
            .await
            .is_err()
    );
    assert!(
        readiness::seal_projection_witness_mode(
            &pin,
            &publisher,
            &receipt_bytes,
            &witness,
            wrong_mode
        )
        .await
        .is_err()
    );
    let approved = if activity_days {
        readiness::seal_composed_activity_projection_witness(
            &pin,
            &publisher,
            &receipt_bytes,
            &witness,
        )
        .await?
    } else {
        readiness::seal_composed_projection_witness(&pin, &publisher, &receipt_bytes, &witness)
            .await?
    };
    assert_eq!(hash(&witness), approved);
    let envelope: Json = serde_json::from_slice(&std::fs::read(&witness)?)?;
    assert_eq!(envelope["version"], personal_mode.witness_version());
    assert_eq!(envelope["plan"]["voice_epoch"], "document_v3");
    assert!(
        readiness::seal_projection_witness_mode(&pin, &publisher, &receipt_bytes, &witness, mode)
            .await
            .is_err()
    );
    let reader = publisher.open_revision_current().await?;
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("QR floor")?,
        plan.gemma_generation_floor.context("Gemma floor")?,
    )
    .await?;
    archive
        .persist_incoming(
            &message(
                MESSAGE,
                None,
                "composed_restart_fixture",
                Some("durable composedfixtureword message"),
            ),
            &config(),
            None,
        )
        .await?;
    assert_eq!(activation.validate(&conn).await?, 1);
    check_rank(&native, &activation, "composedfixtureword", 1).await?;
    let before = gate.current().await?;
    assert!(before.revision() > 0);
    // Simulate an omitted source hook with the real final writer fence.
    // Both epochs and source text must survive rollback unchanged.
    let mut tx_conn = native.connect()?;
    let tx = tx_conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    tx.execute("UPDATE telegram_messages SET text='wouldmisspersonalhook' WHERE chat_id=?1 AND message_id=?2", (CHAT, i64::from(MESSAGE))).await?;
    assert!(
        personal_words::ensure_current(&tx, Some(&activation))
            .await
            .is_err()
    );
    tx.rollback().await?;
    if activity_days {
        let tx = tx_conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute(
            "UPDATE telegram_messages SET has_links=1-has_links WHERE chat_id=?1 AND message_id=?2",
            (CHAT, i64::from(MESSAGE)),
        )
        .await?;
        assert!(
            personal_words::ensure_current(&tx, Some(&activation))
                .await
                .is_err()
        );
        assert!(gate.require_live_owner_snapshot(&tx).await.is_err());
        tx.rollback().await?;
    }
    drop(tx_conn);
    assert_eq!(gate.current().await?, before);
    assert_eq!(activation.validate(&conn).await?, 1);
    super::personal_words::parity(&conn).await;
    assert_eq!(count(&conn,"SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=?2 AND text='durable composedfixtureword message'",(CHAT,i64::from(MESSAGE))).await,1);
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    publisher.refresh().await?;
    let last = gate.current().await?;
    if activity_days {
        assert!(
            readiness::reopen_verified_composed_projection(
                proof.clone(),
                pin.clone(),
                &out,
                &ready
            )
            .await
            .is_err()
        );
        let again = readiness::reopen_verified_composed_activity_projection(
            proof.clone(),
            pin.clone(),
            &out,
            &ready,
        )
        .await?;
        drop(again);
    } else {
        assert!(
            readiness::reopen_verified_composed_activity_projection(
                proof.clone(),
                pin.clone(),
                &out,
                &ready
            )
            .await
            .is_err()
        );
    }

    drop(archive);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(activation);
    drop(conn);
    drop(native);
    drop(proof);

    // Fresh runtime Database handle; witness pin/receipt are independent
    // from mutable index and database files. No old proof object is passed.
    let native = database(projected_file).await;
    assert!(
        readiness::reopen_durable_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &"0".repeat(64),
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            wrong_mode
        )
        .await
        .is_err()
    );
    let mut wrong = envelope.clone();
    wrong["version"] = json!(if activity_days { 3 } else { 4 });
    let wrong_path = directory.join("composed-wrong-version.json");
    std::fs::write(&wrong_path, serde_json::to_vec(&wrong)?)?;
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &wrong_path,
            &hash(&wrong_path),
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    // A rewritten version matching the *other* mode is not proof of
    // that program. Even when the test pins the different envelope hash,
    // the actual canonical owner layout/activation binding must refuse.
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &wrong_path,
            &hash(&wrong_path),
            &receipt_sha,
            &receipt_bytes,
            wrong_mode
        )
        .await
        .is_err()
    );
    let mut wrong_pin = pin.clone();
    wrong_pin.scope_chat_id -= 1;
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            wrong_pin,
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            unqualified_full_source,
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    let reopened = if activity_days {
        readiness::reopen_durable_composed_activity_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await?
    } else {
        readiness::reopen_durable_composed_projection(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
        )
        .await?
    };
    let reader = reopened.open_revision_current().await?;
    assert_eq!(
        reader
            .search_messages(&request("durable composedfixtureword message"))
            .await?
            .total_count,
        1
    );
    let gate = reader.qualified_writer_gate(CHAT).await?;
    assert_eq!(gate.current().await?, last);
    let activation = gate
        .personal_activation()
        .context("missing reopened personal owner")?;
    let conn = native.connect()?;
    assert_eq!(activation.validate(&conn).await?, 1);
    super::personal_words::parity(&conn).await;
    check_rank(&native, &activation, "composedfixtureword", 1).await?;
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name='_turso_migration_meta'",
            ()
        )
        .await,
        0
    );

    // Actual v3 repository on the same handle: imported ambiguous document
    // recovery invalidates search and preserves the personal aggregate.
    let voice = TursoVoiceRepository::from_revision_reader_with_clock(
        &reader,
        CHAT,
        plan.voice_queue_floor.context("voice floor")?,
        || DateTime::<Utc>::from_timestamp(1767312300, 0).unwrap(),
    )
    .await?;
    assert!(voice.supports_file_delivery());
    assert_eq!(count(&conn,"SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivering' AND full_text_delivery_state='sending' AND attempts=3",()).await,1);
    assert!(voice.recover_expired_voice_deliveries().await? >= 1);
    assert_eq!(voice.recover_expired_voice_deliveries().await?, 0);
    assert_eq!(count(&conn,"SELECT count(*) FROM voice_transcription_jobs WHERE message_id=114 AND status='delivery_unknown' AND full_text_delivery_state='unknown' AND full_text_message_id IS NULL AND full_text_file_id IS NULL AND attempts=3 AND lease_expires_at IS NULL",()).await,1);
    assert!(
        reader
            .search_messages(&request("durable composedfixtureword message"))
            .await
            .is_err()
    );
    assert_eq!(activation.validate(&conn).await?, 1);
    reopened.refresh().await?;
    let reader = reopened.open_revision_current().await?;
    assert_eq!(
        reader
            .search_messages(&request("durable composedfixtureword message"))
            .await?
            .total_count,
        1
    );
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("QR floor")?,
        plan.gemma_generation_floor.context("Gemma floor")?,
    )
    .await?;
    let rev = gate.current().await?.revision();
    // Confirm a bypass of the typed writer invalidates both mechanisms. No
    // repair, reuse of stale manifest, or old-mode fallback is admitted.
    let bypass = if activity_days {
        "UPDATE telegram_messages SET has_links=1-has_links WHERE chat_id=?1 AND message_id=?2"
    } else {
        "UPDATE telegram_messages SET text='raw composed bypass' WHERE chat_id=?1 AND message_id=?2"
    };
    assert_eq!(conn.execute(bypass, (CHAT, i64::from(MESSAGE))).await?, 1);
    assert_eq!(
        count(
            &conn,
            "SELECT revision FROM _anatase_native_search_revision_v1 WHERE singleton=1",
            ()
        )
        .await,
        rev + 1
    );
    assert_eq!(
        count(
            &conn,
            "SELECT source_epoch-applied_epoch FROM native_personal_word_state",
            ()
        )
        .await,
        1
    );
    assert!(activation.validate(&conn).await.is_err());
    assert!(gate.current().await.is_err());
    assert!(
        reader
            .search_messages(&request("durable composedfixtureword message"))
            .await
            .is_err()
    );
    assert!(reopened.refresh().await.is_err());
    assert!(
        archive
            .persist_incoming(
                &message(850005, None, "raw_refusal", Some("must refuse")),
                &config(),
                None
            )
            .await
            .is_err()
    );
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM telegram_messages WHERE chat_id=?1 AND message_id=850005",
            (CHAT,)
        )
        .await,
        0
    );
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin,
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            mode
        )
        .await
        .is_err()
    );
    Ok(())
}

/// Separate V5 actual writer/witness test. Source rows are independently
/// checked by run_common, then the actual typed archive and reaction writers
/// mutate one explicit composed owner. No production selector is exercised.
pub(super) async fn reaction_durable_lifecycle(
    proof: AuditedProjectionProof,
    directory: &Path,
    projected_file: &Path,
) -> anyhow::Result<()> {
    use crate::db::{
        personal_words::{self, Activation, ComposedPersonalMode},
        telegram::TursoReactionRepository,
    };
    use readiness::ProjectionMode;
    use teloxide::types::{
        MessageReactionCountUpdated, MessageReactionUpdated, Update, UpdateKind,
    };
    use turso::transaction::TransactionBehavior;
    const USER: i64 = 910000009;
    const MID: i32 = 850091;
    let mode = ProjectionMode::Composed(ComposedPersonalMode::ReactionV3);
    let prior = ProjectionMode::Composed(ComposedPersonalMode::ActivityV2);
    let plan = proof.plan();
    let pin = ShadowPin {
        instance_id: "corrective21-composed-v5-reactions".into(),
        scope_chat_id: CHAT,
        snapshot_id: proof.origin_snapshot.clone(),
        capture_seq: proof.capture_seq,
        public_metadata: true,
        gemma2_model: None,
        pg_lexical_profile: Some(profile().await?),
    };
    let receipt_sha = proof.receipt_sha256().to_owned();
    let receipt_path = PathBuf::from(std::env::var("ANATASE_COMPOSITION_V3_RECEIPT")?);
    assert_eq!(hash(&receipt_path), CORRECTIVE_V3_RECEIPT_SHA);
    let receipt_bytes = std::fs::read(&receipt_path)?;
    let out = directory.join("reaction-generations");
    std::fs::create_dir(&out)?;
    let ready = directory.join("reaction-ready.json");
    let witness = directory.join("reaction-witness.json");
    let (publisher, gate) = readiness::activate_verified_projection_mode(
        proof.clone(),
        pin.clone(),
        &out,
        &ready,
        mode,
    )
    .await?;
    publisher.refresh().await?;
    assert!(
        readiness::seal_projection_witness_mode(&pin, &publisher, &receipt_bytes, &witness, prior)
            .await
            .is_err()
    );
    let approved =
        readiness::seal_projection_witness_mode(&pin, &publisher, &receipt_bytes, &witness, mode)
            .await?;
    let envelope: Json = serde_json::from_slice(&std::fs::read(&witness)?)?;
    assert_eq!(envelope["version"], 5);
    let activation = gate
        .personal_activation()
        .context("missing reaction owner")?;
    assert!(activation.supports_activity_days() && activation.supports_reaction_totals());
    let native = gate.database();
    let conn = native.connect()?;
    assert_eq!(activation.validate(&conn).await?, 0);
    let reader = publisher.open_revision_current().await?;
    let reaction =
        TursoReactionRepository::from_revision_reader(&reader, CHAT, plan.archive.reaction).await?;
    let archive = TursoArchiveRepository::from_revision_reader_with_gemma2_worker(
        &reader,
        CHAT,
        plan.archive.message,
        plan.archive.edit,
        plan.qr_revision_floor.context("QR floor")?,
        plan.gemma_generation_floor.context("Gemma floor")?,
    )
    .await?;
    fn snapshot(date: i64, n: u64) -> MessageReactionCountUpdated {
        let update:Update=serde_json::from_value(json!({"update_id":996001,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup"},"message_id":MID,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":n}]}})).unwrap();
        let UpdateKind::MessageReactionCount(value) = update.kind else {
            panic!("synthetic snapshot")
        };
        value
    }
    fn event(old: Json) -> MessageReactionUpdated {
        let update:Update=serde_json::from_value(json!({"update_id":996002,"message_reaction":{"chat":{"id":CHAT,"type":"supergroup"},"message_id":MID,"user":{"id":USER,"is_bot":false,"first_name":"fixture"},"date":1700000020,"old_reaction":old,"new_reaction":[{"type":"emoji","emoji":"👍"},{"type":"emoji","emoji":"👍"}]}})).unwrap();
        let UpdateKind::MessageReaction(value) = update.kind else {
            panic!("synthetic event")
        };
        value
    }
    async fn assert_totals(
        native: &turso::Database,
        activation: &Activation,
        expected: (i64, i64),
    ) -> anyhow::Result<()> {
        let mut c = native.connect()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        activation.validate(&tx).await?;
        assert_eq!(activation.reaction_totals(&tx, USER).await?, Some(expected));
        tx.commit().await?;
        Ok(())
    }
    // Orphan snapshot has no authored recipient, then attaches on real archive insert.
    reaction
        .save_message_reaction_count(&snapshot(1700000015, 9), &config())
        .await?;
    assert_totals(&native, &activation, (0, 0)).await?;
    assert_eq!(activation.validate(&conn).await?, 1);
    archive
        .persist_incoming(
            &message_for_actor(
                USER,
                MID,
                None,
                "reaction_fixture",
                Some("reaction fixture message"),
            ),
            &config(),
            None,
        )
        .await?;
    assert_totals(&native, &activation, (9, 0)).await?;
    assert_eq!(activation.validate(&conn).await?, 2);
    // Older event_at is still a valid arrived replacement. Same count replay is no-op.
    reaction
        .save_message_reaction_count(&snapshot(1700000010, 4), &config())
        .await?;
    reaction
        .save_message_reaction_count(&snapshot(1700000010, 4), &config())
        .await?;
    assert_totals(&native, &activation, (4, 0)).await?;
    assert_eq!(activation.validate(&conn).await?, 3);
    reaction
        .save_message_reaction(&event(json!([])), &config())
        .await?;
    reaction
        .save_message_reaction(&event(json!([{"type":"emoji","emoji":"👍"}])), &config())
        .await?;
    assert_totals(&native, &activation, (4, 2)).await?;
    assert_eq!(activation.validate(&conn).await?, 4);
    // A missed raw snapshot hook cannot commit through the owner fence.
    let mut c = native.connect()?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    tx.execute("UPDATE telegram_message_reaction_counts SET total_count=99 WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MID))).await?;
    assert!(
        personal_words::ensure_current(&tx, Some(&activation))
            .await
            .is_err()
    );
    assert!(gate.require_live_owner_snapshot(&tx).await.is_err());
    tx.rollback().await?;
    assert_totals(&native, &activation, (4, 2)).await?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .await?;
    tx.execute("UPDATE telegram_message_reactions SET old_reactions='[]' WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MID))).await?; // exact no-op
    personal_words::ensure_current(&tx, Some(&activation)).await?;
    tx.execute("UPDATE telegram_message_reactions SET old_reactions='[{\"type\":\"paid\"}]' WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MID))).await?;
    assert!(
        personal_words::ensure_current(&tx, Some(&activation))
            .await
            .is_err()
    );
    tx.rollback().await?;
    assert_eq!(activation.validate(&conn).await?, 4);
    publisher.refresh().await?;
    drop(c);
    drop(conn);
    drop(archive);
    drop(reaction);
    drop(reader);
    drop(publisher);
    drop(gate);
    drop(activation);
    drop(native);
    drop(proof);
    let native = database(projected_file).await;
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &witness,
            &approved,
            &receipt_sha,
            &receipt_bytes,
            prior
        )
        .await
        .is_err()
    );
    let mut relabel = envelope;
    relabel["version"] = json!(4);
    let wrong = directory.join("reaction-witness-wrong.json");
    std::fs::write(&wrong, serde_json::to_vec(&relabel)?)?;
    assert!(
        readiness::reopen_durable_projection_mode(
            native.clone(),
            pin.clone(),
            &out,
            &ready,
            &wrong,
            &hash(&wrong),
            &receipt_sha,
            &receipt_bytes,
            prior
        )
        .await
        .is_err()
    );
    let reopened = readiness::reopen_durable_projection_mode(
        native.clone(),
        pin,
        &out,
        &ready,
        &witness,
        &approved,
        &receipt_sha,
        &receipt_bytes,
        mode,
    )
    .await?;
    let gate = reopened
        .open_revision_current()
        .await?
        .qualified_writer_gate(CHAT)
        .await?;
    let activation = gate
        .personal_activation()
        .context("missing reopened V5 reaction owner")?;
    assert_totals(&native, &activation, (4, 2)).await?;
    assert_eq!(activation.validate(&native.connect()?).await?, 4);
    // Deliberately commit a raw source bypass on this disposable owner only.
    // Both live read/projection admission must refuse stale facts afterwards.
    let conn = native.connect()?;
    conn.execute("UPDATE telegram_message_reaction_counts SET total_count=99 WHERE chat_id=?1 AND message_id=?2",(CHAT,i64::from(MID))).await?;
    assert!(activation.validate(&conn).await.is_err());
    assert!(gate.current().await.is_err());
    assert!(reopened.open_revision_current().await.is_err());
    Ok(())
}
