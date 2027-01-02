//! Repository persistence-only differential. No ASR/network provider, MCP,
//! public dispatcher, bot, external listener, or existing database rows.
use super::*;
use crate::features::voice::types::{
    AsrSegment, CleanTranscript, TranscriptChapter, TranscriptRenderMode,
};
use serde_json::json;
use std::sync::atomic::{AtomicI64, Ordering};

const CHAT: i64 = -1004242;
const FILE: &str = "synthetic-receipt-file";
const CLOCK_NS: i64 = 1_767_225_900_123_456_789;
const MIDS: [i32; 2] = [880001, 880002];

async fn isolated_pg() -> Result<PgPool> {
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.username() == "shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none(),
        "isolated synthetic PG oracle required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect(&url)
        .await?;
    let meta:(i32,String,String,String)=sqlx::query_as("SELECT current_setting('server_version_num')::integer,current_setting('server_encoding'),datcollate,pg_database_collation_actual_version(oid) FROM pg_database WHERE datname=current_database()").fetch_one(&pool).await?;
    ensure!(
        meta == (160014, "UTF8".into(), "en_US.utf8".into(), "2.36".into()),
        "unexpected pinned PG profile"
    );
    ensure!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.voice_transcription_jobs') IS NULL"
        )
        .fetch_one(&pool)
        .await?,
        "fresh synthetic fixture required"
    );
    // Only a per-session temporary table. Even if the one pooled connection
    // dies, there is no persistent voice table and no public search path.
    sqlx::query("SET search_path = pg_temp, pg_catalog")
        .execute(&pool)
        .await?;
    for (index, ddl) in [
        include_str!("../../../../../migrations/20260701150000_voice_transcription_jobs.sql"),
        include_str!(
            "../../../../../migrations/20260802100000_durable_voice_transcription_jobs.sql"
        ),
        include_str!("../../../../../migrations/20260802130000_voice_delivery_certainty.sql"),
        include_str!("../../../../../migrations/20260906100000_voice_shadow_asr.sql"),
        include_str!("../../../../../migrations/20261213170000_voice_failure_count.sql"),
        include_str!("../../../../../migrations/20261222170000_voice_preview_delivery_fence.sql"),
        include_str!("../../../../../migrations/20261222193000_voice_document_delivery_fence.sql"),
    ]
    .into_iter()
    .enumerate()
    {
        let ddl = if index == 0 {
            ddl.replace(
                "create table if not exists voice_transcription_jobs",
                "create temporary table voice_transcription_jobs",
            )
        } else {
            ddl.replace(
                "public.voice_transcription_jobs",
                "pg_temp.voice_transcription_jobs",
            )
        };
        // DDL input is exclusively the seven compile-time included source
        // migrations above, with fixed literal substitutions; no caller or
        // environment-provided identifier or SQL text reaches this statement.
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&pool)
            .await?;
    }
    ensure!(sqlx::query_scalar::<_,bool>("SELECT c.relpersistence='t' AND c.relnamespace=pg_my_temp_schema() FROM pg_class c WHERE c.oid=to_regclass('voice_transcription_jobs')").fetch_one(&pool).await?,"fixture relation not temporary");
    Ok(pool)
}
async fn prepare_native(
    path: &Path,
    clock: Arc<AtomicI64>,
) -> Result<(turso::Database, TursoVoiceRepository)> {
    let db = turso::Builder::new_local(path.to_str().context("synthetic path")?)
        .experimental_multiprocess_wal(false)
        .build()
        .await?;
    {
        let c = db.connect()?;
        c.execute(&native_voice_jobs_v3_ddl(), ()).await?;
        for ddl in NATIVE_VOICE_INDEXES {
            c.execute(ddl, ()).await?;
        }
    }
    let repo = TursoVoiceRepository::from_database_with_clock(db.clone(), &[CHAT], 0, move || {
        DateTime::from_timestamp_nanos(clock.load(Ordering::SeqCst))
    })
    .await?;
    Ok((db, repo))
}
fn media(mid: i32) -> VoiceMedia {
    VoiceMedia {
        chat_id: CHAT,
        message_id: mid,
        user_id: Some(900000001),
        kind: VoiceMediaKind::Voice,
        file_id: "synthetic-original-file".into(),
        file_unique_id: Some("synthetic-original-unique".into()),
        duration_sec: Some(20),
        file_size: Some(1000),
        mime_type: Some("audio/ogg".into()),
    }
}
fn payload(edge: bool) -> (AsrTranscript, Vec<AsrTranscript>, CleanupResult) {
    let values = if edge {
        vec![
            0.1f32,
            1.0 / 3.0,
            -0.0,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            f32::MAX,
            f32::NAN,
            f32::INFINITY,
        ]
    } else {
        vec![0.0, 0.5, 1.0, 2.0]
    };
    let segments = values
        .iter()
        .map(|&v| AsrSegment {
            start_sec: v,
            end_sec: v,
            text: "synthetic segment".into(),
        })
        .collect::<Vec<_>>();
    let transcript = AsrTranscript {
        provider: "fixture-provider".into(),
        model: "fixture-model".into(),
        request_id: None,
        text: "synthetic spoken text".into(),
        segments,
        raw_json: json!({"nested":[-0.0,0.1,1e-20,1e20,9007199254740993_u64,u64::MAX,null],"unicode":"ё"}),
    };
    let alternatives = vec![transcript.clone()];
    let chapters = values
        .iter()
        .map(|&v| TranscriptChapter {
            title: "synthetic chapter".into(),
            start_sec: v,
            end_sec: Some(v),
            text: "synthetic cleaned text".into(),
        })
        .collect();
    let cleanup = CleanupResult {
        provider: "fixture-cleanup".into(),
        model: "fixture-cleanup-model".into(),
        transcript: CleanTranscript {
            mode: TranscriptRenderMode::Chapters,
            text: "synthetic cleanup".into(),
            chapters,
            short_summary: None,
        },
    };
    (transcript, alternatives, cleanup)
}
async fn drive(repo: &impl VoiceJobRepository, media: &VoiceMedia, edge: bool) -> Result<i64> {
    let id = repo
        .enqueue_voice_job(media)
        .await?
        .context("enqueue fixture")?;
    let job = repo.claim_voice_job(id).await?.context("claim fixture")?;
    ensure!(
        repo.begin_voice_preview(&job).await? && repo.save_progress_message(&job, 77).await?,
        "synthetic preview fence"
    );
    ensure!(
        repo.mark_voice_job_phase(&job, VoiceJobPhase::Downloading)
            .await?
            && repo
                .mark_voice_job_phase(&job, VoiceJobPhase::Transcribing)
                .await?,
        "synthetic phase"
    );
    let (transcript, alternatives, cleanup) = payload(edge);
    ensure!(
        repo.save_asr_result(&job, &transcript, &alternatives)
            .await?,
        "save ASR fixture"
    );
    ensure!(
        repo.mark_voice_job_phase(&job, VoiceJobPhase::Cleaning)
            .await?
            && repo
                .mark_voice_job_phase(&job, VoiceJobPhase::Delivering)
                .await?,
        "synthetic cleanup phase"
    );
    if edge {
        ensure!(
            repo.begin_voice_file(&job).await?
                && repo
                    .resolve_voice_file(
                        &job,
                        VoiceFileOutcome::Confirmed {
                            message_id: 78,
                            file_id: FILE
                        }
                    )
                    .await?,
            "synthetic document fence"
        );
    }
    ensure!(
        repo.save_voice_result(&job, &cleanup, "<b>synthetic</b>", edge.then_some(FILE))
            .await?,
        "save final fixture"
    );
    ensure!(
        !repo
            .save_asr_result(&job, &transcript, &alternatives)
            .await?
            && !repo
                .save_voice_result(&job, &cleanup, "<b>synthetic</b>", edge.then_some(FILE))
                .await?,
        "stale job mutation after commit"
    );
    Ok(id)
}
#[derive(sqlx::FromRow)]
struct Difference {
    field: String,
    equal: bool,
    byte_equal: bool,
    pg_bytes: i32,
    native_pg_bytes: i32,
}
async fn compare(
    pool: &PgPool,
    c: &turso::Connection,
    pg_id: i64,
    native_id: i64,
) -> Result<Vec<Difference>> {
    let mut rows=c.query("SELECT segments_json,raw_asr_json,asr_alternatives_json,chapters_json,status,full_text_delivery_state,full_text_message_id,created_at,updated_at,processing_started_at,lease_expires_at FROM voice_transcription_jobs WHERE id=?",(native_id,)).await?;
    let r = rows.next().await?.context("synthetic native row")?;
    let segments = r.get::<String>(0)?;
    let raw = r.get::<String>(1)?;
    let alternatives = r.get::<String>(2)?;
    let chapters = r.get::<String>(3)?;
    ensure!(r.get::<String>(4)? == "sent", "native final status");
    let stage = r.get::<Option<String>>(5)?;
    let receipt = r.get::<Option<i64>>(6)?;
    let pg:(String,Option<String>,Option<i32>,bool,bool)=sqlx::query_as("SELECT status,full_text_delivery_state,full_text_message_id,processing_started_at IS NULL,lease_expires_at IS NULL FROM voice_transcription_jobs WHERE id=$1").bind(pg_id).fetch_one(pool).await?;
    ensure!(
        pg == (
            String::from("sent"),
            stage,
            receipt.map(i32::try_from).transpose()?,
            true,
            true
        ),
        "typed receipt/state parity"
    );
    for i in [7, 8] {
        ensure!(
            r.get::<String>(i)? == "2026-01-01 00:05:00.123456+00:00",
            "native normalized clock expected microseconds"
        );
    }
    for i in [9, 10] {
        ensure!(
            r.get::<Option<String>>(i)?.is_none(),
            "native final lease state"
        );
    }
    // Compare the actual persisted PG JSONB and actual native stored TEXT
    // re-materialized by the same PG engine. Numeric equality and encoded
    // byte equality are deliberately separate. No rounding or lossy Value
    // round-trip for the comparator itself.
    let result=sqlx::query_as::<_,Difference>(r#"SELECT field,pg_value IS NOT DISTINCT FROM native_value AS equal,convert_to(pg_value::text,'UTF8') IS NOT DISTINCT FROM convert_to(native_value::text,'UTF8') AS byte_equal,octet_length(pg_value::text) AS pg_bytes,octet_length(native_value::text) AS native_pg_bytes FROM voice_transcription_jobs j CROSS JOIN LATERAL (VALUES ('segments_json',j.segments_json,($2::text)::jsonb),('raw_asr_json',j.raw_asr_json,($3::text)::jsonb),('asr_alternatives_json',j.asr_alternatives_json,($4::text)::jsonb),('chapters_json',j.chapters_json,($5::text)::jsonb)) v(field,pg_value,native_value) WHERE j.id=$1 ORDER BY field"#).bind(pg_id).bind(&segments).bind(&raw).bind(&alternatives).bind(&chapters).fetch_all(pool).await?;
    ensure!(
        result.len() == 4 && rows.next().await?.is_none(),
        "synthetic result cardinality"
    );
    Ok(result)
}

/// Known source-level suspected regression: do not mark as passing until the
/// actual repository persistence differential passes on the pinned oracle.
#[tokio::test]
#[ignore = "requires fresh pinned local PostgreSQL 16 synthetic oracle"]
async fn actual_voice_save_result_numeric_precision() -> Result<()> {
    let pool = isolated_pg().await?;
    let dir = tempfile::tempdir()?;
    let clock = Arc::new(AtomicI64::new(CLOCK_NS));
    let (db, native) =
        prepare_native(&dir.path().join("synthetic-voice.db"), clock.clone()).await?;
    let c = db.connect()?;
    let mut mismatch = 0;
    for (index, mid) in MIDS.into_iter().enumerate() {
        let media = media(mid);
        let edge = index == 1;
        let p = drive(&pool, &media, edge).await?;
        let n = drive(&native, &media, edge).await?;
        for observed in compare(&pool, &c, p, n).await? {
            eprintln!(
                "synthetic voice precision case={index} field={} numeric_equal={} byte_equal={} pg_bytes={} native_pg_bytes={}",
                observed.field,
                observed.equal,
                observed.byte_equal,
                observed.pg_bytes,
                observed.native_pg_bytes
            );
            mismatch += usize::from(!observed.equal || !observed.byte_equal);
        }
    }
    // Lease predicate at fixed precision: PG's oracle evaluates the same
    // strict inequality with bound timestamptz, native repository uses its
    // injected clock. Exact equality cannot save; preceding microsecond can.
    let lease_id = native
        .enqueue_voice_job(&media(880003))
        .await?
        .context("lease fixture enqueue")?;
    let job = native
        .claim_voice_job(lease_id)
        .await?
        .context("lease fixture claim")?;
    ensure!(
        native.begin_voice_preview(&job).await? && native.save_progress_message(&job, 79).await?,
        "lease fixture preview fence"
    );
    ensure!(
        native
            .mark_voice_job_phase(&job, VoiceJobPhase::Transcribing)
            .await?,
        "lease fixture phase"
    );
    let mut rows = c
        .query(
            "SELECT lease_expires_at FROM voice_transcription_jobs WHERE id=?",
            (lease_id,),
        )
        .await?;
    let deadline =
        parse_canonical_timestamp(&rows.next().await?.context("lease row")?.get::<String>(0)?)
            .context("lease timestamp")?;
    drop(rows);
    let deadline_ns = deadline
        .timestamp_nanos_opt()
        .context("fixture deadline range")?;
    let (transcript, alternatives, _) = payload(false);
    for (delta, expected) in [(-1_000_i64, true), (0, false)] {
        clock.store(deadline_ns + delta, Ordering::SeqCst);
        let stamp = DateTime::from_timestamp_nanos(deadline_ns + delta);
        let pg_expected: bool = sqlx::query_scalar("SELECT $1::timestamptz > $2::timestamptz")
            .bind(deadline)
            .bind(stamp)
            .fetch_one(&pool)
            .await?;
        ensure!(
            pg_expected == expected
                && native
                    .save_asr_result(&job, &transcript, &alternatives)
                    .await?
                    == expected,
            "fixed microsecond lease boundary mismatch"
        );
    }
    pool.close().await;
    ensure!(
        mismatch == 0,
        "{mismatch} persisted voice JSON fields differ from canonical PG JSONB"
    );
    Ok(())
}
