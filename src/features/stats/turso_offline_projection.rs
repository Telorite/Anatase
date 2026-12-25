//! Offline benchmark only. No Activation or serving admission in this module.
use super::*;
use crate::db::personal_words::offline_projection::{self as facts, FactsProof};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BuildReport {
    format: String,
    runtime_admission: bool,
    spec_sha256: String,
    index_report_sha256: String,
    snapshot_id: String,
    capture_seq: i64,
    scope_chat_id: i64,
    materialization_ms: u128,
    main: FilePin,
    wal: Option<FilePin>,
    facts: FactsProof,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageReport {
    format: String,
    runtime_admission: bool,
    writable_target_supported: bool,
    approved_pins_sha256: String,
    baseline_rows: usize,
    baseline_batches: usize,
    table_counts: BTreeMap<String, usize>,
    foreign_keys: usize,
    serial_floors: usize,
    observation_allocator_verified: bool,
    authored_overlay_objects: usize,
    main: FilePin,
    wal: Option<FilePin>,
}
fn new_private_file(path: &Path, owner: u32) -> Result<File> {
    let parent = path.parent().context("missing private parent")?;
    let m = fs::symlink_metadata(parent)?;
    ensure!(
        path.is_absolute()
            && parent.canonicalize()? == parent
            && m.is_dir()
            && m.uid() == owner
            && m.mode() & 0o077 == 0
            && !exists(path)?,
        "new private output required"
    );
    Ok(fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}
fn copy_new(src: &Path, dst: &Path) -> Result<()> {
    let mut dst_file = new_private_file(dst, private_file(src)?.uid())?;
    std::io::copy(&mut File::open(src)?, &mut dst_file)?;
    dst_file.sync_all()?;
    Ok(())
}
fn pair(path: &Path) -> Result<(FilePin, Option<FilePin>)> {
    ensure!(
        !exists(&sidecar(path, "-shm"))? && !exists(&sidecar(path, "-journal"))?,
        "unexpected sidecar"
    );
    let w = sidecar(path, "-wal");
    Ok((fp(path)?, exists(&w)?.then(|| fp(&w)).transpose()?))
}
fn separate(a: &Path, b: &Path) -> Result<()> {
    let a = private_file(a)?;
    let b = private_file(b)?;
    ensure!(
        (a.dev(), a.ino()) != (b.dev(), b.ino()),
        "aliased offline copy"
    );
    Ok(())
}
pub(super) async fn build(
    i: &Inputs,
    spec: &Spec,
    index: &IndexInputs,
    snapshot: &str,
    capture: i64,
    profile: PgLexicalProfile,
) -> Result<()> {
    ensure!(
        std::env::var("ANATASE_OFFLINE_PROJECTION_ACK")?
            == "new-private-disposable-projection-only",
        "separate projection write acknowledgment required"
    );
    let dest = env_path("ANATASE_OFFLINE_PROJECTION_TARGET")?;
    let report_path = env_path("ANATASE_OFFLINE_PROJECTION_BUILD_REPORT")?;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        ensure!(
            !exists(&sidecar(&dest, suffix))?,
            "projection output already exists"
        );
    }
    ensure!(
        !exists(&report_path)?
            && !["", "-wal", "-shm", "-journal"]
                .iter()
                .any(|s| report_path == sidecar(&dest, s)),
        "projection report output already exists or aliases output"
    );
    copy_new(&index.target, &dest)?;
    if index.report.wal.is_some() {
        copy_new(&sidecar(&index.target, "-wal"), &sidecar(&dest, "-wal"))?;
    }
    file_pair_bytes(&dest, &index.report.main, &index.report.wal)?;
    let started = Instant::now();
    let p = {
        let db = Builder::new_local(dest.to_str().context("invalid path")?)
            .experimental_multiprocess_wal(false)
            .build()
            .await?;
        let mut conn = db.connect()?;
        facts::materialize(&mut conn, spec.scope_chat_id, profile).await?
    };
    let materialization_ms = started.elapsed().as_millis();
    let (main, wal) = pair(&dest)?;
    let report = BuildReport {
        format: "anatase-offline-projection-build-v1".into(),
        runtime_admission: false,
        spec_sha256: i.approved_spec_sha.clone(),
        index_report_sha256: index.report_sha.clone(),
        snapshot_id: snapshot.into(),
        capture_seq: capture,
        scope_chat_id: spec.scope_chat_id,
        materialization_ms,
        main,
        wal,
        facts: p,
    };
    let mut file = new_private_file(&report_path, private_file(&dest)?.uid())?;
    serde_json::to_writer(&mut file, &report)?;
    file.sync_all()?;
    file_pair_bytes(&dest, &report.main, &report.wal)?;
    println!(
        "offline_projection_build rows={} lexical_rows={} activity_rows={} reaction_rows={} materialization_ms={} runtime_admission=false",
        report.facts.rows_scanned,
        report.facts.lexical_rows,
        report.facts.activity_rows,
        report.facts.reaction_rows,
        materialization_ms
    );
    Ok(())
}
async fn projected_rank(
    conn: &Connection,
    chat: i64,
    k: i64,
    ascending: bool,
    window: Option<ReportWindow>,
) -> Result<Vec<TopMessage>> {
    if window.is_none() && k > 0 {
        if let Some(rows) =
            ranked_alltime_projection_rows(conn, chat, usize::try_from(k)?, ascending).await?
        {
            println!("offline_projection_route rank=projected");
            return Ok(rows);
        }
        println!("offline_projection_route rank=unsafe_source_raw_fallback");
    } else {
        println!("offline_projection_route rank=raw_window_or_empty");
    }
    ranked_message_users_current(conn, chat, k, ascending, window).await
}
async fn projected_personal(
    conn: &Connection,
    chat: i64,
    user: i64,
    as_of: DateTime<Utc>,
    stops: &[String],
) -> Result<Personal> {
    ensure!(
        user_has_scope(conn, chat, user).await?
            && resolve_user_id_current(conn, chat, None, Some(user), as_of).await? == Some(user),
        "actor scope mismatch"
    );
    let details = user_detail_facts_current(conn, chat, user, as_of, false, false).await?;
    let summary = match facts::personal_activity(conn, chat, user).await? {
        Some(s) => s,
        None => {
            println!("offline_projection_route personal_reactions=unsafe_source_raw_fallback");
            user_activity_current(conn, chat, user, false).await?
        }
    };
    let bag = PersonalWordCounts(facts::personal_counts(conn, chat, user, stops).await?)
        .stable_utf8_rank(usize::MAX);
    let display = bag
        .iter()
        .take(USER_TOP_WORDS_LIMIT as usize)
        .cloned()
        .collect();
    let post_comments_fallback =
        if needs_post_comment_fallback(&summary.activity, details.cached_stats.as_ref()) {
            Some(user_post_comments_current(conn, chat, user).await?)
        } else {
            None
        };
    let report = assemble_user_report(UserReportFacts {
        user_id: user,
        profile: details.profile,
        member: details.member,
        moderation: details.moderation,
        cached: details.cached_stats,
        membership_context: details.membership,
        summary,
        top_words: display,
        comments: false,
        post_comments_fallback,
    });
    Ok(Personal {
        report,
        bag,
        legacy_rank_diff: false,
    })
}
async fn queries(
    base: &Connection,
    proj: &Connection,
    chat: i64,
    as_of: DateTime<Utc>,
    profile: PgLexicalProfile,
) -> Result<()> {
    use crate::features::stats::service::STATS_TOP_LIMIT;
    let rank = compare_index_vec(
        "projection_topmsg_full",
        || ranked_message_users_current(base, chat, i64::MAX, false, None),
        || projected_rank(proj, chat, i64::MAX, false, None),
    )
    .await?;
    for (label, k, asc) in [
        ("projection_bottommsg_full", i64::MAX, true),
        ("projection_topmsg_k", STATS_TOP_LIMIT, false),
        ("projection_bottommsg_k", STATS_TOP_LIMIT, true),
    ] {
        compare_index_vec(
            label,
            || ranked_message_users_current(base, chat, k, asc, None),
            || projected_rank(proj, chat, k, asc, None),
        )
        .await?;
    }
    for (label, days) in [
        ("projection_rolling_1d", 1),
        ("projection_rolling_7d", 7),
        ("projection_rolling_30d", 30),
    ] {
        let w = repo::rolling_ranking_window_at(
            as_of,
            0,
            RankingLookback::from_days(days).context("bad lookback")?,
        )?;
        compare_index_vec(
            label,
            || ranked_message_users_current(base, chat, i64::MAX, false, Some(w)),
            || projected_rank(proj, chat, i64::MAX, false, Some(w)),
        )
        .await?;
    }
    let mut cases = 7usize;
    for (full, k_label, term) in [
        (
            "projection_topword_ru_full",
            "projection_topword_ru_k",
            "линукс",
        ),
        (
            "projection_topword_latin_full",
            "projection_topword_latin_k",
            "linux",
        ),
        (
            "projection_topword_phrase_full",
            "projection_topword_phrase_k",
            "не знаю",
        ),
        (
            "projection_topword_yo_full",
            "projection_topword_yo_k",
            "ёж",
        ),
        (
            "projection_topword_absent_full",
            "projection_topword_absent_k",
            "anataseofflinefixturesentinel",
        ),
    ] {
        for (label, k) in [(full, i64::MAX), (k_label, STATS_TOP_LIMIT)] {
            compare_index_vec(
                label,
                || top_word_users_current(base, chat, term, k, profile),
                || top_word_users_projection_rows(proj, chat, term, k, profile),
            )
            .await?;
            cases += 1;
        }
    }
    let sample = sample_users(&rank);
    ensure!(!sample.is_empty(), "empty actor sample");
    let stops = USER_TOP_WORD_STOP_WORDS
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
    let mut totals = [0u128; 4];
    let mut words = 0usize;
    let mut corpus = None;
    for user in &sample {
        let (a, t1) = measured(native_personal(base, chat, *user, as_of, &stops, profile)).await;
        let (b, t2) = measured(projected_personal(proj, chat, *user, as_of, &stops)).await;
        let (ar, t3) = measured(native_personal(base, chat, *user, as_of, &stops, profile)).await;
        let (br, t4) = measured(projected_personal(proj, chat, *user, as_of, &stops)).await;
        let (a, b, ar, br) = (a?, b?, ar?, br?);
        ensure!(
            a.bag == b.bag
                && a.bag == ar.bag
                && b.bag == br.bag
                && same_report(&a.report, &b.report)
                && same_report(&a.report, &ar.report)
                && same_report(&b.report, &br.report),
            "projected personal mismatch"
        );
        for (s, n) in totals.iter_mut().zip([t1, t2, t3, t4]) {
            *s += n;
        }
        words += a.bag.len();
        cases += 1;
        if corpus.is_none() {
            corpus = a
                .bag
                .iter()
                .find(|(w, _)| !w.is_empty() && w.chars().all(char::is_alphanumeric))
                .map(|(w, _)| w.clone());
        }
    }
    println!(
        "offline_projection class=me_scoped sampled_actors={} full_history=true bag_total={words} exact_dto=true baseline_first_total_ms={} projection_first_total_ms={} baseline_repeat_total_ms={} projection_repeat_total_ms={}",
        sample.len(),
        totals[0],
        totals[1],
        totals[2],
        totals[3]
    );
    if let Some(term) = corpus {
        for (label, k) in [
            ("projection_topword_corpus_full", i64::MAX),
            ("projection_topword_corpus_k", STATS_TOP_LIMIT),
        ] {
            compare_index_vec(
                label,
                || top_word_users_current(base, chat, &term, k, profile),
                || top_word_users_projection_rows(proj, chat, &term, k, profile),
            )
            .await?;
            cases += 1;
        }
    }
    println!("offline_projection_summary cases={cases} mismatch_cases=0 runtime_admission=false");
    Ok(())
}
pub(super) async fn compare(
    i: &Inputs,
    spec: &Spec,
    audit: &Audit,
    index: &IndexInputs,
    snapshot: &str,
    capture: i64,
    profile: PgLexicalProfile,
) -> Result<()> {
    let target = env_path("ANATASE_OFFLINE_PROJECTION_TARGET")?;
    let bp = env_path("ANATASE_OFFLINE_PROJECTION_BUILD_REPORT")?;
    let bs = std::env::var("ANATASE_OFFLINE_PROJECTION_BUILD_SHA256")?;
    let sp = env_path("ANATASE_OFFLINE_PROJECTION_STORAGE_REPORT")?;
    let ss = std::env::var("ANATASE_OFFLINE_PROJECTION_STORAGE_SHA256")?;
    let b: BuildReport = pinned_json(&bp, &bs, 65536)?;
    let s: StorageReport = pinned_json(&sp, &ss, 65536)?;
    ensure!(
        b.format == "anatase-offline-projection-build-v1"
            && !b.runtime_admission
            && b.spec_sha256 == i.approved_spec_sha
            && b.index_report_sha256 == index.report_sha
            && b.snapshot_id == snapshot
            && b.capture_seq == capture
            && b.scope_chat_id == spec.scope_chat_id,
        "projection build binding mismatch"
    );
    ensure!(
        s.format == "anatase-offline-stats-projection-storage-v1"
            && !s.runtime_admission
            && !s.writable_target_supported
            && s.approved_pins_sha256 == spec.post_floor_pins_sha256
            && s.baseline_rows == audit.rows
            && s.baseline_batches == audit.batches
            && s.table_counts == audit.table_counts
            && s.foreign_keys == audit.foreign_keys
            && s.serial_floors == audit.serial_floors
            && s.observation_allocator_verified
            && s.authored_overlay_objects == 6
            && s.main == b.main
            && s.wal == b.wal,
        "projection storage proof mismatch"
    );
    separate(&target, &index.target)?;
    separate(&target, &i.target)?;
    file_pair_bytes(&target, &b.main, &b.wal)?;
    let result=async {
        let verify_start=Instant::now();
        {let db=Builder::new_local(target.to_str().context("invalid path")?).experimental_multiprocess_wal(false).read_only(true).build().await?;let mut conn=db.connect()?;let verified=facts::independently_verify(&mut conn,spec.scope_chat_id,profile).await?;ensure!(verified==b.facts,"full recomputation differs");}
        let bytes=b.main.bytes.checked_add(b.wal.as_ref().map_or(0,|w|w.bytes)).context("projection size overflow")?;let indexed=index.report.main.bytes.checked_add(index.report.wal.as_ref().map_or(0,|w|w.bytes)).context("index size overflow")?;
        println!("offline_projection_phase full_original_rows_reconciled=true all_materialized_rows_verified=true source_rows={} index_bytes={indexed} projection_bytes={bytes} materialization_ms={} verification_ms={}",b.facts.rows_scanned,b.materialization_ms,verify_start.elapsed().as_millis());
        let base=TursoRankings::from_audited_snapshot(&index.target,spec.scope_chat_id,snapshot,capture)?;let proj=TursoRankings::from_audited_snapshot(&target,spec.scope_chat_id,snapshot,capture)?;
        let tables=["telegram_messages","telegram_user_profiles","telegram_chat_member_snapshots","telegram_message_reaction_counts","telegram_message_reactions","telegram_chat_users","telegram_username_aliases","post_comment_jobs"];
        let(_bd,bc)=base.open(&tables).await?;let(_pd,pc)=proj.open(&tables).await?;
        queries(&bc,&pc,spec.scope_chat_id,spec.as_of,profile).await?;name_diagnostic::diagnose(&bc,&pc,spec.scope_chat_id,true).await?;bc.execute("COMMIT",()).await?;pc.execute("COMMIT",()).await?;Ok(())
    }.await;
    file_pair_bytes(&target, &b.main, &b.wal)?;
    ensure!(
        fp(&bp)?.sha256 == bs && fp(&sp)?.sha256 == ss,
        "projection evidence changed"
    );
    result
}
