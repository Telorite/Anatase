//! Operator-invoked ignored oracle for an independently pinned local
//! post-floor archive copy. Never linked into production. No provider,
//! router, auth, database migrations, writer activation or raw DTO output.
use super::*;
use crate::features::stats::{
    repo,
    service::{
        USER_TOP_WORDS_LIMIT, UserReportFacts, assemble_user_report, needs_post_comment_fallback,
    },
    stop_words::USER_TOP_WORD_STOP_WORDS,
    types::{PersonalWordOrder, RankingLookback, UserStatsReportData},
};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};
use std::{
    fs::{self, File},
    future::Future,
    io::{BufRead, BufReader, ErrorKind, Read},
    str::FromStr,
    time::Instant,
};

// Only the explicitly selected one-chat, nonmoderation/noncomment archive
// read contract. These opt-ins are not a production config or serving mode.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    format: String,
    scope_chat_id: i64,
    as_of: DateTime<Utc>,
    pg_socket: PathBuf,
    pg_socket_private_parent: PathBuf,
    pg_database: String,
    pg_database_oid: i64,
    pg_libc: String,
    post_floor_pins_sha256: String,
    post_floor_audit_sha256: String,
}
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct FilePin {
    sha256: String,
    bytes: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoragePins {
    format: String,
    snapshot: FilePin,
    native_manifest: FilePin,
    sequences: FilePin,
    floor_report: FilePin,
    main: FilePin,
    wal: Option<FilePin>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Audit {
    format: String,
    writable_target_supported: bool,
    approved_pins_sha256: String,
    rows: usize,
    batches: usize,
    table_counts: BTreeMap<String, usize>,
    foreign_keys: usize,
    serial_floors: usize,
    observation_allocator_verified: bool,
}
struct Inputs {
    spec: PathBuf,
    pins: PathBuf,
    audit: PathBuf,
    target: PathBuf,
    snapshot: PathBuf,
    sequences: PathBuf,
    approved_spec_sha: String,
}
fn env_path(name: &str) -> Result<PathBuf> {
    Ok(PathBuf::from(std::env::var(name).map_err(|_| {
        anyhow::anyhow!("required private offline artifact missing")
    })?))
}
fn inputs() -> Result<Inputs> {
    ensure!(
        std::env::var("ANATASE_OFFLINE_STATS_ACK").ok().as_deref()
            == Some("quiescent-pinned-copy-local-read-only"),
        "offline operator acknowledgment required"
    );
    Ok(Inputs {
        spec: env_path("ANATASE_OFFLINE_STATS_SPEC")?,
        pins: env_path("ANATASE_OFFLINE_STATS_PINS")?,
        audit: env_path("ANATASE_OFFLINE_STATS_AUDIT")?,
        target: env_path("ANATASE_OFFLINE_STATS_TARGET")?,
        snapshot: env_path("ANATASE_OFFLINE_STATS_SNAPSHOT")?,
        sequences: env_path("ANATASE_OFFLINE_STATS_SEQUENCES")?,
        approved_spec_sha: std::env::var("ANATASE_OFFLINE_STATS_SPEC_SHA256")
            .map_err(|_| anyhow::anyhow!("independent offline spec pin required"))?,
    })
}
fn private_file(path: &Path) -> Result<fs::Metadata> {
    use std::os::unix::fs::MetadataExt;
    ensure!(
        path.is_absolute() && path.canonicalize()? == path,
        "noncanonical private artifact path"
    );
    let m = fs::symlink_metadata(path)?;
    let parent = fs::symlink_metadata(path.parent().context("missing private parent")?)?;
    ensure!(
        m.file_type().is_file()
            && parent.file_type().is_dir()
            && m.uid() == parent.uid()
            && m.mode() & 0o077 == 0
            && parent.mode() & 0o077 == 0,
        "artifact not private regular file"
    );
    Ok(m)
}
fn hex(hash: impl AsRef<[u8]>) -> String {
    hash.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}
fn valid_sha(h: &str) -> bool {
    h.len() == 64
        && h.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}
fn fp(path: &Path) -> Result<FilePin> {
    let before = private_file(path)?;
    let mut f = File::open(path)?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buf = [0u8; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        size = size
            .checked_add(n as u64)
            .context("artifact length overflow")?;
    }
    ensure!(size == before.len(), "artifact changed during read");
    Ok(FilePin {
        sha256: hex(hash.finalize()),
        bytes: size,
    })
}
fn pinned_json<T: serde::de::DeserializeOwned>(path: &Path, digest: &str, max: u64) -> Result<T> {
    ensure!(
        valid_sha(digest) && private_file(path)?.len() <= max,
        "invalid artifact pin or size"
    );
    let bytes = fs::read(path)?;
    ensure!(
        hex(Sha256::digest(&bytes)) == digest,
        "independent artifact pin mismatch"
    );
    Ok(serde_json::from_slice(&bytes)?)
}
fn sidecar(p: &Path, suffix: &str) -> PathBuf {
    let mut n = p.as_os_str().to_os_string();
    n.push(suffix);
    n.into()
}
fn exists(p: &Path) -> Result<bool> {
    match fs::symlink_metadata(p) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
fn target_bytes(i: &Inputs, p: &StoragePins) -> Result<()> {
    file_pair_bytes(&i.target, &p.main, &p.wal)
}
fn file_pair_bytes(target: &Path, main_pin: &FilePin, wal_pin: &Option<FilePin>) -> Result<()> {
    let wal = sidecar(target, "-wal");
    ensure!(
        !exists(&sidecar(target, "-shm"))?
            && !exists(&sidecar(target, "-journal"))?
            && exists(&wal)? == wal_pin.is_some(),
        "target sidecar inventory mismatch"
    );
    let main = fp(target)?;
    ensure!(main == *main_pin, "target main bytes mismatch");
    if let Some(expected) = wal_pin {
        ensure!(fp(&wal)? == *expected, "target WAL bytes mismatch");
    }
    Ok(())
}
fn validate_socket(spec: &Spec) -> Result<()> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let parent = &spec.pg_socket_private_parent;
    let socket = &spec.pg_socket;
    ensure!(
        parent.is_absolute()
            && parent.canonicalize()? == *parent
            && socket.is_absolute()
            && socket.canonicalize()? == *socket
            && socket.parent() == Some(parent.as_path()),
        "unqualified local socket path"
    );
    let m = fs::symlink_metadata(parent)?;
    ensure!(
        m.is_dir() && m.mode() & 0o077 == 0,
        "socket parent not private"
    );
    ensure!(
        fs::symlink_metadata(socket)?.is_dir()
            && fs::symlink_metadata(socket.join(".s.PGSQL.5432"))?
                .file_type()
                .is_socket(),
        "required local PostgreSQL socket absent"
    );
    Ok(())
}
fn validate_pg_url(spec: &Spec, url: &str) -> Result<()> {
    let parsed = url::Url::parse(url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("localhost")
            && parsed.port().is_none()
            && parsed.path() == format!("/{}", spec.pg_database)
            && parsed.fragment().is_none()
            && parsed.query_pairs().count() == 1
            && parsed
                .query_pairs()
                .any(|(k, v)| k == "host" && Path::new(v.as_ref()) == spec.pg_socket),
        "nonlocal or unpinned source URL"
    );
    Ok(())
}
async fn isolated_pg(spec: &Spec) -> Result<PgPool> {
    validate_socket(spec)?;
    let url = std::env::var("ANATASE_OFFLINE_STATS_PG_URL")
        .map_err(|_| anyhow::anyhow!("local source URL required"))?;
    validate_pg_url(spec, &url)?;
    let opts = PgConnectOptions::from_str(&url)?
        .socket(&spec.pg_socket)
        .port(5432)
        .ssl_mode(PgSslMode::Disable)
        .options([
            ("default_transaction_read_only", "on"),
            ("statement_timeout", "600s"),
        ]);
    ensure!(
        opts.get_socket() == Some(&spec.pg_socket)
            && opts.get_database() == Some(spec.pg_database.as_str()),
        "source socket mismatch"
    );
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await?;
    let mode: String = sqlx::query_scalar("SHOW transaction_read_only")
        .fetch_one(&pool)
        .await?;
    ensure!(mode == "on", "source transaction not read-only");
    let (db, oid): (String, i64) = sqlx::query_as(
        "SELECT current_database(),oid::bigint FROM pg_database WHERE datname=current_database()",
    )
    .fetch_one(&pool)
    .await?;
    ensure!(
        db == spec.pg_database && oid == spec.pg_database_oid,
        "source database identity mismatch"
    );
    Ok(pool)
}
fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_lowercase() || b == b'_' || (i > 0 && b.is_ascii_digit()))
}
async fn verify_source(pool: &PgPool, spec: &Spec, audit: &Audit, capture: i64) -> Result<()> {
    let mode: String = sqlx::query_scalar("SHOW transaction_read_only")
        .fetch_one(pool)
        .await?;
    let (database, oid): (String, i64) = sqlx::query_as(
        "SELECT current_database(),oid::bigint FROM pg_database WHERE datname=current_database()",
    )
    .fetch_one(pool)
    .await?;
    ensure!(
        mode == "on" && database == spec.pg_database && oid == spec.pg_database_oid,
        "source clone or read-only policy changed"
    );
    let watermark:i64=sqlx::query_scalar("SELECT COALESCE(max(change_seq),0)::bigint FROM turso_migration_capture.change_log WHERE table_schema='public'").fetch_one(pool).await?;
    ensure!(watermark == capture, "source capture watermark differs");
    // The independently pinned storage audit already verified every target
    // row against the snapshot. Confirm the same frozen source clone identity,
    // watermark and every selected table's cardinality. Not a new source
    // row-level export or replacement of its earlier exact audit.
    for (table, expected) in &audit.table_counts {
        ensure!(identifier(table), "invalid audited table name");
        let q = format!("SELECT count(*)::bigint FROM public.\"{table}\"");
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(q))
            .fetch_one(pool)
            .await?;
        ensure!(
            usize::try_from(n)? == *expected,
            "source audited table cardinality mismatch"
        );
    }
    Ok(())
}
fn read_header(path: &Path) -> Result<Value> {
    let mut r = BufReader::new(File::open(path)?);
    let mut line = String::new();
    r.read_line(&mut line)?;
    Ok(serde_json::from_str(&line)?)
}

#[derive(Default)]
struct Results {
    cases: usize,
    mismatch_cases: usize,
    query_errors: usize,
    locale_rank_diffs: usize,
}
async fn measured<T>(f: impl Future<Output = Result<T>>) -> (Result<T>, u128) {
    let start = Instant::now();
    let value = tokio::time::timeout(std::time::Duration::from_secs(600), f)
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("offline query timeout")));
    (value, start.elapsed().as_millis())
}
trait AuditRankRow: Eq {
    fn actor(&self) -> i64;
    fn same_metrics(&self, other: &Self) -> bool;
    fn same_profile_fields(&self, other: &Self) -> bool;
}
macro_rules! rank_profile_fields {
    ($a:expr,$b:expr) => {
        ($a).username == ($b).username
            && ($a).first_name == ($b).first_name
            && ($a).last_name == ($b).last_name
            && ($a).is_bot == ($b).is_bot
            && ($a).status == ($b).status
            && ($a).is_admin == ($b).is_admin
            && ($a).is_present == ($b).is_present
    };
}
impl AuditRankRow for TopMessage {
    fn actor(&self) -> i64 {
        self.user_id
    }
    fn same_metrics(&self, o: &Self) -> bool {
        self.messages == o.messages
            && self.replies == o.replies
            && self.media == o.media
            && self.voices == o.voices
            && self.links == o.links
            && self.reactions_received == o.reactions_received
    }
    fn same_profile_fields(&self, o: &Self) -> bool {
        rank_profile_fields!(self, o)
    }
}
impl AuditRankRow for TopWordUserRow {
    fn actor(&self) -> i64 {
        self.user_id
    }
    fn same_metrics(&self, o: &Self) -> bool {
        self.occurrences == o.occurrences && self.messages == o.messages
    }
    fn same_profile_fields(&self, o: &Self) -> bool {
        rank_profile_fields!(self, o)
    }
}
// All class names below are fixed literals; result DTOs never cross stdout.
async fn compare_vec<T: AuditRankRow, F1, F2>(
    results: &mut Results,
    label: &'static str,
    mut pg: impl FnMut() -> F1,
    mut native: impl FnMut() -> F2,
) -> Option<Vec<T>>
where
    F1: Future<Output = Result<Vec<T>>>,
    F2: Future<Output = Result<Vec<T>>>,
{
    let (p1, p1ms) = measured(pg()).await;
    let (n1, n1ms) = measured(native()).await;
    let (p2, p2ms) = measured(pg()).await;
    let (n2, n2ms) = measured(native()).await;
    results.cases += 1;
    match (p1, n1, p2, n2) {
        (Ok(p), Ok(n), Ok(pr), Ok(nr)) => {
            let mismatch =
                p.len().abs_diff(n.len()) + p.iter().zip(&n).filter(|(a, b)| a != b).count();
            let repeat = p != pr || n != nr || pr != nr;
            let p_by_actor = p
                .iter()
                .map(|row| (row.actor(), row))
                .collect::<BTreeMap<_, _>>();
            let n_by_actor = n
                .iter()
                .map(|row| (row.actor(), row))
                .collect::<BTreeMap<_, _>>();
            let duplicate_actor = p_by_actor.len() != p.len() || n_by_actor.len() != n.len();
            let order_mismatch = p
                .iter()
                .zip(&n)
                .filter(|(a, b)| a.actor() != b.actor())
                .count();
            let mut metric_mismatch = 0usize;
            let mut profile_mismatch = 0usize;
            let mut missing_actor = 0usize;
            for (id, a) in &p_by_actor {
                if let Some(b) = n_by_actor.get(id) {
                    metric_mismatch += usize::from(!a.same_metrics(b));
                    profile_mismatch += usize::from(!a.same_profile_fields(b));
                } else {
                    missing_actor += 1;
                }
            }
            let extra_actor = n_by_actor
                .keys()
                .filter(|id| !p_by_actor.contains_key(*id))
                .count();
            results.mismatch_cases += usize::from(mismatch != 0 || repeat || duplicate_actor);
            println!(
                "offline_stats class={label} pg_rows={} native_rows={} positional_mismatch={} actor_order_mismatch={order_mismatch} missing_actor_count={missing_actor} extra_actor_count={extra_actor} duplicate_actor={duplicate_actor} same_actor_metrics_mismatch={metric_mismatch} same_actor_profile_mismatch={profile_mismatch} repeat_mismatch={} pg_first_ms={p1ms} native_first_ms={n1ms} pg_repeat_ms={p2ms} native_repeat_ms={n2ms}",
                p.len(),
                n.len(),
                mismatch,
                repeat
            );
            Some(p)
        }
        _ => {
            results.query_errors += 1;
            println!(
                "offline_stats class={label} query_error=true pg_first_ms={p1ms} native_first_ms={n1ms} pg_repeat_ms={p2ms} native_repeat_ms={n2ms}"
            );
            None
        }
    }
}
fn same_profile_report(a: &UserStatsReportData, b: &UserStatsReportData) -> bool {
    a.user.user_id == b.user.user_id
        && a.user.display_name == b.user.display_name
        && a.user.is_bot == b.user.is_bot
        && a.user.status == b.user.status
        && a.user.is_admin == b.user.is_admin
        && a.user.is_present == b.user.is_present
        && a.membership_context == b.membership_context
        && a.username == b.username
        && a.bio == b.bio
        && a.avatar_url == b.avatar_url
        && a.profile_photo_file_id == b.profile_photo_file_id
        && a.profile_photo_file_unique_id == b.profile_photo_file_unique_id
        && a.observed_at == b.observed_at
        && a.moderation.is_none()
        && b.moderation.is_none()
        && a.written_tag == b.written_tag
        && a.first_seen_at == b.first_seen_at
        && a.last_seen_at == b.last_seen_at
        && a.first_message_id == b.first_message_id
        && a.last_message_id == b.last_message_id
        && a.first_seen_days_ago == b.first_seen_days_ago
        && a.last_seen_days_ago == b.last_seen_days_ago
}
fn same_report(a: &UserStatsReportData, b: &UserStatsReportData) -> bool {
    same_profile_report(a, b)
        && a.activity == b.activity
        && a.activity_extras.active_days == b.activity_extras.active_days
        && a.activity_extras.reactions_given == b.activity_extras.reactions_given
        && a.activity_extras.post_comments == b.activity_extras.post_comments
        && a.activity_extras.replies_to_bot == b.activity_extras.replies_to_bot
        && a.top_words == b.top_words
}
struct Personal {
    report: UserStatsReportData,
    bag: Vec<(String, i64)>,
    legacy_rank_diff: bool,
}
async fn pg_personal(
    pool: &PgPool,
    chat: i64,
    user: i64,
    as_of: DateTime<Utc>,
    stops: &[String],
) -> Result<Personal> {
    // /me uses the scoped actor, not a replied-to or global-only profile.
    ensure!(
        repo::resolve_user_id(pool, chat, None, Some(user)).await? == Some(user),
        "PG actor resolution mismatch"
    );
    let profile = repo::user_profile(pool, user).await?;
    let member = repo::chat_member_snapshot(pool, chat, user).await?;
    let mut cached = repo::chat_user_stats(pool, chat, user).await?;
    if let Some(stats) = cached.as_mut() {
        // Anchor only the two age columns to the exact common cutoff;
        // other fields use the existing production read verbatim.
        let ages:(Option<i64>,Option<i64>)=sqlx::query_as("SELECT floor(extract(epoch from($3::timestamptz-first_seen_at))/86400)::bigint,floor(extract(epoch from($3::timestamptz-last_seen_at))/86400)::bigint FROM telegram_chat_users WHERE chat_id=$1 AND telegram_user_id=$2").bind(chat).bind(user).bind(as_of).fetch_one(pool).await?;
        stats.first_seen_days_ago = ages.0;
        stats.last_seen_days_ago = ages.1;
    }
    let summary = repo::user_activity(pool, chat, user, false).await?;
    let bag = repo::user_top_words_with_order(
        pool,
        chat,
        user,
        stops,
        i64::MAX,
        PersonalWordOrder::StableUtf8V1,
    )
    .await?;
    let display = bag
        .iter()
        .take(USER_TOP_WORDS_LIMIT as usize)
        .cloned()
        .collect::<Vec<_>>();
    let legacy = repo::user_top_words(pool, chat, user, stops, USER_TOP_WORDS_LIMIT).await?;
    let membership_context = crate::db::membership::load_membership_context(
        pool,
        chat,
        user,
        member.as_ref().map(|m| m.status.as_str()),
        member.as_ref().map(|m| m.is_present),
    )
    .await?;
    let post_comments_fallback = if needs_post_comment_fallback(&summary.activity, cached.as_ref())
    {
        Some(repo::user_post_comment_count(pool, chat, user).await?)
    } else {
        None
    };
    let report = assemble_user_report(UserReportFacts {
        user_id: user,
        profile,
        member,
        moderation: None,
        cached,
        membership_context,
        summary,
        top_words: display.clone(),
        comments: false,
        post_comments_fallback,
    });
    Ok(Personal {
        report,
        bag,
        legacy_rank_diff: legacy != display,
    })
}
async fn native_personal(
    conn: &Connection,
    chat: i64,
    user: i64,
    as_of: DateTime<Utc>,
    stops: &[String],
    profile: PgLexicalProfile,
) -> Result<Personal> {
    ensure!(
        user_has_scope(conn, chat, user).await?
            && resolve_user_id_current(conn, chat, None, Some(user), as_of).await? == Some(user),
        "native actor outside selected scope"
    );
    let details = user_detail_facts_current(conn, chat, user, as_of, false, false).await?;
    let summary = user_activity_current(conn, chat, user, false).await?;
    let counts = personal_word_counts_current(conn, chat, user, stops, profile).await?;
    let bag = counts.stable_utf8_rank(usize::MAX);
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
fn sample_users(rank: &[TopMessage]) -> Vec<i64> {
    let eligible = rank.iter().filter(|r| r.user_id > 0).collect::<Vec<_>>();
    let n = eligible.len();
    if n == 0 {
        return vec![];
    };
    let mut ids = BTreeSet::new();
    for i in [0, n / 4, n / 2, (n / 4) * 3, n - 1] {
        ids.insert(eligible[i].user_id);
    }
    for select in [
        (|r: &TopMessage| r.reactions_received) as fn(&TopMessage) -> i64,
        |r: &TopMessage| r.voices,
        |r: &TopMessage| r.media,
    ] {
        if let Some(row) = eligible
            .iter()
            .copied()
            .max_by_key(|r| (select(r), std::cmp::Reverse(r.user_id)))
        {
            ids.insert(row.user_id);
        }
    }
    if let Some(pair) = eligible.windows(2).find(|p| p[0].messages == p[1].messages) {
        ids.insert(pair[0].user_id);
        ids.insert(pair[1].user_id);
    }
    ids.into_iter().collect()
}
async fn selected_queries(
    pool: &PgPool,
    conn: &Connection,
    chat: i64,
    as_of: DateTime<Utc>,
    profile: PgLexicalProfile,
) -> Result<Results> {
    let mut r = Results::default();
    let rank = compare_vec(
        &mut r,
        "topmsg_all",
        || repo::top_message_users(pool, chat, i64::MAX),
        || ranked_message_users_current(conn, chat, i64::MAX, false, None),
    )
    .await
    .unwrap_or_default();
    compare_vec(
        &mut r,
        "bottommsg_all",
        || repo::bottom_message_users(pool, chat, i64::MAX),
        || ranked_message_users_current(conn, chat, i64::MAX, true, None),
    )
    .await;
    for (label, days) in [("topmsg_1d", 1), ("topmsg_7d", 7), ("topmsg_30d", 30)] {
        let window = repo::rolling_ranking_window_at(
            as_of,
            0,
            RankingLookback::from_days(days).context("invalid lookback")?,
        )?;
        compare_vec(
            &mut r,
            label,
            || repo::top_message_users_in_window(pool, chat, i64::MAX, window),
            || ranked_message_users_current(conn, chat, i64::MAX, false, Some(window)),
        )
        .await;
    }
    for (label, term) in [
        ("topword_ru", "линукс"),
        ("topword_latin", "linux"),
        ("topword_phrase", "не знаю"),
        ("topword_yo", "ёж"),
        ("topword_absent_probe", "anataseofflinefixturesentinel"),
    ] {
        compare_vec(
            &mut r,
            label,
            || repo::top_word_users(pool, chat, term, i64::MAX),
            || top_word_users_current(conn, chat, term, i64::MAX, profile),
        )
        .await;
    }
    let sample = sample_users(&rank);
    ensure!(
        !sample.is_empty(),
        "no eligible sampled actor in exact scoped ranking"
    );
    println!(
        "offline_stats sampled_actors={} full_rank_actors={} full_history_per_actor=true",
        sample.len(),
        rank.len()
    );
    let stops = USER_TOP_WORD_STOP_WORDS
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
    let mut corpus_term = None;
    let mut me_times = [0u128; 4];
    let mut me_max = [0u128; 4];
    let mut me_terms = [0usize; 2];
    let mut me_mismatches = [0usize; 4];
    let mut me_errors = 0usize;
    let me_samples = sample.len();
    for user in sample {
        let (p, pms) = measured(pg_personal(pool, chat, user, as_of, &stops)).await;
        let (n, nms) = measured(native_personal(conn, chat, user, as_of, &stops, profile)).await;
        let (pr, prms) = measured(pg_personal(pool, chat, user, as_of, &stops)).await;
        let (nr, nrms) = measured(native_personal(conn, chat, user, as_of, &stops, profile)).await;
        r.cases += 1;
        for (index, value) in [pms, nms, prms, nrms].into_iter().enumerate() {
            me_times[index] += value;
            me_max[index] = me_max[index].max(value);
        }
        match (p, n, pr, nr) {
            (Ok(p), Ok(n), Ok(pr), Ok(nr)) => {
                let bag_ok = p.bag == n.bag;
                let dto_ok = same_report(&p.report, &n.report);
                let repeat_ok = p.bag == pr.bag
                    && n.bag == nr.bag
                    && same_report(&p.report, &pr.report)
                    && same_report(&n.report, &nr.report);
                r.mismatch_cases += usize::from(!(bag_ok && dto_ok && repeat_ok));
                r.locale_rank_diffs += usize::from(p.legacy_rank_diff);
                if corpus_term.is_none() {
                    corpus_term = p
                        .bag
                        .iter()
                        .find(|(w, _)| !w.is_empty() && w.chars().all(char::is_alphanumeric))
                        .map(|(w, _)| w.clone());
                }
                me_terms[0] += p.bag.len();
                me_terms[1] += n.bag.len();
                me_mismatches[0] += usize::from(!bag_ok);
                me_mismatches[1] += usize::from(!dto_ok);
                me_mismatches[2] += usize::from(!repeat_ok);
                me_mismatches[3] += usize::from(!same_profile_report(&p.report, &n.report));
            }
            _ => {
                r.query_errors += 1;
                me_errors += 1;
            }
        }
    }
    println!(
        "offline_stats class=me_scoped sampled_actors={me_samples} pg_bag_total={} native_bag_total={} bag_mismatch_count={} dto_mismatch_count={} repeat_mismatch_count={} profile_mismatch_count={} query_errors={me_errors} legacy_locale_rank_diffs={} pg_first_total_ms={} native_first_total_ms={} pg_repeat_total_ms={} native_repeat_total_ms={} pg_first_max_ms={} native_first_max_ms={} pg_repeat_max_ms={} native_repeat_max_ms={}",
        me_terms[0],
        me_terms[1],
        me_mismatches[0],
        me_mismatches[1],
        me_mismatches[2],
        me_mismatches[3],
        r.locale_rank_diffs,
        me_times[0],
        me_times[1],
        me_times[2],
        me_times[3],
        me_max[0],
        me_max[1],
        me_max[2],
        me_max[3]
    );
    if let Some(term) = corpus_term {
        compare_vec(
            &mut r,
            "topword_corpus_token",
            || repo::top_word_users(pool, chat, &term, i64::MAX),
            || top_word_users_current(conn, chat, &term, i64::MAX, profile),
        )
        .await;
    } else {
        println!("offline_stats class=topword_corpus_token unavailable=true");
    }
    Ok(r)
}

#[derive(Copy, Clone)]
enum OfflineMode {
    ComparePg,
    RouteDiagnostic,
    IndexCompare,
    NameCompare,
    ProjectionBuild,
    ProjectionCompare,
    SearchProjectionAudit,
    SearchIndexCapacityAudit,
    SearchSemanticNormAudit,
    SearchIndexScoreRecheck,
}

const INDEX_DDL: &str = "CREATE INDEX native_offline_stats_actor_created ON telegram_messages(chat_id,user_id,created_at)";
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexReport {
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
    index_ddl: String,
    index_build_ms: u128,
    main: FilePin,
    wal: Option<FilePin>,
}
struct IndexInputs {
    target: PathBuf,
    report_path: PathBuf,
    report_sha: String,
    report: IndexReport,
}
fn index_inputs(i: &Inputs, spec: &Spec, audit: &Audit) -> Result<IndexInputs> {
    use std::os::unix::fs::MetadataExt;
    let target = env_path("ANATASE_OFFLINE_STATS_INDEX_TARGET")?;
    let report_path = env_path("ANATASE_OFFLINE_STATS_INDEX_REPORT")?;
    let report_sha = std::env::var("ANATASE_OFFLINE_STATS_INDEX_REPORT_SHA256")?;
    let report: IndexReport = pinned_json(&report_path, &report_sha, 65536)?;
    ensure!(
        report.format == "anatase-offline-stats-index-copy-v1"
            && !report.runtime_admission
            && !report.writable_target_supported
            && report.approved_pins_sha256 == spec.post_floor_pins_sha256
            && report.baseline_rows == audit.rows
            && report.baseline_batches == audit.batches
            && report.table_counts == audit.table_counts
            && report.foreign_keys == audit.foreign_keys
            && report.serial_floors == audit.serial_floors
            && report.observation_allocator_verified
            && report.index_ddl == INDEX_DDL,
        "index artifact proof differs from baseline"
    );
    let original = private_file(&i.target)?;
    let derived = private_file(&target)?;
    ensure!(
        (original.dev(), original.ino()) != (derived.dev(), derived.ino()),
        "index artifact aliases original"
    );
    if report.wal.is_some() && exists(&sidecar(&i.target, "-wal"))? {
        let a = private_file(&sidecar(&i.target, "-wal"))?;
        let b = private_file(&sidecar(&target, "-wal"))?;
        ensure!(
            (a.dev(), a.ino()) != (b.dev(), b.ino()),
            "index WAL aliases original"
        );
    }
    file_pair_bytes(&target, &report.main, &report.wal)?;
    Ok(IndexInputs {
        target,
        report_path,
        report_sha,
        report,
    })
}

// Query plans remain aggregate-only; never print engine plan text, data values,
// query terms or actor IDs. Same exact SQL literals as the measured reader.
async fn plan_classes(
    conn: &Connection,
    label: &'static str,
    sql: &str,
    chat: i64,
    actor: i64,
) -> Result<()> {
    let mut rows = conn
        .query(&format!("EXPLAIN QUERY PLAN {sql}"), (chat, actor))
        .await?;
    let mut count = 0usize;
    let mut scans = 0usize;
    let mut searches = 0usize;
    let mut sorts = 0usize;
    let mut selected_index = 0usize;
    while let Some(row) = rows.next().await? {
        let detail = row.get::<String>(3)?.to_ascii_uppercase();
        count += 1;
        scans += usize::from(detail.contains("SCAN"));
        searches += usize::from(detail.contains("SEARCH"));
        sorts += usize::from(detail.contains("TEMP B-TREE") || detail.contains("TEMP BTREE"));
        selected_index += usize::from(detail.contains("NATIVE_OFFLINE_STATS_ACTOR_CREATED"));
    }
    println!(
        "offline_rank_plan class={label} steps={count} scans={scans} searches={searches} temp_sorts={sorts} candidate_index_uses={selected_index}"
    );
    Ok(())
}
async fn diagnose_rank(conn: &Connection, chat: i64, label: &'static str) -> Result<()> {
    // Distinguish the existing grouped route success, unsafe facts (None),
    // and engine error (Err); in either latter case actual reader uses fold.
    let started = Instant::now();
    let grouped = tokio::time::timeout(
        std::time::Duration::from_secs(600),
        ranked_alltime_grouped(conn, chat, usize::MAX, false, ReactionRankingSource::Legacy),
    )
    .await
    .context("grouped diagnostic timeout")?;
    let grouped_ms = started.elapsed().as_millis();
    let raw_started = Instant::now();
    let (route, rank) = match grouped {
        Ok(Some(rank)) => ("grouped", rank),
        Ok(None) => (
            "unsafe_facts_fallback",
            measured(ranked_message_users_raw(
                conn,
                chat,
                usize::MAX,
                false,
                None,
                ReactionRankingSource::Legacy,
            ))
            .await
            .0?,
        ),
        Err(_) => (
            "grouped_error_fallback",
            measured(ranked_message_users_raw(
                conn,
                chat,
                usize::MAX,
                false,
                None,
                ReactionRankingSource::Legacy,
            ))
            .await
            .0?,
        ),
    };
    let raw_fold_ms = if route == "grouped" {
        0
    } else {
        raw_started.elapsed().as_millis()
    };
    let mut fallbacks = 0usize;
    let mut fallback_ms = 0u128;
    let mut fallback_actor = None;
    for row in &rank {
        let mut profile = conn
            .query(
                "SELECT first_name FROM telegram_user_profiles WHERE telegram_user_id=?",
                (row.user_id,),
            )
            .await?;
        let first = match profile.next().await? {
            Some(r) => r.get::<Option<String>>(0)?,
            None => None,
        };
        ensure!(profile.next().await?.is_none(), "profile not scalar");
        drop(profile);
        if first
            .as_deref()
            .is_none_or(|v| v.is_empty() || v == "пользователь")
        {
            fallbacks += 1;
            fallback_actor = Some(row.user_id);
            // Measure actual implementation over entire matching history.
            let (name, elapsed) = measured(raw_display_name(conn, chat, row.user_id)).await;
            let _ = name?;
            fallback_ms += elapsed;
        }
    }
    println!(
        "offline_rank_route class={label} route={route} actors={} grouped_attempt_ms={grouped_ms} raw_fold_ms={raw_fold_ms} raw_name_fallback_actors={fallbacks} standalone_raw_name_total_ms={fallback_ms}",
        rank.len()
    );
    plan_classes(
        conn,
        "grouped",
        RANK_GROUPED_SQL,
        chat,
        TELEGRAM_SERVICE_USER_ID,
    )
    .await?;
    plan_classes(conn, "raw", RANK_RAW_SQL, chat, TELEGRAM_SERVICE_USER_ID).await?;
    if let Some(actor) = fallback_actor.or_else(|| rank.first().map(|r| r.user_id)) {
        plan_classes(conn, "raw_name", RAW_DISPLAY_NAME_SQL, chat, actor).await?;
    }
    Ok(())
}

async fn compare_index_vec<
    T: AuditRankRow,
    A: Future<Output = Result<Vec<T>>>,
    B: Future<Output = Result<Vec<T>>>,
>(
    label: &'static str,
    mut base: impl FnMut() -> A,
    mut index: impl FnMut() -> B,
) -> Result<Vec<T>> {
    let (a, t1) = measured(base()).await;
    let (b, t2) = measured(index()).await;
    let (ar, t3) = measured(base()).await;
    let (br, t4) = measured(index()).await;
    let a = a?;
    let b = b?;
    let ar = ar?;
    let br = br?;
    let exact = a == b && a == ar && b == br;
    let position_mismatch =
        a.len().abs_diff(b.len()) + a.iter().zip(&b).filter(|(x, y)| x != y).count();
    let a_by = a.iter().map(|r| (r.actor(), r)).collect::<BTreeMap<_, _>>();
    let b_by = b.iter().map(|r| (r.actor(), r)).collect::<BTreeMap<_, _>>();
    let metric_mismatch = a_by
        .iter()
        .map(|(id, r)| usize::from(b_by.get(id).is_some_and(|x| !r.same_metrics(x))))
        .sum::<usize>();
    let profile_mismatch = a_by
        .iter()
        .map(|(id, r)| usize::from(b_by.get(id).is_some_and(|x| !r.same_profile_fields(x))))
        .sum::<usize>();
    let missing = a_by.keys().filter(|id| !b_by.contains_key(id)).count();
    let extra = b_by.keys().filter(|id| !a_by.contains_key(id)).count();
    let duplicate = a_by.len() != a.len() || b_by.len() != b.len();
    println!(
        "offline_index class={label} baseline_rows={} index_rows={} exact_dto={exact} positional_mismatch={position_mismatch} missing_actor_count={missing} extra_actor_count={extra} duplicate_actor={duplicate} same_actor_metrics_mismatch={metric_mismatch} same_actor_profile_mismatch={profile_mismatch} baseline_first_ms={t1} index_first_ms={t2} baseline_repeat_ms={t3} index_repeat_ms={t4}",
        a.len(),
        b.len()
    );
    ensure!(exact && !duplicate, "index benchmark DTO differs");
    Ok(a)
}
async fn index_queries(
    base: &Connection,
    index: &Connection,
    chat: i64,
    as_of: DateTime<Utc>,
    profile: PgLexicalProfile,
) -> Result<()> {
    let rank = compare_index_vec(
        "topmsg_all",
        || ranked_message_users_current(base, chat, i64::MAX, false, None),
        || ranked_message_users_current(index, chat, i64::MAX, false, None),
    )
    .await?;
    compare_index_vec(
        "bottommsg_all",
        || ranked_message_users_current(base, chat, i64::MAX, true, None),
        || ranked_message_users_current(index, chat, i64::MAX, true, None),
    )
    .await?;
    let mut cases = 2usize;
    for (label, days) in [("topmsg_1d", 1), ("topmsg_7d", 7), ("topmsg_30d", 30)] {
        let window = repo::rolling_ranking_window_at(
            as_of,
            0,
            RankingLookback::from_days(days).context("invalid lookback")?,
        )?;
        compare_index_vec(
            label,
            || ranked_message_users_current(base, chat, i64::MAX, false, Some(window)),
            || ranked_message_users_current(index, chat, i64::MAX, false, Some(window)),
        )
        .await?;
        cases += 1;
    }
    for (label, term) in [
        ("topword_ru", "линукс"),
        ("topword_latin", "linux"),
        ("topword_phrase", "не знаю"),
        ("topword_yo", "ёж"),
        ("topword_absent_probe", "anataseofflinefixturesentinel"),
    ] {
        compare_index_vec(
            label,
            || top_word_users_current(base, chat, term, i64::MAX, profile),
            || top_word_users_current(index, chat, term, i64::MAX, profile),
        )
        .await?;
        cases += 1;
    }
    let sample = sample_users(&rank);
    ensure!(!sample.is_empty(), "no eligible sampled actor");
    let stops = USER_TOP_WORD_STOP_WORDS
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
    let mut times = [0u128; 4];
    let mut words = 0usize;
    let mut corpus_term = None;
    for user in &sample {
        let (a, t1) = measured(native_personal(base, chat, *user, as_of, &stops, profile)).await;
        let (b, t2) = measured(native_personal(index, chat, *user, as_of, &stops, profile)).await;
        let (ar, t3) = measured(native_personal(base, chat, *user, as_of, &stops, profile)).await;
        let (br, t4) = measured(native_personal(index, chat, *user, as_of, &stops, profile)).await;
        let (a, b, ar, br) = (a?, b?, ar?, br?);
        ensure!(
            a.bag == b.bag
                && a.bag == ar.bag
                && b.bag == br.bag
                && same_report(&a.report, &b.report)
                && same_report(&a.report, &ar.report)
                && same_report(&b.report, &br.report),
            "index personal exact DTO or bag differs"
        );
        for (sum, value) in times.iter_mut().zip([t1, t2, t3, t4]) {
            *sum += value;
        }
        words += a.bag.len();
        if corpus_term.is_none() {
            corpus_term = a
                .bag
                .iter()
                .find(|(w, _)| !w.is_empty() && w.chars().all(char::is_alphanumeric))
                .map(|(w, _)| w.clone());
        }
        cases += 1;
    }
    println!(
        "offline_index class=me_scoped sampled_actors={} full_history=true bag_total={words} exact_dto=true baseline_first_total_ms={} index_first_total_ms={} baseline_repeat_total_ms={} index_repeat_total_ms={}",
        sample.len(),
        times[0],
        times[1],
        times[2],
        times[3]
    );
    if let Some(term) = corpus_term {
        compare_index_vec(
            "topword_corpus_token",
            || top_word_users_current(base, chat, &term, i64::MAX, profile),
            || top_word_users_current(index, chat, &term, i64::MAX, profile),
        )
        .await?;
        cases += 1;
    }
    println!(
        "offline_index_summary cases={cases} mismatch_cases=0 live_provider_calls=0 runtime_admission=false"
    );
    Ok(())
}

async fn run_oracle(mode: OfflineMode) -> Result<()> {
    let i = inputs()?;
    let spec: Spec = pinned_json(&i.spec, &i.approved_spec_sha, 16384)?;
    ensure!(
        spec.format == "anatase-offline-cursed-stats-spec-v1"
            && spec.scope_chat_id < 0
            && spec.as_of.timestamp_subsec_nanos().is_multiple_of(1000),
        "offline spec mode or cutoff invalid"
    );
    let pins: StoragePins = pinned_json(&i.pins, &spec.post_floor_pins_sha256, 16384)?;
    let audit: Audit = pinned_json(&i.audit, &spec.post_floor_audit_sha256, 65536)?;
    ensure!(
        pins.format == "anatase-composite-voice-v3-post-floor-pins-v1"
            && audit.format == "anatase-composite-voice-v3-post-floor-storage-audit-v1"
            && !audit.writable_target_supported
            && audit.approved_pins_sha256 == spec.post_floor_pins_sha256
            && audit.table_counts.len() == 66
            && audit.rows == audit.table_counts.values().sum::<usize>()
            && audit.batches > 0
            && audit.foreign_keys == 32
            && audit.serial_floors == 32
            && audit.observation_allocator_verified
            && valid_sha(&pins.native_manifest.sha256)
            && valid_sha(&pins.floor_report.sha256),
        "unqualified post-floor proof"
    );
    ensure!(
        fp(&i.snapshot)? == pins.snapshot && fp(&i.sequences)? == pins.sequences,
        "source artifact pin mismatch"
    );
    target_bytes(&i, &pins)?;
    let index = if matches!(
        mode,
        OfflineMode::IndexCompare
            | OfflineMode::NameCompare
            | OfflineMode::ProjectionBuild
            | OfflineMode::ProjectionCompare
    ) {
        Some(index_inputs(&i, &spec, &audit)?)
    } else {
        None
    };
    println!("offline_stats_phase artifact_precheck=pass");
    let header = read_header(&i.snapshot)?;
    let snapshot = header["snapshot_id"]
        .as_str()
        .context("missing snapshot identity")?;
    let capture = header["watermark_change_seq"]
        .as_i64()
        .context("missing capture watermark")?;
    ensure!(
        valid_sha(snapshot)
            && header["format"] == "anatase-turso-snapshot-v2"
            && header["source_schema"] == "public"
            && capture >= 0,
        "snapshot identity mismatch"
    );
    let seq: Value = pinned_json(&i.sequences, &pins.sequences.sha256, 1048576)?;
    let e = &seq["evidence"];
    ensure!(
        e["snapshot_id"] == snapshot
            && e["snapshot_rows_sha256"] == header["rows_sha256"]
            && e["watermark_change_seq"] == capture
            && e["source_database"] == spec.pg_database
            && e["source_database_oid"] == spec.pg_database_oid,
        "sequence/source identity mismatch"
    );
    let result=async {
        let pool=isolated_pg(&spec).await?;verify_source(&pool,&spec,&audit,capture).await?;
        println!("offline_stats_phase isolated_source_identity_cardinality_watermark=pass");
        // Test-only scalar probe uses pinned actual clone's locale; no source
        // application-row access and no fabricated synthetic profile.
        ensure!(std::env::var("ANATASE_TEST_PG_LIBC")?==spec.pg_libc,"source libc evidence mismatch");
        let obs=crate::features::lexical_profile::probe_isolated_pg_profile(&pool,true).await?;
        let profile=crate::features::lexical_profile::PgWholeWordProfile::verify(obs.borrowed(),obs.uppercase_fingerprint.as_deref().context("missing uppercase fingerprint")?).map_err(anyhow::Error::msg)?.lexical();
        println!("offline_stats_phase source_lexical_profile=pass");
        let scope=spec.scope_chat_id;
        let pg_count:i64=sqlx::query_scalar("SELECT count(*)::bigint FROM telegram_messages WHERE chat_id=$1").bind(scope).fetch_one(&pool).await?;
        let read=TursoRankings::from_audited_snapshot(&i.target,scope,snapshot,capture)?;
        // Wrong lexical scope must refuse before any foreign archive query.
        let mut wrong=read.pin_lexical_profile(profile);
        wrong.scope_chat_id=scope.wrapping_add(1);
        ensure!(read.checked_word_profile(&wrong).is_err(),"wrong lexical scope admitted");

        let mut required=vec!["telegram_messages","telegram_user_profiles","telegram_chat_member_snapshots","telegram_message_reaction_counts","telegram_message_reactions","telegram_chat_users","telegram_username_aliases","post_comment_jobs"];
        if matches!(mode,OfflineMode::SearchProjectionAudit | OfflineMode::SearchIndexCapacityAudit | OfflineMode::SearchSemanticNormAudit | OfflineMode::SearchIndexScoreRecheck) {
            required.extend(["voice_transcription_jobs","telegram_message_embeddings_gemma2"]);
        }
        let open_start=Instant::now();let (_db,conn)=read.open(&required).await?;let open_ms=open_start.elapsed().as_millis();
        let mut rows=conn.query("SELECT count(*) FROM telegram_messages WHERE chat_id=?",(scope,)).await?;let native_count=rows.next().await?.context("missing scoped count")?.get::<i64>(0)?;drop(rows);
        ensure!(pg_count>0&&native_count==pg_count,"selected scope archive population mismatch");println!("offline_stats scoped_rows={pg_count} native_open_ms={open_ms} same_read_handle=true os_cache_not_flushed=true");
        let comparison=match mode {
            OfflineMode::ComparePg=>Some(selected_queries(&pool,&conn,scope,spec.as_of,profile).await?),
            OfflineMode::RouteDiagnostic=>{diagnose_rank(&conn,scope,"baseline").await?; None},
            OfflineMode::SearchProjectionAudit=>{
                let aggregate=crate::features::search_turso::projection::audit_selected_scope_projection(&conn,scope,capture,usize::try_from(pg_count)?).await?;
                // This type contains numeric counters only; no row values or scope.
                println!("offline_search_projection_summary {aggregate:?} runtime_admission=false writable=false selected_scope_read_qualified=false");
                None
            },
            OfflineMode::SearchSemanticNormAudit=>{
                let aggregate=crate::features::search_turso::projection::audit_selected_scope_norms(&conn,scope,capture,usize::try_from(pg_count)?).await?;
                // Numeric aggregates only. Norm counts cover all projected
                // vectors; direct BLOB/TEXT pairs are explicitly bounded.
                println!("offline_search_semantic_norm_summary {aggregate:?} runtime_admission=false writable_source=false published=false selected_scope_read_qualified=false");
                None
            },
            OfflineMode::SearchIndexCapacityAudit | OfflineMode::SearchIndexScoreRecheck=>{
                ensure!(std::env::var("ANATASE_OFFLINE_SEARCH_CAPACITY_ACK").ok().as_deref()==Some("new-private-encrypted-disposable-index-only"),"private disposable search index acknowledgment required");
                let fts_mode=crate::features::search_turso::projection::CapacityFtsMode::parse(&std::env::var("ANATASE_OFFLINE_SEARCH_CAPACITY_FTS_MODE").context("explicit capacity FTS mode required")?)?;
                let output=env_path("ANATASE_OFFLINE_SEARCH_CAPACITY_PARENT")?;
                {
                    use std::os::unix::fs::MetadataExt;
                    let temp=env_path("TMPDIR")?;
                    let tm=fs::symlink_metadata(&temp)?;
                    let sm=fs::symlink_metadata(&i.target)?;
                    ensure!(temp.is_absolute() && temp.canonicalize()?==temp && tm.file_type().is_dir() && tm.uid()==sm.uid() && tm.dev()==sm.dev() && tm.mode()&0o077==0,"private same-filesystem encrypted temporary area required");
                }
                let aggregate=if matches!(mode,OfflineMode::SearchIndexScoreRecheck){
                    ensure!(std::env::var("ANATASE_OFFLINE_SEARCH_SCORE_RECHECK_ACK").ok().as_deref()==Some("same-overlap-private-direct-only"),"private same-ID score acknowledgment required");
                    crate::features::search_turso::projection::audit_private_index_score_recheck(&conn,&i.target,&output,(snapshot,capture,scope,usize::try_from(pg_count)?),&pool,fts_mode).await?
                }else{
                    crate::features::search_turso::projection::audit_private_index_capacity(&conn,&i.target,&output,(snapshot,capture,scope,usize::try_from(pg_count)?),Some(&pool),fts_mode).await?
                };
                // Aggregate counters/timers only, no derived paths or row data.
                aggregate.report();
                None
            },
            OfflineMode::NameCompare=>{
                let selected=index.as_ref().context("missing pinned index copy")?;
                let reader=TursoRankings::from_audited_snapshot(&selected.target,scope,snapshot,capture)?;
                let (_idb,ic)=reader.open(&["telegram_messages","telegram_user_profiles","telegram_chat_member_snapshots","telegram_message_reaction_counts"]).await?;
                name_diagnostic::diagnose(&conn,&ic,scope,false).await?;
                ic.execute("COMMIT",()).await?;drop(ic);drop(_idb);None
            },
            OfflineMode::ProjectionBuild=>{
                let selected=index.as_ref().context("missing pinned index copy")?;
                projection::build(&i,&spec,selected,snapshot,capture,profile).await?;None
            },
            OfflineMode::ProjectionCompare=>{
                let selected=index.as_ref().context("missing pinned index copy")?;
                projection::compare(&i,&spec,&audit,selected,snapshot,capture,profile).await?;None
            },
            OfflineMode::IndexCompare=>{
                let selected=index.as_ref().context("missing pinned index copy")?;
                println!("offline_index_phase full_original_rows_reconciled=true index_build_ms={}",selected.report.index_build_ms);
                let reader=TursoRankings::from_audited_snapshot(&selected.target,scope,snapshot,capture)?;
                let (_idb,ic)=reader.open(&["telegram_messages","telegram_user_profiles","telegram_chat_member_snapshots","telegram_message_reaction_counts","telegram_message_reactions","telegram_chat_users","telegram_username_aliases","post_comment_jobs"]).await?;
                index_queries(&conn,&ic,scope,spec.as_of,profile).await?;
                diagnose_rank(&ic,scope,"index").await?;
                ic.execute("COMMIT",()).await?;drop(ic);drop(_idb);None
            },
        };
        conn.execute("COMMIT",()).await?;drop(conn);drop(_db);
        verify_source(&pool,&spec,&audit,capture).await?;pool.close().await;
        if let Some(r)=comparison {
            println!("offline_stats_summary cases={} mismatch_cases={} query_errors={} legacy_locale_rank_diffs={} live_provider_calls=0 runtime_admission=false",r.cases,r.mismatch_cases,r.query_errors,r.locale_rank_diffs);
            ensure!(r.mismatch_cases==0&&r.query_errors==0,"offline stats parity failed");
        } Ok(())
    }.await;
    target_bytes(&i, &pins)?;
    if let Some(index) = &index {
        file_pair_bytes(&index.target, &index.report.main, &index.report.wal)?;
        ensure!(
            fp(&index.report_path)?.sha256 == index.report_sha,
            "index evidence changed"
        );
    }
    ensure!(
        fp(&i.snapshot)? == pins.snapshot && fp(&i.sequences)? == pins.sequences,
        "source artifacts changed during audit"
    );
    ensure!(
        fp(&i.spec)?.sha256 == i.approved_spec_sha
            && fp(&i.pins)?.sha256 == spec.post_floor_pins_sha256
            && fp(&i.audit)?.sha256 == spec.post_floor_audit_sha256,
        "approved evidence changed during audit"
    );
    println!("offline_stats_phase immutable_artifact_postcheck=pass");
    result
}
#[tokio::test]
#[ignore = "requires explicit pinned local post-floor disposable archive and network-none read-only PG clone"]
async fn actual_offline_archive_statistics_oracle() -> Result<()> {
    // Do not display driver/parser error chains: they may carry actual data.
    run_oracle(OfflineMode::ComparePg).await.map_err(|_| {
        anyhow::anyhow!("offline archive oracle rejected; see fixed aggregate phase/class output")
    })
}

#[tokio::test]
#[ignore = "requires explicit pinned local post-floor archive and local PG clone"]
async fn actual_offline_archive_rank_route_diagnostic() -> Result<()> {
    run_oracle(OfflineMode::RouteDiagnostic).await.map_err(|_| {
        anyhow::anyhow!(
            "offline rank route diagnostic rejected; see fixed aggregate phase/class output"
        )
    })
}
#[tokio::test]
#[ignore = "requires explicit independently pinned local post-floor archive and private read-only PG clone"]
async fn actual_offline_archive_search_projection_audit() -> Result<()> {
    // No row data or driver errors in output, including a rejected projection.
    run_oracle(OfflineMode::SearchProjectionAudit)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "offline search projection audit rejected; see fixed aggregate phase/class output"
            )
        })
}
#[tokio::test]
#[ignore = "requires independently pinned local archive, private read-only PG clone, new private encrypted sibling output"]
async fn actual_offline_archive_search_index_capacity_audit() -> Result<()> {
    run_oracle(OfflineMode::SearchIndexCapacityAudit)
        .await
        .map_err(|_| anyhow::anyhow!("offline search index capacity audit rejected; see fixed aggregate phase/class output"))
}
#[tokio::test]
#[ignore = "requires explicit independently pinned local archive and private read-only PG clone; aggregate norm and bounded direct cosine only"]
async fn actual_offline_archive_search_semantic_norm_audit() -> Result<()> {
    run_oracle(OfflineMode::SearchSemanticNormAudit)
        .await
        .map_err(|_| anyhow::anyhow!("offline search semantic norm audit rejected; see fixed aggregate phase/class output"))
}
#[tokio::test]
#[ignore = "requires independently pinned local archive, private read-only PG clone, new private encrypted sibling output, same-ID score acknowledgment"]
async fn actual_offline_archive_search_index_score_recheck() -> Result<()> {
    run_oracle(OfflineMode::SearchIndexScoreRecheck)
        .await
        .map_err(|_| anyhow::anyhow!("offline search index score recheck rejected; see fixed aggregate phase/class output"))
}
#[path = "turso_offline_name.rs"]
mod name_diagnostic;
#[tokio::test]
#[ignore = "requires independently audited pinned index copy; exact default/forced/batch name diagnostic"]
async fn actual_offline_archive_name_route_diagnostic() -> Result<()> {
    run_oracle(OfflineMode::NameCompare).await.map_err(|_| {
        anyhow::anyhow!("offline name oracle rejected; see fixed aggregate phase/class output")
    })
}
#[path = "turso_offline_projection.rs"]
mod projection;
#[tokio::test]
#[ignore = "requires explicitly pinned offline index and NEW private projection copy"]
async fn actual_offline_archive_projection_build() -> Result<()> {
    run_oracle(OfflineMode::ProjectionBuild).await.map_err(|_| {
        anyhow::anyhow!("offline projection build rejected; see fixed aggregate phase/class output")
    })
}
#[tokio::test]
#[ignore = "requires separately storage-audited pinned projection and exact facts proof"]
async fn actual_offline_archive_projection_statistics_oracle() -> Result<()> {
    run_oracle(OfflineMode::ProjectionCompare)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "offline projection oracle rejected; see fixed aggregate phase/class output"
            )
        })
}
#[tokio::test]
#[ignore = "requires distinct, independently audited pinned offline index copy and local read-only PG clone"]
async fn actual_offline_archive_index_statistics_oracle() -> Result<()> {
    run_oracle(OfflineMode::IndexCompare).await.map_err(|_| {
        anyhow::anyhow!("offline index oracle rejected; see fixed aggregate phase/class output")
    })
}

#[test]
fn offline_input_guards_refuse_nonlocal_or_unpinned_artifacts() -> Result<()> {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let socket = root.path().join("pg-local");
    fs::create_dir(&socket)?;
    let listener = std::os::unix::net::UnixListener::bind(socket.join(".s.PGSQL.5432"))?;
    let spec = Spec {
        format: "anatase-offline-cursed-stats-spec-v1".into(),
        scope_chat_id: -1004242,
        as_of: "2026-01-02T00:00:00Z".parse()?,
        pg_socket: socket.clone(),
        pg_socket_private_parent: root.path().into(),
        pg_database: "fixture".into(),
        pg_database_oid: 12345,
        pg_libc: "synthetic".into(),
        post_floor_pins_sha256: "a".repeat(64),
        post_floor_audit_sha256: "b".repeat(64),
    };
    // The test owns a synthetic directory. Prove that the guard rejects
    // broader permissions, then restore the exact private fixture mode.
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755))?;
    assert!(validate_socket(&spec).is_err());
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    validate_socket(&spec)?;
    let local = format!(
        "postgres://fixture:synthetic@localhost/fixture?host={}",
        socket.display()
    );
    validate_pg_url(&spec, &local)?;
    for wrong in [
        local.replace("localhost", "example.invalid"),
        local.replace("localhost", "localhost:5432"),
        format!("{local}&sslmode=disable"),
        local.replace("fixture?host", "other?host"),
        "postgres://localhost/fixture?host=/tmp".into(),
    ] {
        assert!(validate_pg_url(&spec, &wrong).is_err());
    }
    let artifact = root.path().join("main.db");
    fs::write(&artifact, b"synthetic-only")?;
    fs::set_permissions(&artifact, fs::Permissions::from_mode(0o600))?;
    let exact = fp(&artifact)?;
    assert_eq!(exact.bytes, 14);
    let alias = root.path().join("alias.db");
    symlink(&artifact, &alias)?;
    assert!(fp(&alias).is_err());
    fs::set_permissions(&artifact, fs::Permissions::from_mode(0o644))?;
    assert!(fp(&artifact).is_err());
    fs::set_permissions(&artifact, fs::Permissions::from_mode(0o600))?;
    let pins = StoragePins {
        format: "anatase-composite-voice-v3-post-floor-pins-v1".into(),
        snapshot: exact.clone(),
        native_manifest: exact.clone(),
        sequences: exact.clone(),
        floor_report: exact.clone(),
        main: exact.clone(),
        wal: None,
    };
    let i = Inputs {
        spec: artifact.clone(),
        pins: artifact.clone(),
        audit: artifact.clone(),
        target: artifact.clone(),
        snapshot: artifact.clone(),
        sequences: artifact.clone(),
        approved_spec_sha: exact.sha256.clone(),
    };
    target_bytes(&i, &pins)?;
    let unexpected = sidecar(&artifact, "-wal");
    fs::write(&unexpected, b"synthetic")?;
    assert!(target_bytes(&i, &pins).is_err());
    fs::remove_file(unexpected)?;
    fs::write(&artifact, b"tampered data")?;
    assert!(target_bytes(&i, &pins).is_err());
    drop(listener);
    Ok(())
}
