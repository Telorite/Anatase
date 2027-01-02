//! Explicit ignored-test-only name-resolution diagnostic. No production query
//! selection or index forcing. Runs only on independently pinned index copies.
use super::*;

#[derive(Copy, Clone)]
enum Route {
    Default,
    Forced,
    Batch,
}
impl Route {
    fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Forced => "forced",
            Self::Batch => "batch",
        }
    }
}
fn needs_fallback(r: &TopMessage) -> bool {
    r.first_name
        .as_deref()
        .is_none_or(|v| v.is_empty() || v == "пользователь")
}

/// One exact source query for all selected fallback actors. No order/time
/// shortcut: the canonical per-actor fold still reads every matching row,
/// checks UTC timestamps on candidates, handles ties and fails closed on
/// malformed JSON. Bind every actor; there is no candidate cap. A planner
/// or engine parameter limit is a failed diagnostic, not partial output.
async fn batch_names(
    conn: &Connection,
    chat: i64,
    actors: &BTreeSet<i64>,
) -> Result<BTreeMap<i64, Result<Option<String>>>> {
    if actors.is_empty() {
        return Ok(BTreeMap::new());
    }
    let placeholders = std::iter::repeat_n("?", actors.len())
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT user_id,created_at,raw_json FROM telegram_messages WHERE chat_id=? AND user_id IN ({placeholders})"
    );
    let params = std::iter::once(chat)
        .chain(actors.iter().copied())
        .collect::<Vec<_>>();
    let mut rows = conn.query(&sql, params).await?;
    let mut folds: BTreeMap<i64, Result<RawNameFold>> = actors
        .iter()
        .map(|&a| (a, Ok(RawNameFold::default())))
        .collect();
    while let Some(row) = rows.next().await? {
        let actor = row.get::<i64>(0)?;
        let state = folds.get_mut(&actor).context("unexpected batch actor")?;
        if let Ok(fold) = state
            && let Err(e) = fold.push(&row, 1, 2)
        {
            *state = Err(e);
        }
    }
    Ok(folds
        .into_iter()
        .map(|(a, fold)| (a, fold.and_then(RawNameFold::finish)))
        .collect())
}
async fn names(
    conn: &Connection,
    chat: i64,
    actors: &BTreeSet<i64>,
    route: Route,
) -> Result<BTreeMap<i64, Result<Option<String>>>> {
    if matches!(route, Route::Batch) {
        return batch_names(conn, chat, actors).await;
    }
    let mut out = BTreeMap::new();
    for &actor in actors {
        let result = match route {
            Route::Default => raw_display_name(conn, chat, actor).await,
            Route::Forced => raw_display_name_using(conn, chat, actor, FORCE_ACTOR_NAME_SQL).await,
            Route::Batch => unreachable!(),
        };
        out.insert(actor, result);
    }
    Ok(out)
}
// Error classes only; never output actor ID, name or error chain/body.
fn failure_class(e: &anyhow::Error) -> &'static str {
    let s = e.to_string();
    if s.starts_with("ambiguous PG raw statistics author fallback tie") {
        "ambiguous_latest"
    } else if s.starts_with("unsupported non-string raw statistics author fallback") {
        "unsupported_latest"
    } else if s.starts_with("invalid audited statistics author metadata") {
        "malformed_json"
    } else if s.starts_with("invalid audited statistics timestamp") {
        "malformed_timestamp"
    } else {
        "engine_or_type"
    }
}
fn same_names(
    a: &BTreeMap<i64, Result<Option<String>>>,
    b: &BTreeMap<i64, Result<Option<String>>>,
) -> bool {
    a.len() == b.len()
        && a.iter().all(|(id, r)| match (r, b.get(id)) {
            (Ok(v), Some(Ok(w))) => v == w,
            (Err(e), Some(Err(f))) => failure_class(e) == failure_class(f),
            _ => false,
        })
}
fn finish_names(
    best: &mut [TopMessage],
    mut outcomes: BTreeMap<i64, Result<Option<String>>>,
) -> Result<()> {
    for row in best.iter_mut().filter(|r| needs_fallback(r)) {
        let resolved = outcomes
            .remove(&row.user_id)
            .context("missing selected fallback actor")??;
        row.first_name = Some(resolved.unwrap_or_else(|| "скрытый пользователь".into()));
    }
    ensure!(outcomes.is_empty(), "extra selected fallback actor");
    Ok(())
}
async fn unfilled(
    conn: &Connection,
    chat: i64,
    k: usize,
    asc: bool,
    projection: bool,
) -> Result<Vec<TopMessage>> {
    let selected = if projection {
        ranked_alltime_projection_unfilled(conn, chat, k, asc).await?
    } else {
        ranked_alltime_grouped_unfilled(conn, chat, k, asc, ReactionRankingSource::Legacy).await?
    };
    selected
        .context("unsafe source facts; name-path benchmark requires exact grouped/projected fold")
}
async fn rank(
    conn: &Connection,
    chat: i64,
    k: usize,
    asc: bool,
    projection: bool,
    route: Route,
) -> Result<Vec<TopMessage>> {
    let mut selected = unfilled(conn, chat, k, asc, projection).await?;
    let actors: BTreeSet<_> = selected
        .iter()
        .filter(|r| needs_fallback(r))
        .map(|r| r.user_id)
        .collect();
    finish_names(&mut selected, names(conn, chat, &actors, route).await?)?;
    Ok(selected)
}
fn same_rank(a: &[TopMessage], b: &[TopMessage]) -> bool {
    a == b
}

/// Both complete and serving exact K. Baseline unmodified default SQL; only
/// the separately qualified index handle/derived projection may force index.
pub(super) async fn diagnose(
    base: &Connection,
    derived: &Connection,
    chat: i64,
    projection: bool,
) -> Result<()> {
    let class = if projection { "projection" } else { "index" };
    let selected = unfilled(derived, chat, usize::MAX, false, projection).await?;
    let actors: BTreeSet<_> = selected
        .iter()
        .filter(|r| needs_fallback(r))
        .map(|r| r.user_id)
        .collect();
    let (a, t0) = measured(names(base, chat, &actors, Route::Default)).await;
    let a = a?;
    let (b, t1) = measured(names(derived, chat, &actors, Route::Default)).await;
    let b = b?;
    let (f, tf) = measured(names(derived, chat, &actors, Route::Forced)).await;
    let f = f?;
    let (c, tc) = measured(names(derived, chat, &actors, Route::Batch)).await;
    let c = c?;
    let (ar, t0r) = measured(names(base, chat, &actors, Route::Default)).await;
    let ar = ar?;
    let (br, t1r) = measured(names(derived, chat, &actors, Route::Default)).await;
    let br = br?;
    let (fr, tfr) = measured(names(derived, chat, &actors, Route::Forced)).await;
    let fr = fr?;
    let (cr, tcr) = measured(names(derived, chat, &actors, Route::Batch)).await;
    let cr = cr?;
    ensure!(
        [&b, &f, &c, &ar, &br, &fr, &cr]
            .iter()
            .all(|x| same_names(&a, x)),
        "name outcomes differ"
    );
    let errors = a.values().filter(|r| r.is_err()).count();
    println!(
        "offline_name_outcomes class={class} actors={} mismatch=0 errors={errors} baseline_ms={t0} baseline_repeat_ms={t0r} default_ms={t1} default_repeat_ms={t1r} forced_ms={tf} forced_repeat_ms={tfr} batch_ms={tc} batch_repeat_ms={tcr}",
        actors.len()
    );
    ensure!(errors == 0, "name outcome errors block rank comparison");
    if let Some(&actor) = actors.first() {
        plan_classes(
            derived,
            "raw_name_forced",
            FORCE_ACTOR_NAME_SQL,
            chat,
            actor,
        )
        .await?;
    }
    let k = usize::try_from(crate::features::stats::service::STATS_TOP_LIMIT)?;
    for (label, limit, asc) in [
        ("top_full", usize::MAX, false),
        ("bottom_full", usize::MAX, true),
        ("top_k", k, false),
        ("bottom_k", k, true),
    ] {
        let (raw, t) = measured(ranked_message_users_current(
            base,
            chat,
            if limit == usize::MAX {
                i64::MAX
            } else {
                i64::try_from(limit)?
            },
            asc,
            None,
        ))
        .await;
        let raw = raw?;
        let (rr, tr) = measured(ranked_message_users_current(
            base,
            chat,
            if limit == usize::MAX {
                i64::MAX
            } else {
                i64::try_from(limit)?
            },
            asc,
            None,
        ))
        .await;
        let rr = rr?;
        ensure!(same_rank(&raw, &rr), "baseline rank repeat mismatch");
        for route in [Route::Default, Route::Forced, Route::Batch] {
            let (v, ms) = measured(rank(derived, chat, limit, asc, projection, route)).await;
            let v = v?;
            let (r, rms) = measured(rank(derived, chat, limit, asc, projection, route)).await;
            let r = r?;
            ensure!(
                same_rank(&raw, &v) && same_rank(&v, &r),
                "name route full DTO differs"
            );
            println!(
                "offline_name_rank class={class} selection={label} route={} rows={} exact_dto=true baseline_ms={t} baseline_repeat_ms={tr} candidate_ms={ms} candidate_repeat_ms={rms}",
                route.label(),
                raw.len()
            );
        }
    }
    println!(
        "offline_name_summary class={class} exact_all_names=true exact_full_and_k=true runtime_admission=false"
    );
    Ok(())
}

#[tokio::test]
async fn synthetic_batch_and_forced_names_preserve_full_exact_outcomes() -> Result<()> {
    let db = Builder::new_local(":memory:").build().await?;
    let c = db.connect()?;
    c.execute_batch("CREATE TABLE telegram_messages(chat_id INTEGER,user_id INTEGER,created_at TEXT,raw_json TEXT);CREATE INDEX native_offline_stats_actor_created ON telegram_messages(chat_id,user_id,created_at);").await?;
    for (chat, actor, at, raw) in [
        (
            -42,
            1,
            "2026-01-02T03:00:00+03:00",
            r#"{"from":{"first_name":"new"}}"#,
        ),
        (-42, 1, "2026-01-01T22:00:00-02:00", r#"{"from":"new"}"#),
        (
            -42,
            1,
            "2026-01-01T00:00:00Z",
            r#"{"from":{"first_name":7}}"#,
        ),
        (-43, 1, "2026-01-03T00:00:00Z", r#"{"from":"wrong chat"}"#),
        (-42, 2, "2026-01-02T00:00:00Z", r#"{"from":"a"}"#),
        (-42, 2, "2026-01-02T01:00:00+01:00", r#"{"from":"b"}"#),
        (-42, 3, "2026-01-02T00:00:00Z", r#"{"from":7}"#),
        (-42, 4, "bad", r#"{}"#),
        (-42, 5, "2026-01-01T00:00:00Z", "bad JSON"),
        (-42, 5, "2026-01-02T00:00:00Z", r#"{"from":"safe"}"#),
        (-42, 6, "bad", r#"{"from":"name"}"#),
        (-42, 7, "2026-01-01T00:00:00Z", r#"{"from":"a"}"#),
        (-42, 7, "2026-01-01T00:00:00Z", r#"{"from":"b"}"#),
        (-42, 7, "2026-01-02T00:00:00Z", r#"{"from":"latest"}"#),
        (-42, 99, "bad", "bad JSON"), // unselected, must never influence result
    ] {
        c.execute(
            "INSERT INTO telegram_messages VALUES(?,?,?,?)",
            (chat, actor, at, raw),
        )
        .await?;
    }
    let actors = BTreeSet::from([1, 2, 3, 4, 5, 6, 7, 8]);
    let a = names(&c, -42, &actors, Route::Default).await?;
    let b = names(&c, -42, &actors, Route::Forced).await?;
    let d = names(&c, -42, &actors, Route::Batch).await?;
    ensure!(
        same_names(&a, &b) && same_names(&a, &d),
        "synthetic outcome differences"
    );
    assert_eq!(a[&1].as_ref().unwrap().as_deref(), Some("new"));
    assert_eq!(
        failure_class(a[&2].as_ref().unwrap_err()),
        "ambiguous_latest"
    );
    assert_eq!(
        failure_class(a[&3].as_ref().unwrap_err()),
        "unsupported_latest"
    );
    assert!(a[&4].as_ref().unwrap().is_none());
    assert_eq!(failure_class(a[&5].as_ref().unwrap_err()), "malformed_json");
    assert_eq!(
        failure_class(a[&6].as_ref().unwrap_err()),
        "malformed_timestamp"
    );
    assert_eq!(a[&7].as_ref().unwrap().as_deref(), Some("latest"));
    assert!(a[&8].as_ref().unwrap().is_none());
    Ok(())
}
