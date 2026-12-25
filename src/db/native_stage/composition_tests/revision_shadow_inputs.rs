//! Read-only synthetic catalogue design, not a selectable plan, proof,
//! owner, or materializer. The independently pinned V3 source is immutable.
use super::*;
use crate::features::decision_audit::repo::embedded::{require_definition, revocation};
use anyhow::{Context, ensure};

const INPUTS: [(&str, usize); 6] = [
    ("telegram_url_shadow_observations", 1),
    ("telegram_linked_chat_cache", 2),
    ("spam_label_events", 7),
    ("moderation_decision_jobs", 7),
    ("telegram_new_user_profile_audits", 3),
    ("telegram_risk_captcha_challenges", 3),
];

#[tokio::test]
#[ignore = "requires independently pinned V3 synthetic source pair only; no serving"]
async fn actual_synthetic_shadow_input_catalogue_read_only() -> anyhow::Result<()> {
    let (source, activated, pins, expected, base, origin) =
        corrective_inputs(NativeVoiceProjectionEpoch::DocumentV3);
    let hashes = || {
        [
            hash(&source),
            hash(&wal(&source)),
            hash(&activated),
            hash(&wal(&activated)),
        ]
    };
    ensure!(
        hashes() == pins && origin.receipt_sha == CORRECTIVE_V3_RECEIPT_SHA,
        "independent V3 source pins mismatch"
    );
    let tmp = tempfile::tempdir()?;
    let pristine = tmp.path().join("pristine.db");
    let full = tmp.path().join("floor.db");
    copy_pair(&source, &pristine);
    copy_pair(&activated, &full);
    let a = database(&pristine).await;
    let b = database(&full).await;
    let ac = a.connect()?;
    let bc = b.connect()?;
    let mut total = 0;
    for (name, n) in expected_rows(&expected) {
        let bag = row_bag(&ac, &name).await;
        ensure!(
            bag == row_bag(&bc, &name).await && bag.values().sum::<usize>() == n,
            "independent full synthetic typed bag mismatch: {name}"
        );
        total += n;
    }
    ensure!(total == 292, "independent V3 total row mismatch");
    let selected25 = NativeProjectionPlan {
        shadow_queue_floor: Some(expected_floors(&expected)["telegram_url_shadow_refresh_jobs"]),
        passive_historical: true,
        ..base
    };
    let mut design = selected25.tables();
    ensure!(
        design.len() == 25 && selected25.validate_relations(&bc).await.is_err(),
        "full import was admitted by selected25"
    );
    for (name, n) in INPUTS {
        ensure!(
            design.insert(name) && expected_rows(&expected)[name] == n,
            "shadow input catalogue/source count mismatch"
        );
    }
    ensure!(
        design.len() == 31 && insertion_order(&design).len() == 31,
        "physical FK closure mismatch"
    );
    // Exact authored DDL for the six extra input relations and their indexes;
    // do not instantiate this design as a selectable NativeProjectionPlan.
    let ddl =
        include_str!("../../../../tools/turso-migration/real-schema/composite_voice_v3_native.sql")
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
    let mut objects = BTreeSet::new();
    for statement in ddl.split(';').map(str::trim).filter(|v| !v.is_empty()) {
        let t = crate::db::turso_native::norm_ddl(statement);
        let (kind, name, table) = match t.get(1).map(String::as_str) {
            Some("table") => ("table", t[2].as_str(), t[2].as_str()),
            Some("index") => ("index", t[2].as_str(), t[4].as_str()),
            Some("unique") => ("index", t[3].as_str(), t[5].as_str()),
            _ => continue,
        };
        if INPUTS.iter().any(|(n, _)| *n == table) {
            ensure!(
                objects.insert((kind, name.to_owned())),
                "duplicate authored object"
            );
            require_definition(&bc, kind, name, statement).await?;
        }
    }
    ensure!(
        objects.iter().filter(|(k, _)| *k == "table").count() == 6
            && objects.iter().filter(|(k, _)| *k == "index").count() == 16,
        "exact extra authored object census mismatch"
    );
    for (name, _) in INPUTS {
        let mut rows = bc
            .query(&format!("PRAGMA foreign_key_list({name})"), ())
            .await?;
        while let Some(row) = rows.next().await? {
            ensure!(
                design.contains(row.get::<String>(2)?.as_str()),
                "design lacks physical FK parent"
            );
        }
        drop(rows);
        let mut violations = bc
            .query(&format!("PRAGMA foreign_key_check({name})"), ())
            .await?;
        ensure!(
            violations.next().await?.is_none(),
            "shadow input FK violation"
        );
    }
    ensure!(
        sequence_floor(&bc, "spam_label_events").await == 9
            && sequence_floor(&bc, "moderation_decision_jobs").await == 10,
        "missing source allocator floor"
    );
    // These are synthetic historical records, not typed current observation
    // payloads. Validate exact int and raw-byte preservation without rewriting.
    let mut rows=bc.query("SELECT evidence FROM telegram_url_shadow_observations WHERE chat_id=? AND telegram_user_id=7001",(CHAT,)).await?;
    let evidence = rows
        .next()
        .await?
        .context("missing historical synthetic observation")?
        .get::<String>(0)?;
    let value: Json = serde_json::from_str(&evidence)?;
    ensure!(
        rows.next().await?.is_none()
            && value["kind"] == "synthetic"
            && value["exact"].as_u64() == Some(9007199254740993)
            && value.get("analysis").is_none(),
        "historical opaque evidence drift"
    );
    drop(rows);
    let mut rows=bc.query("SELECT count(*) FROM telegram_url_shadow_refresh_jobs WHERE chat_id=? AND instance_id='fixture-b' AND status='pending'",(CHAT,)).await?;
    ensure!(
        rows.next()
            .await?
            .context("missing foreign queue census")?
            .get::<i64>(0)?
            == 1,
        "foreign inert queue absent"
    );
    drop(rows);
    let mut rows=bc.query("SELECT count(*) FROM moderation_decision_jobs WHERE chat_id=? AND instance_id='synthetic'",(CHAT,)).await?;
    ensure!(
        rows.next()
            .await?
            .context("missing historical Decision census")?
            .get::<i64>(0)?
            == 7,
        "historical foreign Decision scope mismatch"
    );
    drop(rows);
    // Physical FK closure alone is insufficient: two CAPTCHA rows logically
    // reference audit jobs outside selected31. This is a design blocker, not
    // a proposal to drop those rows or manufacture dummy audit references.
    let mut rows=bc.query("SELECT count(*),sum(CASE WHEN a.id IS NULL THEN 1 ELSE 0 END) FROM telegram_risk_captcha_challenges c LEFT JOIN new_user_audit_jobs a ON a.id=c.audit_job_id WHERE c.audit_job_id IS NOT NULL AND c.chat_id=?",(CHAT,)).await?;
    let row = rows
        .next()
        .await?
        .context("missing audit referent census")?;
    ensure!(
        row.get::<i64>(0)? == 2
            && row.get::<i64>(1)? == 0
            && !design.contains("new_user_audit_jobs")
            && expected_rows(&expected)["new_user_audit_jobs"] == 4
            && sequence_floor(&bc, "new_user_audit_jobs").await == 6,
        "historical logical audit dependency mismatch"
    );
    drop(rows);
    ensure!(
        revocation::has_closure(&bc).await?,
        "exact standalone Decision revocation layout absent"
    );
    // No writes even to the disposable copies, and independent source bytes unchanged.
    drop(ac);
    drop(bc);
    drop(a);
    drop(b);
    ensure!(hashes() == pins, "independent full source pins changed");
    Ok(())
}
