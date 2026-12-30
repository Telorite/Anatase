use anatase_turso_migration::native_schema::{
    capture_native_schema_manifest, capture_native_schema_manifest_streamed_with_policy,
    read_native_schema_manifest, write_native_schema_manifest, NativeImportPolicy,
};
use anatase_turso_migration::sequences::{
    audit_sequence_manifest, audit_sequence_manifest_streamed, capture_sequence_manifest,
    capture_sequence_manifest_streamed, read_sequence_manifest, write_sequence_manifest,
};
use anatase_turso_migration::turso::{
    import_native_snapshot, import_native_streamed_snapshot_domain,
    replay_native_cascade_rehearsal, replay_native_changes, NativeImportDomain,
};
use anatase_turso_migration::{
    audit_live, audit_snapshot_data, build_plan, export_snapshot_to_file,
    export_snapshot_to_file_ordered, import_snapshot, install_capture, read_snapshot_file,
    render_plan, replay_changes, ImportOptions, ReplayOptions,
};
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;

struct Args {
    command: String,
    values: BTreeMap<String, String>,
    tables: Vec<String>,
}

fn parse_args() -> Result<Args> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.is_empty() {
        print_usage();
        bail!("missing subcommand");
    }
    let command = argv[0].clone();
    let mut values = BTreeMap::new();
    let mut tables = Vec::new();
    let mut i = 1;
    while i < argv.len() {
        let arg = &argv[i];
        if arg == "--table" {
            i += 1;
            let value = argv
                .get(i)
                .with_context(|| format!("missing value for {arg}"))?;
            if !tables.contains(value) {
                tables.push(value.clone());
            }
        } else if let Some(key) = arg.strip_prefix("--") {
            let value = argv
                .get(i + 1)
                .with_context(|| format!("missing value for {arg}"))?;
            values.insert(key.to_string(), value.clone());
            i += 1;
        } else {
            bail!("unexpected argument {arg:?}");
        }
        i += 1;
    }
    Ok(Args {
        command,
        values,
        tables,
    })
}

fn print_usage() {
    eprintln!(
        "Usage:\n\
         \x20 anatase-turso-migration plan --table T [--table U] [--batch-size N] [--turso-path P]\n\
         \x20 anatase-turso-migration install-capture --table T\n\
         \x20 anatase-turso-migration export --table T --out snapshot.jsonl\n\
         \x20 anatase-turso-migration export-native-ordered --table T --out snapshot.jsonl\n\
         \x20 anatase-turso-migration import --snapshot snapshot.jsonl --turso-path local.db [--batch-size N] [--fail-after-batches N]\n\
         \x20 anatase-turso-migration replay --snapshot snapshot.jsonl --turso-path local.db [--batch-size N] [--fail-after-changes N]\n\
         \x20 anatase-turso-migration audit --snapshot snapshot.jsonl --turso-path local.db\n\
         \x20 anatase-turso-migration audit-live --snapshot snapshot.jsonl --turso-path local.db\n\
         anatase-turso-migration capture-sequences --snapshot FINAL --source-quiesced true --out sequences.json\n\
         anatase-turso-migration audit-sequences --snapshot FINAL --source-quiesced true --manifest sequences.json\n\
         anatase-turso-migration capture-sequences-streamed --snapshot FINAL --source-quiesced true --out sequences.json\n\
         anatase-turso-migration audit-sequences-streamed --snapshot FINAL --source-quiesced true --manifest sequences.json\n\
         anatase-turso-migration seed-core-observation-id-floor-streamed --snapshot FINAL --manifest sequences.json --native-manifest schema.json --target-path local-copy.db --target-quiesced true\n\
         anatase-turso-migration seed-wal-id-floors-streamed --snapshot FINAL --manifest sequences.json --native-manifest schema.json --target-path local.db --target-quiesced true\n\
         anatase-turso-migration seed-unified-composite-voice-v3-ordered-reactions-v1-id-floors-streamed --snapshot FINAL --manifest sequences.json --native-manifest schema.json --target-path local.db --target-quiesced true\n\
         anatase-turso-migration seed-wal-id-floors --snapshot FINAL --manifest sequences.json --target-path local.db --target-quiesced true\n\
         anatase-turso-migration init-unified-composite-voice-v3-schema --workspace PRIVATE_EMPTY_DIR\n\
         anatase-turso-migration audit-post-floor-composite-voice-v3 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-post-floor-composite-voice-v3-ordered-reactions-v1 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-cursed-rag --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-cursed-rag-vectors --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration create-offline-stats-index-copy --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path BASELINE_DISPOSABLE_COPY --derived-target-path NEW_DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-stats-projection-copy --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path BASELINE_DISPOSABLE_COPY --derived-target-path NEW_DISPOSABLE_COPY --derived-main-sha256 SHA --derived-wal-sha256 SHA_OR_ABSENT --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration capture-native-schema --snapshot SNAPSHOT --reference-path EMPTY_DB --out schema.json\n\
         anatase-turso-migration capture-native-schema-streamed --snapshot SNAPSHOT --reference-path EMPTY_DB --out schema.json\n\
         anatase-turso-migration import-native-streamed --snapshot SNAPSHOT --native-manifest schema.json --turso-path target.db --target-quiesced true [--batch-size N] [--domain voice-v1|reaction-v1|membership-v1|manual-moderation-v1|archive-combined-v1|archive-derived-storage-v1|spam-label-v1|audit-action-storage-v1|combined-decision-storage-v1|combined-decision-avatar-review-storage-v1|archive-combined-url-v1|archive-ask-dispatch-v1|ask-storage-v1|voice-v2-legacy-upgrade|archive-combined-qr-gemma2-v1|core-identity-storage-v1|moderation-reports-storage-v1|avatar-storage-v1|research-storage-v1|unified-data-v1|gemma2-generation-v2|unified-data-gemma2-v2|ask-delivery-v2|report-delivery-v2|unified-composite-v2|unified-composite-voice-v3|unified-composite-voice-v3-ordered-reactions-v1|unified-composite-voice-v3-ordered-reactions-rules-v1]\n\
         anatase-turso-migration import-native --snapshot SNAPSHOT --native-manifest schema.json --turso-path target.db --target-quiesced true [--batch-size N]\n\
         anatase-turso-migration replay-native --snapshot SNAPSHOT --native-manifest schema.json --turso-path target.db --target-quiesced true [--batch-size N]\n\
         anatase-turso-migration replay-native-cascade-rehearsal --snapshot SNAPSHOT --native-manifest schema.json --turso-path target.db --target-quiesced true\n\
         PostgreSQL URL comes from --pg-url or DATABASE_URL and is never printed."
    );
}

fn pg_url(args: &Args) -> Result<String> {
    if let Some(url) = args.values.get("pg-url") {
        return Ok(url.clone());
    }
    std::env::var("DATABASE_URL").context("DATABASE_URL is not set and --pg-url was not provided")
}

fn schema(args: &Args) -> String {
    args.values
        .get("schema")
        .cloned()
        .unwrap_or_else(|| "public".to_string())
}

fn required<'a>(args: &'a Args, key: &str) -> Result<&'a str> {
    args.values
        .get(key)
        .map(|s| s.as_str())
        .with_context(|| format!("missing --{key}"))
}

fn batch_size(args: &Args) -> Result<usize> {
    match args.values.get("batch-size") {
        None => Ok(100),
        Some(v) => v.parse::<usize>().context("parse --batch-size"),
    }
}

fn opt_usize(args: &Args, key: &str) -> Result<Option<usize>> {
    match args.values.get(key) {
        None => Ok(None),
        Some(v) => Ok(Some(
            v.parse::<usize>()
                .with_context(|| format!("parse --{key}"))?,
        )),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    match args.command.as_str() {
        "init-unified-composite-voice-v3-schema" => {
            if !args.tables.is_empty()
                || args.values.len() != 1
                || !args.values.contains_key("workspace")
            {
                bail!("initializer accepts only --workspace, no SQL or source connection");
            }
            let receipt =
                anatase_turso_migration::native_schema::initialize_composite_voice_v3_pair(
                    std::path::Path::new(required(&args, "workspace")?),
                )
                .await?;
            println!("{}", serde_json::to_string(&receipt)?);
        }
        "audit-post-floor-composite-voice-v3"
        | "audit-post-floor-composite-voice-v3-ordered-reactions-v1"
        | "audit-post-floor-ordered-rules-v1"
        | "audit-offline-cursed-rag"
        | "audit-offline-cursed-rag-vectors"
        | "create-offline-stats-index-copy"
        | "audit-offline-stats-projection-copy" => {
            let index_copy = args.command == "create-offline-stats-index-copy";
            let projection = args.command == "audit-offline-stats-projection-copy";
            let mut inputs = vec![
                "snapshot",
                "native-manifest",
                "manifest",
                "floor-report",
                "target-path",
                "pins",
                "pins-sha256",
                "target-quiesced",
            ];
            if index_copy || projection {
                inputs.push("derived-target-path");
            }
            if projection {
                inputs.extend(["derived-main-sha256", "derived-wal-sha256"]);
            }
            if !args.tables.is_empty()
                || args.values.len() != inputs.len()
                || !inputs.iter().all(|k| args.values.contains_key(*k))
                || required(&args, "target-quiesced")? != "true"
            {
                bail!(
                    "post-floor audit requires all exact private artifact pins and target-quiesced true"
                );
            }
            use anatase_turso_migration::turso::post_floor::{
                audit_offline_cursed_rag, audit_offline_cursed_rag_vectors,
                audit_offline_stats_projection_copy, audit_post_floor_composite_voice_v3,
                audit_post_floor_composite_voice_v3_ordered_reactions_v1,
                audit_post_floor_ordered_rules_v1, create_offline_stats_index_copy,
                PostFloorAuditInputs,
            };
            use std::path::Path;
            let audit_inputs = PostFloorAuditInputs {
                snapshot: Path::new(required(&args, "snapshot")?),
                native_manifest: Path::new(required(&args, "native-manifest")?),
                sequences: Path::new(required(&args, "manifest")?),
                floor_report: Path::new(required(&args, "floor-report")?),
                target: Path::new(required(&args, "target-path")?),
                pins: Path::new(required(&args, "pins")?),
                approved_pins_sha256: required(&args, "pins-sha256")?,
                target_quiesced: true,
            };
            if index_copy {
                let report = create_offline_stats_index_copy(
                    &audit_inputs,
                    Path::new(required(&args, "derived-target-path")?),
                )
                .await?;
                println!("{}", serde_json::to_string(&report)?);
            } else if projection {
                let report = audit_offline_stats_projection_copy(
                    &audit_inputs,
                    Path::new(required(&args, "derived-target-path")?),
                    required(&args, "derived-main-sha256")?,
                    required(&args, "derived-wal-sha256")?,
                )
                .await?;
                println!("{}", serde_json::to_string(&report)?);
            } else if args.command == "audit-offline-cursed-rag-vectors" {
                let report = audit_offline_cursed_rag_vectors(&audit_inputs).await?;
                println!("{}", serde_json::to_string(&report)?);
            } else if args.command == "audit-offline-cursed-rag" {
                let report = audit_offline_cursed_rag(&audit_inputs).await?;
                println!("{}", serde_json::to_string(&report)?);
            } else if args.command == "audit-post-floor-composite-voice-v3-ordered-reactions-v1" {
                let report =
                    audit_post_floor_composite_voice_v3_ordered_reactions_v1(&audit_inputs).await?;
                println!("{}", serde_json::to_string(&report)?);
            } else if args.command == "audit-post-floor-ordered-rules-v1" {
                let report = audit_post_floor_ordered_rules_v1(&audit_inputs).await?;
                println!("{}", serde_json::to_string(&report)?);
            } else {
                let report = audit_post_floor_composite_voice_v3(&audit_inputs).await?;
                println!("{}", serde_json::to_string(&report)?);
            }
        }
        "plan" => {
            if args.tables.is_empty() {
                bail!("plan requires at least one --table");
            }
            let plan = build_plan(
                &pg_url(&args)?,
                &schema(&args),
                &args.tables,
                batch_size(&args)?,
            )
            .await?;
            print!(
                "{}",
                render_plan(&plan, args.values.get("turso-path").map(|s| s.as_str()))
            );
        }
        "install-capture" => {
            if args.tables.is_empty() {
                bail!("install-capture requires at least one --table");
            }
            let installed = install_capture(&pg_url(&args)?, &schema(&args), &args.tables).await?;
            println!("capture_triggers_installed={installed}");
        }
        "export" | "export-native-ordered" => {
            if args.tables.is_empty() {
                bail!("export requires at least one --table");
            }
            let out = required(&args, "out")?;
            let (header, rows) = if args.command == "export-native-ordered" {
                export_snapshot_to_file_ordered(&pg_url(&args)?, &schema(&args), &args.tables, out)
                    .await?
            } else {
                export_snapshot_to_file(&pg_url(&args)?, &schema(&args), &args.tables, out).await?
            };
            println!(
                "snapshot_exported id={} watermark={} tables={} rows={} out={}",
                header.snapshot_id,
                header.watermark_change_seq,
                header.tables.len(),
                rows,
                out
            );
        }
        "import" => {
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let report = import_snapshot(
                &snapshot,
                required(&args, "turso-path")?,
                &ImportOptions {
                    batch_size: batch_size(&args)?,
                    fail_after_batches: opt_usize(&args, "fail-after-batches")?,
                },
            )
            .await?;
            println!(
                "snapshot_imported id={} batches_seen={} imported={} skipped={} rows={}",
                report.snapshot_id,
                report.batches_seen,
                report.batches_imported,
                report.batches_skipped,
                report.rows_imported
            );
        }
        "replay" => {
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let report = replay_changes(
                &pg_url(&args)?,
                &snapshot,
                required(&args, "turso-path")?,
                &ReplayOptions {
                    batch_size: batch_size(&args)?,
                    fail_after_changes: opt_usize(&args, "fail-after-changes")?,
                },
            )
            .await?;
            println!(
                "changes_replayed from={} to={} applied={}",
                report.from_seq, report.to_seq, report.changes_applied
            );
        }
        "audit" | "audit-live" => {
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let report = if args.command == "audit-live" {
                audit_live(&pg_url(&args)?, &snapshot, required(&args, "turso-path")?).await?
            } else {
                audit_snapshot_data(&snapshot, required(&args, "turso-path")?).await?
            };
            println!(
                "audit ok={} mode={} meta_matches={} rows_match={} journal_position_match={} last_change_seq={:?} expected_change_seq={:?} snapshot={} watermark={} fk_violations={} batches_rows_match={} tombstones_absent={} tombstone_count={}",
                report.ok,
                report.mode,
                report.meta_matches,
                report.rows_match,
                report.journal_position_match,
                report.last_change_seq,
                report.expected_change_seq,
                report.snapshot_id,
                report.watermark,
                report.fk_violations.len(),
                report.batch_rows_match,
                report.tombstones_absent,
                report.tombstone_count
            );
            for table in &report.tables {
                println!(
                    "table {} snapshot_rows={} turso_rows={} matched={} missing={:?} extra={:?} mismatched={:?}",
                    table.table,
                    table.snapshot_rows,
                    table.turso_rows,
                    table.matched_rows,
                    table.missing,
                    table.extra,
                    table.mismatched
                );
            }
            if !report.ok {
                bail!("parity audit failed");
            }
        }
        "capture-native-schema-streamed" => {
            let policy = match args.values.get("domain").map(String::as_str) {
                None => None,
                Some("manual-moderation-v1") => Some(NativeImportPolicy::ManualModerationV1),
                Some("unified-data-v1") => Some(NativeImportPolicy::UnifiedDataV1),
                Some("gemma2-generation-v2") => Some(NativeImportPolicy::Gemma2GenerationV2),
                Some("unified-data-gemma2-v2") => Some(NativeImportPolicy::UnifiedDataGemma2V2),
                Some("ask-delivery-v2") => Some(NativeImportPolicy::AskDeliveryV2),
                Some("report-delivery-v2") => Some(NativeImportPolicy::ReportDeliveryV2),
                Some("unified-composite-v2") => Some(NativeImportPolicy::UnifiedCompositeV2),
                Some("unified-composite-voice-v3") => {
                    Some(NativeImportPolicy::UnifiedCompositeVoiceV3)
                }
                Some("unified-composite-voice-v3-ordered-reactions-v1") => {
                    Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsV1)
                }
                Some("unified-composite-voice-v3-ordered-reactions-rules-v1") => {
                    Some(NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1)
                }
                Some(other) => bail!("unsupported native capture domain {other}"),
            };
            let manifest = capture_native_schema_manifest_streamed_with_policy(
                required(&args, "snapshot")?,
                required(&args, "reference-path")?,
                policy,
            )
            .await?;
            write_native_schema_manifest(&manifest, required(&args, "out")?)?;
            println!(
                "native_schema_objects={} writable_target_supported=false",
                manifest.evidence.objects.len()
            );
        }
        "capture-native-schema" => {
            if args.values.contains_key("domain") {
                bail!("native capture domain requires streamed mode");
            }
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let manifest =
                capture_native_schema_manifest(&snapshot, required(&args, "reference-path")?)
                    .await?;
            write_native_schema_manifest(&manifest, required(&args, "out")?)?;
            println!(
                "native_schema_objects={} writable_target_supported=false",
                manifest.evidence.objects.len()
            );
        }
        "import-native-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("native stream import requires --target-quiesced true");
            }
            let manifest = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let domain = match args.values.get("domain").map(String::as_str) {
                None => None,
                Some("voice-v1") => Some(NativeImportDomain::VoiceV1),
                Some("reaction-v1") => Some(NativeImportDomain::ReactionV1),
                Some("membership-v1") => Some(NativeImportDomain::MembershipV1),
                Some("manual-moderation-v1") => Some(NativeImportDomain::ManualModerationV1),
                Some("unified-data-v1") => Some(NativeImportDomain::UnifiedDataV1),
                Some("gemma2-generation-v2") => Some(NativeImportDomain::Gemma2GenerationV2),
                Some("unified-data-gemma2-v2") => Some(NativeImportDomain::UnifiedDataGemma2V2),
                Some("archive-combined-v1") => Some(NativeImportDomain::ArchiveCombinedV1),
                Some("archive-derived-storage-v1") => {
                    Some(NativeImportDomain::ArchiveDerivedStorageV1)
                }
                Some("spam-label-v1") => Some(NativeImportDomain::SpamLabelV1),
                Some("audit-action-storage-v1") => Some(NativeImportDomain::AuditActionStorageV1),
                Some("combined-decision-storage-v1") => {
                    Some(NativeImportDomain::CombinedDecisionStorageV1)
                }
                Some("combined-decision-avatar-review-storage-v1") => {
                    Some(NativeImportDomain::CombinedDecisionAvatarReviewStorageV1)
                }
                Some("archive-combined-url-v1") => Some(NativeImportDomain::CombinedUrlV1),
                Some("archive-ask-dispatch-v1") => Some(NativeImportDomain::CombinedAskDispatchV1),
                Some("ask-delivery-v2") => Some(NativeImportDomain::AskDeliveryV2),
                Some("report-delivery-v2") => Some(NativeImportDomain::ReportDeliveryV2),
                Some("unified-composite-v2") => Some(NativeImportDomain::UnifiedCompositeV2),
                Some("unified-composite-voice-v3") => {
                    Some(NativeImportDomain::UnifiedCompositeVoiceV3)
                }
                Some("unified-composite-voice-v3-ordered-reactions-v1") => {
                    Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsV1)
                }
                Some("unified-composite-voice-v3-ordered-reactions-rules-v1") => {
                    Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1)
                }
                Some("ask-storage-v1") => Some(NativeImportDomain::AskStorageV1),
                Some("voice-v2-legacy-upgrade") => Some(NativeImportDomain::VoiceV2LegacyUpgrade),
                Some("archive-combined-qr-gemma2-v1") => {
                    Some(NativeImportDomain::CombinedQrGemma2V1)
                }
                Some("core-identity-storage-v1") => Some(NativeImportDomain::CoreIdentityStorageV1),
                Some("moderation-reports-storage-v1") => {
                    Some(NativeImportDomain::ModerationReportsStorageV1)
                }
                Some("avatar-storage-v1") => Some(NativeImportDomain::AvatarStorageV1),
                Some("research-storage-v1") => Some(NativeImportDomain::ResearchStorageV1),
                Some(other) => bail!("unsupported native domain {other}"),
            };
            let report = import_native_streamed_snapshot_domain(
                required(&args, "snapshot")?,
                &manifest,
                required(&args, "turso-path")?,
                &ImportOptions {
                    batch_size: batch_size(&args)?,
                    fail_after_batches: opt_usize(&args, "fail-after-batches")?,
                },
                true,
                domain,
            )
            .await?;
            println!(
                "native_snapshot_imported={} imported={} skipped={} writable_target_supported=false",
                report.snapshot_id, report.batches_imported, report.batches_skipped
            );
        }
        "import-native" | "replay-native" | "replay-native-cascade-rehearsal" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("native mode requires --target-quiesced true")
            }
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let manifest = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let path = required(&args, "turso-path")?;
            if args.command == "import-native" {
                let report = import_native_snapshot(
                    &snapshot,
                    &manifest,
                    path,
                    &ImportOptions {
                        batch_size: batch_size(&args)?,
                        fail_after_batches: opt_usize(&args, "fail-after-batches")?,
                    },
                    true,
                )
                .await?;
                println!(
                    "native_snapshot_imported={} imported={} skipped={} writable_target_supported=false",
                    report.snapshot_id, report.batches_imported, report.batches_skipped
                );
            } else if args.command == "replay-native-cascade-rehearsal" {
                let report = replay_native_cascade_rehearsal(
                    &pg_url(&args)?,
                    &snapshot,
                    &manifest,
                    path,
                    &ReplayOptions {
                        batch_size: batch_size(&args)?,
                        fail_after_changes: opt_usize(&args, "fail-after-changes")?,
                    },
                    true,
                )
                .await?;
                println!(
                    "bounded_cascade_changes={} deduplicated_native_effects={} writable_target_supported=false",
                    report.replay.changes_applied, report.native_effects_deduplicated
                );
            } else {
                let report = replay_native_changes(
                    &pg_url(&args)?,
                    &snapshot,
                    &manifest,
                    path,
                    &ReplayOptions {
                        batch_size: batch_size(&args)?,
                        fail_after_changes: opt_usize(&args, "fail-after-changes")?,
                    },
                    true,
                )
                .await?;
                println!(
                    "native_changes_replayed={} from={} to={} writable_target_supported=false",
                    report.changes_applied, report.from_seq, report.to_seq
                );
            }
        }
        "seed-unified-data-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("unified ID floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report = anatase_turso_migration::id_floor::seed_unified_data_id_floors_streamed(
                required(&args, "snapshot")?,
                &manifest,
                &native,
                required(&args, "target-path")?,
                true,
            )
            .await?;
            println!(
                "unified_data_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-unified-gemma2-v2-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("unified Gemma2 v2 floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report =
                anatase_turso_migration::id_floor::seed_unified_gemma2_v2_id_floors_streamed(
                    required(&args, "snapshot")?,
                    &manifest,
                    &native,
                    required(&args, "target-path")?,
                    true,
                )
                .await?;
            println!(
                "unified_gemma2_v2_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-unified-composite-v2-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("unified composite v2 floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report =
                anatase_turso_migration::id_floor::seed_unified_composite_v2_id_floors_streamed(
                    required(&args, "snapshot")?,
                    &manifest,
                    &native,
                    required(&args, "target-path")?,
                    true,
                )
                .await?;
            println!(
                "unified_composite_v2_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-unified-composite-voice-v3-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("unified composite voice v3 floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report =
                anatase_turso_migration::id_floor::seed_unified_composite_voice_v3_id_floors_streamed(
                    required(&args, "snapshot")?,
                    &manifest,
                    &native,
                    required(&args, "target-path")?,
                    true,
                )
                .await?;
            println!(
                "unified_composite_voice_v3_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-unified-composite-voice-v3-ordered-reactions-v1-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("ordered reaction 67 floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report =
                anatase_turso_migration::id_floor::seed_unified_composite_voice_v3_ordered_reactions_v1_id_floors_streamed(
                    required(&args, "snapshot")?,
                    &manifest,
                    &native,
                    required(&args, "target-path")?,
                    true,
                )
                .await?;
            println!(
                "ordered_reaction_v1_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-unified-ordered-rules-v1-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("ordered rules floor rehearsal requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report = anatase_turso_migration::id_floor::seed_unified_ordered_rules_v1_id_floors_streamed(required(&args, "snapshot")?, &manifest, &native, required(&args, "target-path")?, true).await?;
            println!(
                "ordered_rules_v1_id_floors={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-core-observation-id-floor-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("core identity floor seeding requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report =
                anatase_turso_migration::id_floor::seed_core_observation_id_floor_streamed(
                    required(&args, "snapshot")?,
                    &manifest,
                    &native,
                    required(&args, "target-path")?,
                    true,
                )
                .await?;
            println!(
                "core_identity_floor={} writable_target_supported=false",
                serde_json::to_string(&report)?
            );
        }
        "seed-wal-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("ID floor seeding requires --target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let reports = anatase_turso_migration::id_floor::seed_wal_id_floors_streamed(
                required(&args, "snapshot")?,
                &manifest,
                &native,
                required(&args, "target-path")?,
                true,
            )
            .await?;
            println!(
                "id_floors_seeded={} writable_target_supported=false",
                reports.len()
            );
        }
        "capture-sequences-streamed" | "audit-sequences-streamed" => {
            if required(&args, "source-quiesced")? != "true" {
                bail!("sequence commands require --source-quiesced true");
            }
            let path = required(&args, "snapshot")?;
            let url = pg_url(&args)?;
            if args.command == "capture-sequences-streamed" {
                let manifest = capture_sequence_manifest_streamed(&url, path, true).await?;
                write_sequence_manifest(&manifest, required(&args, "out")?)?;
                println!(
                    "sequences_captured={} writable_target_supported=false",
                    manifest.evidence.sequences.len()
                );
            } else {
                let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
                audit_sequence_manifest_streamed(&url, path, &manifest, true).await?;
                println!("sequence_source_audit=pass writable_target_supported=false");
            }
        }
        "seed-wal-id-floors" => {
            if required(&args, "target-quiesced")? != "true" {
                bail!("ID floor seeding requires --target-quiesced true");
            }
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let reports = anatase_turso_migration::id_floor::seed_wal_id_floors(
                &snapshot,
                &manifest,
                required(&args, "target-path")?,
                true,
            )
            .await?;
            println!(
                "id_floors_seeded={} writable_target_supported=false",
                reports.len()
            );
        }
        "capture-sequences" | "audit-sequences" => {
            if required(&args, "source-quiesced")? != "true" {
                bail!("sequence commands require --source-quiesced true");
            }
            let snapshot = read_snapshot_file(required(&args, "snapshot")?)?;
            let url = pg_url(&args)?;
            if args.command == "capture-sequences" {
                let manifest = capture_sequence_manifest(&url, &snapshot, true).await?;
                write_sequence_manifest(&manifest, required(&args, "out")?)?;
                println!(
                    "sequences_captured={} writable_target_supported=false",
                    manifest.evidence.sequences.len()
                );
            } else {
                let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
                audit_sequence_manifest(&url, &snapshot, &manifest, true).await?;
                println!("sequence_source_audit=pass writable_target_supported=false");
            }
        }
        other => {
            print_usage();
            bail!("unknown subcommand {other:?}");
        }
    }
    Ok(())
}
