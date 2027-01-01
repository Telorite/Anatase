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
    let strict_scope_command = matches!(
        command.as_str(),
        "export-native-ordered-with-scope"
            | "verify-historical-scope-rules79"
            | "diagnose-reverse-rules79"
            | "diagnose-fallback-pg-rules79"
            | "diagnose-reverse-rules79-avatar-claim-v2"
            | "diagnose-fallback-pg-rules79-avatar-claim-v2"
    );
    let strict_v2_storage = matches!(
        command.as_str(),
        "init-unified-ordered-rules-avatar-claim-v2-schema"
            | "seed-unified-ordered-rules-avatar-claim-v2-id-floors-streamed"
            | "audit-post-floor-ordered-rules-avatar-claim-v2"
    ) || (matches!(
        command.as_str(),
        "capture-native-schema-streamed" | "import-native-streamed"
    ) && argv.windows(2).any(|pair| {
        pair[0] == "--domain"
            && pair[1] == "unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2"
    }));
    let mut values = BTreeMap::new();
    let mut tables = Vec::new();
    let mut i = 1;
    while i < argv.len() {
        let arg = &argv[i];
        if arg == "--table" {
            i += 1;
            let value = argv.get(i).with_context(|| {
                if strict_scope_command {
                    "missing historical scope command option value".to_owned()
                } else {
                    format!("missing value for {arg}")
                }
            })?;
            if !tables.contains(value) {
                tables.push(value.clone());
            }
        } else if let Some(key) = arg.strip_prefix("--") {
            let value = argv.get(i + 1).with_context(|| {
                if strict_scope_command {
                    "missing historical scope command option value".to_owned()
                } else {
                    format!("missing value for {arg}")
                }
            })?;
            if values.insert(key.to_string(), value.clone()).is_some() {
                if strict_v2_storage {
                    bail!("duplicate Avatar Claim V2 storage command option");
                }
                if strict_scope_command {
                    bail!("duplicate historical scope command option");
                }
            }
            i += 1;
        } else {
            if strict_scope_command {
                bail!("unexpected historical scope command argument");
            }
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
         \x20 anatase-turso-migration export-native-ordered-with-scope --table T --out PRIVATE_DIR/snapshot.jsonl --scope-out PRIVATE_DIR/scope.json\n\
         \x20 anatase-turso-migration verify-historical-scope-rules79 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true --scope-artifact scope.json --scope-sha256 INDEPENDENT_SHA --scope-bytes N --expected-instance ID --expected-discussion-chat ID --expected-source-channel none|ID\n\
         \x20 anatase-turso-migration diagnose-reverse-rules79 [same flags as verify-historical-scope-rules79] --after-target-path PRIVATE_COPY --after-main-sha256 SHA --after-main-bytes N --after-wal-sha256 SHA_OR_ABSENT --after-wal-bytes N --after-quiesced true (streaming diagnostic only; 64 MiB per-row typed-data bound)\n\
         \x20 anatase-turso-migration diagnose-fallback-pg-rules79 [same flags as verify-historical-scope-rules79] --fallback-pg-url LOCAL_URL --expected-fallback-system-identifier ID --expected-fallback-database DISTINCT_NAME --expected-fallback-database-oid OID --fallback-quiesced true (historical match only; no restore lineage or apply)\n\
         \x20 anatase-turso-migration diagnose-reverse-rules79-avatar-claim-v2 [same flags as diagnose-reverse-rules79, with explicit V2 storage pins] (read-only)\n\
         \x20 anatase-turso-migration diagnose-fallback-pg-rules79-avatar-claim-v2 [same flags as diagnose-fallback-pg-rules79, with explicit V2 storage pins] (read-only)\n\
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
         anatase-turso-migration seed-unified-ordered-rules-avatar-claim-v2-id-floors-streamed --snapshot FINAL --manifest sequences.json --native-manifest schema.json --target-path local-copy.db --target-quiesced true\n\
         anatase-turso-migration seed-wal-id-floors --snapshot FINAL --manifest sequences.json --target-path local.db --target-quiesced true\n\
         anatase-turso-migration init-unified-composite-voice-v3-schema --workspace PRIVATE_EMPTY_DIR\n\
         anatase-turso-migration init-unified-ordered-rules-avatar-claim-v2-schema --workspace PRIVATE_EMPTY_DIR\n\
         anatase-turso-migration audit-post-floor-composite-voice-v3 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-post-floor-composite-voice-v3-ordered-reactions-v1 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-post-floor-ordered-rules-avatar-claim-v2 --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-cursed-rag --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-cursed-rag-vectors --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration create-offline-stats-index-copy --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path BASELINE_DISPOSABLE_COPY --derived-target-path NEW_DISPOSABLE_COPY --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration audit-offline-stats-projection-copy --snapshot FINAL --native-manifest schema.json --manifest sequences.json --floor-report SEED_STDOUT --target-path BASELINE_DISPOSABLE_COPY --derived-target-path NEW_DISPOSABLE_COPY --derived-main-sha256 SHA --derived-wal-sha256 SHA_OR_ABSENT --pins pins.json --pins-sha256 APPROVED_SHA --target-quiesced true\n\
         anatase-turso-migration capture-native-schema --snapshot SNAPSHOT --reference-path EMPTY_DB --out schema.json\n\
         anatase-turso-migration capture-native-schema-streamed --snapshot SNAPSHOT --reference-path EMPTY_DB --out schema.json [--domain unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2]\n\
         anatase-turso-migration import-native-streamed --snapshot SNAPSHOT --native-manifest schema.json --turso-path target.db --target-quiesced true [--batch-size N] [--domain voice-v1|reaction-v1|membership-v1|manual-moderation-v1|archive-combined-v1|archive-derived-storage-v1|spam-label-v1|audit-action-storage-v1|combined-decision-storage-v1|combined-decision-avatar-review-storage-v1|archive-combined-url-v1|archive-ask-dispatch-v1|ask-storage-v1|voice-v2-legacy-upgrade|archive-combined-qr-gemma2-v1|core-identity-storage-v1|moderation-reports-storage-v1|avatar-storage-v1|research-storage-v1|unified-data-v1|gemma2-generation-v2|unified-data-gemma2-v2|ask-delivery-v2|report-delivery-v2|unified-composite-v2|unified-composite-voice-v3|unified-composite-voice-v3-ordered-reactions-v1|unified-composite-voice-v3-ordered-reactions-rules-v1|unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2]\n\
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

// Opt-in exports require fresh names in one owner-private directory. Stage
// both outputs on its filesystem so hard-link publication is atomic and
// no-clobber even if another local task races the preflight. Existing
// export commands keep their previous path/replacement behavior.
#[cfg(unix)]
fn private_scope_output(path: &str) -> Result<std::path::PathBuf> {
    use std::{fs, os::unix::fs::MetadataExt, path::Path};
    let path = Path::new(path);
    let name = path.file_name().context("missing scope output filename")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let meta = fs::symlink_metadata(&parent)?;
    anyhow::ensure!(
        meta.is_dir() && meta.mode() & 0o077 == 0,
        "scope output parent must be an owner-private directory"
    );
    let target = parent.join(name);
    match fs::symlink_metadata(&target) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(target),
        _ => bail!("scope output must be a new file"),
    }
}

#[cfg(unix)]
async fn export_with_scope(args: &Args) -> Result<()> {
    use anatase_turso_migration::{
        pg::export_snapshot_to_file_ordered_with_scope,
        turso::post_floor::write_captured_source_scope,
    };
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    anyhow::ensure!(
        !args.tables.is_empty()
            && args
                .values
                .keys()
                .all(|k| matches!(k.as_str(), "out" | "scope-out" | "pg-url" | "schema")),
        "scope export requires table, out and scope-out only (optional pg-url/schema)"
    );
    let out = private_scope_output(required(args, "out")?)?;
    let scope_out = private_scope_output(required(args, "scope-out")?)?;
    anyhow::ensure!(
        out != scope_out && out.parent() == scope_out.parent(),
        "scope export requires distinct new files in the same private directory"
    );
    let parent = out.parent().context("missing output parent")?;
    let staged = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)?;
    anyhow::ensure!(
        std::fs::metadata(parent)?.uid() == std::fs::metadata(staged.path())?.uid(),
        "scope output parent must be owner-private"
    );
    let snapshot = staged.path().join("snapshot.jsonl");
    let artifact = staged.path().join("scope.json");
    let (header, rows, fact) = export_snapshot_to_file_ordered_with_scope(
        &pg_url(args)?,
        &schema(args),
        &args.tables,
        snapshot.to_str().context("non-UTF8 scope export path")?,
    )
    .await
    .map_err(|_| anyhow::anyhow!("source snapshot with historical scope capture failed"))?;
    write_captured_source_scope(&fact, &artifact)
        .map_err(|_| anyhow::anyhow!("historical scope artifact preparation failed"))?;
    // Publish snapshot first. If scope publication fails after this point,
    // keep the valid snapshot; a nonzero result and absence of success
    // marker mean no complete pair. Never delete a racing caller's file.
    std::fs::hard_link(&snapshot, &out).context("publish new scoped source snapshot")?;
    std::fs::hard_link(&artifact, &scope_out)
        .context("publish new historical scope artifact (snapshot alone is not scope proof)")?;
    println!(
        "historical_scope_exported id={} watermark={} tables={} rows={} approval=required",
        header.snapshot_id,
        header.watermark_change_seq,
        header.tables.len(),
        rows
    );
    Ok(())
}
#[cfg(not(unix))]
async fn export_with_scope(_args: &Args) -> Result<()> {
    bail!("historical scope export requires Unix private file permissions")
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
        "init-unified-ordered-rules-avatar-claim-v2-schema" => {
            if !args.tables.is_empty()
                || args.values.len() != 1
                || !args.values.contains_key("workspace")
            {
                bail!("initializer accepts only --workspace, no SQL or source connection");
            }
            let receipt = anatase_turso_migration::native_schema::initialize_ordered_rules_avatar_claim_v2_pair(
                std::path::Path::new(required(&args,"workspace")?)
            ).await?;
            println!("{}", serde_json::to_string(&receipt)?);
        }
        "audit-post-floor-composite-voice-v3"
        | "audit-post-floor-composite-voice-v3-ordered-reactions-v1"
        | "audit-post-floor-ordered-rules-v1"
        | "audit-post-floor-ordered-rules-avatar-claim-v2"
        | "verify-historical-scope-rules79"
        | "diagnose-reverse-rules79"
        | "diagnose-fallback-pg-rules79"
        | "diagnose-reverse-rules79-avatar-claim-v2"
        | "diagnose-fallback-pg-rules79-avatar-claim-v2"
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
            let avatar_v2_diagnostic = matches!(
                args.command.as_str(),
                "diagnose-reverse-rules79-avatar-claim-v2"
                    | "diagnose-fallback-pg-rules79-avatar-claim-v2"
            );
            let reverse_diagnostic = matches!(
                args.command.as_str(),
                "diagnose-reverse-rules79" | "diagnose-reverse-rules79-avatar-claim-v2"
            );
            let fallback_diagnostic = matches!(
                args.command.as_str(),
                "diagnose-fallback-pg-rules79" | "diagnose-fallback-pg-rules79-avatar-claim-v2"
            );
            let scope_verify = args.command == "verify-historical-scope-rules79"
                || reverse_diagnostic
                || fallback_diagnostic;
            if scope_verify {
                inputs.extend([
                    "scope-artifact",
                    "scope-sha256",
                    "scope-bytes",
                    "expected-instance",
                    "expected-discussion-chat",
                    "expected-source-channel",
                ]);
            }
            if fallback_diagnostic {
                inputs.extend([
                    "fallback-pg-url",
                    "expected-fallback-system-identifier",
                    "expected-fallback-database",
                    "expected-fallback-database-oid",
                    "fallback-quiesced",
                ]);
            }
            if reverse_diagnostic {
                inputs.extend([
                    "after-target-path",
                    "after-main-sha256",
                    "after-main-bytes",
                    "after-wal-sha256",
                    "after-wal-bytes",
                    "after-quiesced",
                ]);
            }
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
                audit_post_floor_ordered_rules_avatar_claim_v2, audit_post_floor_ordered_rules_v1,
                create_offline_stats_index_copy, PostFloorAuditInputs,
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
            if scope_verify {
                use anatase_turso_migration::turso::post_floor::{
                    verify_ordered_rules_read_only_origin, verify_rules79_historical_scope, FilePin,
                };
                let scope_pin = FilePin {
                    sha256: required(&args, "scope-sha256")?.into(),
                    bytes: required(&args, "scope-bytes")?
                        .parse()
                        .context("parse scope length")?,
                };
                let expected_discussion = required(&args, "expected-discussion-chat")?
                    .parse()
                    .context("parse expected discussion id")?;
                let expected_channel = match required(&args, "expected-source-channel")? {
                    "none" => None,
                    value => Some(value.parse().context("parse expected source id")?),
                };
                if fallback_diagnostic {
                    use anatase_turso_migration::turso::post_floor::{
                        diagnose_rules79_avatar_claim_v2_fallback_read_only,
                        diagnose_rules79_fallback_read_only, Rules79FallbackDiagnosticInputs,
                    };
                    let input = Rules79FallbackDiagnosticInputs {
                        baseline: &audit_inputs,
                        scope_artifact: Path::new(required(&args, "scope-artifact")?),
                        scope_pin: &scope_pin,
                        expected_instance: required(&args, "expected-instance")?,
                        expected_discussion_chat: expected_discussion,
                        expected_source_channel: expected_channel,
                        fallback_pg_url: required(&args, "fallback-pg-url")?,
                        expected_fallback_system_identifier: required(
                            &args,
                            "expected-fallback-system-identifier",
                        )?,
                        expected_fallback_database: required(&args, "expected-fallback-database")?,
                        expected_fallback_database_oid: required(
                            &args,
                            "expected-fallback-database-oid",
                        )?
                        .parse()
                        .context("parse expected fallback database oid")?,
                        fallback_quiesced: required(&args, "fallback-quiesced")? == "true",
                    };
                    let report = if avatar_v2_diagnostic {
                        diagnose_rules79_avatar_claim_v2_fallback_read_only(&input).await?
                    } else {
                        diagnose_rules79_fallback_read_only(&input).await?
                    };
                    println!("{}", serde_json::to_string(&report)?);
                    return Ok(());
                }
                if reverse_diagnostic {
                    use anatase_turso_migration::turso::post_floor::{
                        diagnose_rules79_avatar_claim_v2_reverse_read_only,
                        diagnose_rules79_reverse_read_only, Rules79ReverseDiagnosticInputs,
                    };
                    let after_main = FilePin {
                        sha256: required(&args, "after-main-sha256")?.into(),
                        bytes: required(&args, "after-main-bytes")?
                            .parse()
                            .context("parse after main length")?,
                    };
                    let after_wal = match (
                        required(&args, "after-wal-sha256")?,
                        required(&args, "after-wal-bytes")?,
                    ) {
                        ("absent", "0") => None,
                        ("absent", _) => bail!("invalid absent after WAL pin"),
                        (sha, bytes) => Some(FilePin {
                            sha256: sha.into(),
                            bytes: bytes.parse().context("parse after WAL length")?,
                        }),
                    };
                    let input = Rules79ReverseDiagnosticInputs {
                        baseline: &audit_inputs,
                        scope_artifact: Path::new(required(&args, "scope-artifact")?),
                        scope_pin: &scope_pin,
                        expected_instance: required(&args, "expected-instance")?,
                        expected_discussion_chat: expected_discussion,
                        expected_source_channel: expected_channel,
                        after_target: Path::new(required(&args, "after-target-path")?),
                        after_main: &after_main,
                        after_wal: after_wal.as_ref(),
                        after_quiesced: required(&args, "after-quiesced")? == "true",
                    };
                    let report = if avatar_v2_diagnostic {
                        diagnose_rules79_avatar_claim_v2_reverse_read_only(&input).await?
                    } else {
                        diagnose_rules79_reverse_read_only(&input).await?
                    };
                    println!("{}", serde_json::to_string(&report)?);
                    return Ok(());
                }
                let origin = verify_ordered_rules_read_only_origin(&audit_inputs)
                    .await
                    .map_err(|_| anyhow::anyhow!("immutable Rules79 origin verification failed"))?;
                let association = verify_rules79_historical_scope(
                    &origin,
                    Path::new(required(&args, "scope-artifact")?),
                    &scope_pin,
                    required(&args, "expected-instance")?,
                    expected_discussion,
                    expected_channel,
                )
                .map_err(|_| anyhow::anyhow!("historical scope association rejected"))?;
                println!(
                    "historical_scope_association_verified snapshot={} storage_pins_sha256={} scope_sha256={} current_authority=false",
                    association.snapshot_id(),
                    association.storage_pins_sha256(),
                    association.scope_pin().sha256
                );
            } else if index_copy {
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
            } else if args.command == "audit-post-floor-ordered-rules-avatar-claim-v2" {
                let report = audit_post_floor_ordered_rules_avatar_claim_v2(&audit_inputs).await?;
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
        "export-native-ordered-with-scope" => export_with_scope(&args).await?,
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
                Some("unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2") => Some(
                    NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
                ),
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
                Some("unified-composite-voice-v3-ordered-reactions-rules-avatar-claim-v2") => Some(
                    NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2,
                ),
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
        "seed-unified-ordered-rules-avatar-claim-v2-id-floors-streamed" => {
            if required(&args, "target-quiesced")? != "true"
                || !args.tables.is_empty()
                || args.values.len() != 5
            {
                bail!("Avatar Claim V2 floor rehearsal requires exact snapshot, manifest, native-manifest, target-path and target-quiesced true");
            }
            let manifest = read_sequence_manifest(required(&args, "manifest")?)?;
            let native = read_native_schema_manifest(required(&args, "native-manifest")?)?;
            let report = anatase_turso_migration::id_floor::seed_unified_ordered_rules_avatar_claim_v2_id_floors_streamed(
                required(&args, "snapshot")?, &manifest, &native, required(&args, "target-path")?, true
            ).await?;
            println!(
                "ordered_rules_avatar_claim_v2_id_floors={} writable_target_supported=false",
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
