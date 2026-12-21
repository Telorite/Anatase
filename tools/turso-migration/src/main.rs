use anatase_turso_migration::{
    audit_live, audit_snapshot_data, build_plan, export_snapshot, import_snapshot, install_capture,
    read_snapshot_file, render_plan, replay_changes, write_snapshot_file, ImportOptions,
    ReplayOptions,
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
         \x20 anatase-turso-migration import --snapshot snapshot.jsonl --turso-path local.db [--batch-size N] [--fail-after-batches N]\n\
         \x20 anatase-turso-migration replay --snapshot snapshot.jsonl --turso-path local.db [--batch-size N] [--fail-after-changes N]\n\
         \x20 anatase-turso-migration audit --snapshot snapshot.jsonl --turso-path local.db\n\
         \x20 anatase-turso-migration audit-live --snapshot snapshot.jsonl --turso-path local.db\n\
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
        "export" => {
            if args.tables.is_empty() {
                bail!("export requires at least one --table");
            }
            let out = required(&args, "out")?;
            let snapshot = export_snapshot(&pg_url(&args)?, &schema(&args), &args.tables).await?;
            write_snapshot_file(&snapshot, out)?;
            let rows: usize = snapshot.rows_by_table.values().map(|v| v.len()).sum();
            println!(
                "snapshot_exported id={} watermark={} tables={} rows={} out={}",
                snapshot.header.snapshot_id,
                snapshot.header.watermark_change_seq,
                snapshot.header.tables.len(),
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
                "audit ok={} mode={} meta_matches={} snapshot={} watermark={} fk_violations={} batches_rows_match={} tombstones_absent={} tombstone_count={}",
                report.ok,
                report.mode,
                report.meta_matches,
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
        other => {
            print_usage();
            bail!("unknown subcommand {other:?}");
        }
    }
    Ok(())
}
