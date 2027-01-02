//! Local operator console. No Telegram client is constructed.
use anyhow::{Context, Result, bail};
use std::{collections::BTreeMap, env, fs};
use telorite_dptree::declarative::{RuleSpec, parse_rule_set_json};
use tg_ai_bot_teloxide::features::rules::{
    governance,
    ingress::Binding,
    loader::ScopeRuleRouter,
    plan::NormalizedEvent,
    registry,
    store::{PgRuleStore, RuleStore, SqliteRuleStore},
};
/// Bounded local file read: operator-supplied bundles/events are untrusted
/// input to this CLI and must not OOM it before parsing even starts.
fn read_bounded(path: impl AsRef<std::path::Path>) -> Result<Vec<u8>> {
    use std::io::Read;
    const MAX: u64 = 16 * 1024 * 1024;
    let mut buf = Vec::new();
    fs::File::open(path)?.take(MAX + 1).read_to_end(&mut buf)?;
    anyhow::ensure!(buf.len() as u64 <= MAX, "input file exceeds 16 MiB");
    Ok(buf)
}
fn read_bounded_string(path: impl AsRef<std::path::Path>) -> Result<String> {
    Ok(String::from_utf8(read_bounded(path)?)?)
}
fn specs(path: String) -> Result<Vec<RuleSpec>> {
    let source = read_bounded_string(path)?;
    if source.trim_start().starts_with('[') {
        Ok(parse_rule_set_json(&source)?)
    } else {
        Ok(vec![RuleSpec::from_json_str(&source)?])
    }
}
fn print_json(v: impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&v)?);
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let mut next = || args.next().context("missing argument; see docs/RULES.md");
    let op = next()?;
    match op.as_str() {
        "help" => {
            print!("{}", registry::generate_help());
            Ok(())
        }
        "dts" => {
            print!("{}", registry::generate_dts());
            Ok(())
        }
        "schema" => print_json(registry::generate_schema_json()),
        "template" => print_json(
            serde_json::from_str::<serde_json::Value>(include_str!(
                "../../testing/rules/rules.json"
            ))?[0]
                .clone(),
        ),
        "export" => print_json(governance::export_rules(&specs(next()?)?)),
        "import" => print_json(
            governance::import_rules_disabled(&serde_json::from_slice(&read_bounded(next()?)?)?)
                .map_err(anyhow::Error::msg)?,
        ),
        "copy" => {
            let src = specs(next()?)?;
            anyhow::ensure!(src.len() == 1, "expected one rule");
            let copy = governance::copy_rule(&src[0], next()?);
            registry::build_registry().compile_rule(&copy)?;
            print_json(copy.to_json_value())
        }
        "order" => {
            let mut items = specs(next()?)?;
            let order = next()?;
            let ids: Vec<_> = order.split(',').collect();
            anyhow::ensure!(
                items.len() == ids.len() && items.iter().all(|s| ids.contains(&s.id.as_str())),
                "supply every id once"
            );
            governance::reorder_rules(&mut items, &ids);
            print_json(
                items
                    .iter()
                    .map(RuleSpec::to_json_value)
                    .collect::<Vec<_>>(),
            )
        }
        "diff" => {
            let load = |path| -> Result<_> {
                Ok(specs(path)?
                    .iter()
                    .map(|s| (s.id.clone(), s.to_json_value()))
                    .collect::<BTreeMap<_, _>>())
            };
            print_json(governance::diff_rule_sets(&load(next()?)?, &load(next()?)?))
        }
        "preview" | "history" => {
            let items = specs(next()?)?;
            let data = read_bounded(next()?)?;
            let events: Vec<NormalizedEvent> = if op == "preview" {
                vec![serde_json::from_slice(&data)?]
            } else {
                serde_json::from_slice(&data)?
            };
            let mut state = BTreeMap::<(i64, i64), BTreeMap<_, _>>::new();
            let mut output = vec![];
            for e in &events {
                let isolated = state.entry((e.bot_id, e.chat_id)).or_default();
                let preview = ScopeRuleRouter::dry_run(&items, e, isolated.clone()).await?;
                if let Some(changes) = preview.state_diff.as_array() {
                    for row in changes {
                        if let (Some(rule), Some(key)) =
                            (row["rule_id"].as_str(), row["key"].as_str())
                        {
                            isolated
                                .insert((rule.to_owned(), key.to_owned()), row["value"].clone());
                        }
                    }
                }
                output.push(preview);
            }
            print_json(
                serde_json::json!({"from":events.iter().map(|e|e.occurred_at).min(),"to":events.iter().map(|e|e.occurred_at).max(),"missing":["prior state","unobserved updates","external statistics"],"results":output}),
            )
        }
        "check" | "status" | "reload" | "rollback" | "unpin" | "revisions" | "trace"
        | "revision-diff" | "simulate" => {
            let binding: Binding = serde_json::from_slice(&read_bounded(next()?)?)?;
            let router = binding.router()?;
            #[cfg(feature = "rules-djs")]
            let router = match env::var("ANATASE_DJS_WASM") {
                Ok(path) => router.with_engine(
                    tg_ai_bot_teloxide::features::rules::djs::load_engine_from_path(&path)
                        .map_err(anyhow::Error::msg)?,
                ),
                Err(_) => router,
            };
            if op == "check" {
                return print_json(router.check().await?.content_hash);
            }
            if op == "simulate" {
                let events: Vec<NormalizedEvent> = serde_json::from_slice(&read_bounded(next()?)?)?;
                let initial: Vec<_> = match args.next() {
                    Some(path) => serde_json::from_slice(&read_bounded(path)?)?,
                    None => vec![],
                };
                return print_json(SqliteRuleStore::simulate(&router, &events, &initial).await?);
            }
            let path = next()?;
            let db: Box<dyn RuleStore> = if path == "--postgres" {
                let url = env::var("ANATASE_RULE_DATABASE_URL")?;
                let pool = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&url)
                    .await
                    .map_err(|_| anyhow::anyhow!("could not open rule database"))?;
                Box::new(PgRuleStore::new(pool))
            } else {
                Box::new(SqliteRuleStore::open(&format!("sqlite://{path}?mode=rwc")).await?)
            };
            let db = db.as_ref();
            let (b, c) = (binding.bot_id, binding.chat_id);
            if op == "trace" {
                let (audit, delivery) = db.diagnostics(b, c, &next()?).await?;
                // Diagnostics leave the process masked (docs/RULES.md):
                // audit reasons and delivery error kinds never carry secrets.
                let text = serde_json::to_string_pretty(
                    &serde_json::json!({"audit":audit,"delivery":delivery}),
                )?;
                println!("{}", governance::mask_secrets(&text));
                return Ok(());
            }
            if op == "revision-diff" {
                let (_, before) = db.revision(b, c, next()?.parse()?).await?;
                let (_, after) = db.revision(b, c, next()?.parse()?).await?;
                return print_json(governance::diff_rule_sets(
                    &serde_json::from_value(before)?,
                    &serde_json::from_value(after)?,
                ));
            }
            if op == "revisions" {
                return print_json(db.revision_info(b, c, 1024).await?);
            }
            if op == "status" {
                return print_json(
                    db.load_active_revision(b, c)
                        .await?
                        .map(|r| (r.revision_id, r.content_hash, r.is_pinned)),
                );
            }
            router.restore(db).await?;
            print_json(match op.as_str() {
                "rollback" => router.rollback_to(db, next()?.parse()?).await?,
                "unpin" => router.unpin(db).await?,
                _ => router.reload(db).await?,
            })
        }
        _ => bail!("unknown local command; see docs/RULES.md"),
    }
}
