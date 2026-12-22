use anyhow::{Context, ensure};
use std::{io::Write, path::Path};
use tg_ai_bot_teloxide::features::search_turso::readiness::{prepare, probe_manifest};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [operation, source, output] if operation == "prepare" => {
            let output = Path::new(output);
            ensure!(output.is_absolute(), "ready manifest path must be absolute");
            ensure!(!output.exists(), "ready manifest already exists");
            let parent = output.parent().context("ready manifest has no parent")?;
            let sources = serde_json::from_slice(&std::fs::read(source)?)?;
            let entries = prepare(sources).await?;
            let mut manifest = tempfile::NamedTempFile::new_in(parent)?;
            serde_json::to_writer_pretty(manifest.as_file_mut(), &entries)?;
            writeln!(manifest)?;
            manifest.as_file_mut().sync_all()?;
            manifest.persist_noclobber(output)?;
            println!("ready_instances={}", entries.len());
        }
        [operation, manifest, instance, chat] if operation == "check" => {
            let instance = instance.to_str().context("invalid UTF-8 instance")?;
            let chat = chat.to_str().context("invalid UTF-8 chat")?.parse()?;
            let capture_seq = probe_manifest(Path::new(manifest), instance, chat).await?;
            println!("instance={instance} shadow_ready capture_seq={capture_seq}");
        }
        _ => anyhow::bail!(
            "usage: turso_shadow_prepare prepare SOURCES READY | check READY INSTANCE CHAT"
        ),
    }
    Ok(())
}
