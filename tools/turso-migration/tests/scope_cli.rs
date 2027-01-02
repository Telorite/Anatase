//! Actual CLI on a dedicated local synthetic PostgreSQL fixture only.
#![cfg(unix)]
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{
    postgres::{PgConnectOptions, PgConnection},
    Connection,
};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output},
};

fn cli(url: &str, args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
        .env("DATABASE_URL", url)
        .args(args)
        .output()?)
}
fn fail(output: Output) {
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("historical_scope_exported"));
    assert!(!stdout.contains("synthetic-secret-sentinel"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("synthetic-secret-sentinel"));
}
fn scoped(url: &str, out: &Path, scope: &Path) -> Result<Output> {
    cli(
        url,
        &[
            "export-native-ordered-with-scope",
            "--table",
            "scope_cli_fixture",
            "--out",
            out.to_str().context("output path")?,
            "--scope-out",
            scope.to_str().context("scope path")?,
        ],
    )
}

#[tokio::test]
#[ignore = "requires dedicated local synthetic PostgreSQL scope CLI fixture"]
async fn source_scope_capture_cli_private_outputs_and_rejections() -> Result<()> {
    let url = std::env::var("ANATASE_SYNTHETIC_SCOPE_CLI_PG_URL")?;
    let settings: PgConnectOptions = url.parse()?;
    ensure!(
        settings.get_host() == "127.0.0.1"
            && settings.get_database() == Some("synthetic_scope_cli"),
        "dedicated local synthetic CLI fixture required"
    );
    let mut conn = PgConnection::connect(&url).await?;
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut conn)
        .await?;
    ensure!(
        name == "synthetic_scope_cli",
        "wrong synthetic CLI database"
    );
    sqlx::raw_sql("CREATE TABLE public.scope_cli_fixture(id bigint PRIMARY KEY,label text NOT NULL); INSERT INTO public.scope_cli_fixture VALUES(1,'synthetic'); CREATE SCHEMA mcp_private;").execute(&mut conn).await?;
    assert!(
        cli(&url, &["install-capture", "--table", "scope_cli_fixture"])?
            .status
            .success()
    );
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let ordinary = temp.path().join("ordinary.jsonl");
    let out = temp.path().join("snapshot.jsonl");
    let scope = temp.path().join("scope.json");
    let output = cli(
        &url,
        &[
            "export-native-ordered",
            "--table",
            "scope_cli_fixture",
            "--out",
            ordinary.to_str().unwrap(),
        ],
    )?;
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("snapshot_exported id="));
    fail(scoped(&url, &out, &scope)?);
    assert!(!out.exists() && !scope.exists());
    sqlx::raw_sql("CREATE TABLE mcp_private.instance_scope(scope_key boolean NOT NULL, instance_id text NOT NULL, discussion_chat_id bigint NOT NULL, source_channel_id bigint); INSERT INTO mcp_private.instance_scope VALUES(true,'synthetic-instance',-10,-11),(false,'other',-20,NULL);").execute(&mut conn).await?;
    fail(scoped(&url, &out, &scope)?);
    assert!(!out.exists() && !scope.exists());
    sqlx::query("DELETE FROM mcp_private.instance_scope WHERE scope_key=false")
        .execute(&mut conn)
        .await?;
    fail(scoped(&url, &out, &out)?);
    fail(scoped("invalid://synthetic-secret-sentinel", &out, &scope)?);
    fs::write(&scope, "existing-do-not-overwrite")?;
    fail(scoped(&url, &out, &scope)?);
    assert_eq!(fs::read_to_string(&scope)?, "existing-do-not-overwrite");
    assert!(!out.exists());
    fs::remove_file(&scope)?;
    // Unsafe parent and distinct filesystem/directory are rejected before read.
    let unsafe_dir = temp.path().join("unsafe");
    fs::create_dir(&unsafe_dir)?;
    fs::set_permissions(&unsafe_dir, fs::Permissions::from_mode(0o755))?;
    fail(scoped(
        &url,
        &unsafe_dir.join("new.jsonl"),
        &unsafe_dir.join("new.json"),
    )?);
    fail(scoped(&url, &out, &unsafe_dir.join("new.json"))?);
    let output = scoped(&url, &out, &scope)?;
    assert!(
        output.status.success(),
        "synthetic CLI export did not succeed"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.starts_with("historical_scope_exported id=") && stdout.contains("approval=required")
    );
    assert!(!stdout.contains("synthetic-instance"));
    let body = fs::read(&out)?;
    let header: serde_json::Value =
        serde_json::from_slice(body.split(|b| *b == b'\n').next().unwrap())?;
    let bytes = fs::read(&scope)?;
    let fact: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(fact["snapshot_id"], header["snapshot_id"]);
    assert_eq!(fact["rows_sha256"], header["rows_sha256"]);
    assert_eq!(fact["watermark_change_seq"], header["watermark_change_seq"]);
    assert_eq!(
        fact["snapshot_file"]["sha256"],
        anatase_turso_migration::model::hex_encode(&Sha256::digest(&body))
    );
    assert_eq!(fact["snapshot_file"]["bytes"], body.len() as u64);
    assert_eq!(fact["instance_id"], "synthetic-instance");
    assert_eq!(fact["discussion_chat_id"], -10);
    assert_eq!(fact["source_channel_id"], -11);
    for path in [&scope, &out] {
        assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o600);
    }
    fail(scoped(&url, &out, &scope)?);
    assert_eq!(fs::read(&scope)?, bytes);
    assert_eq!(fs::read(&out)?, body);
    fail(scoped(&url, &out, &temp.path().join("another.json"))?);
    assert!(!temp.path().join("another.json").exists());
    // Race a second local task into creation of the artifact destination
    // after preflight but before the actual scope read finishes. The source
    // snapshot can survive, but the pair must fail and preserve peer bytes.
    let raced_out = temp.path().join("raced-snapshot.jsonl");
    let raced_scope = temp.path().join("raced-scope.json");
    sqlx::raw_sql("BEGIN; LOCK TABLE mcp_private.instance_scope IN ACCESS EXCLUSIVE MODE")
        .execute(&mut conn)
        .await?;
    let child = Command::new(env!("CARGO_BIN_EXE_anatase-turso-migration"))
        .env("DATABASE_URL", &url)
        .args([
            "export-native-ordered-with-scope",
            "--table",
            "scope_cli_fixture",
            "--out",
            raced_out.to_str().unwrap(),
            "--scope-out",
            raced_scope.to_str().unwrap(),
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let mut monitor = PgConnection::connect(&url).await?;
    let blocked=tokio::time::timeout(std::time::Duration::from_secs(5),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT scope_key, instance_id, discussion_chat_id, source_channel_id FROM mcp_private.instance_scope%')").fetch_one(&mut monitor).await?;
            if waiting { return Ok::<(),sqlx::Error>(()); }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await;
    if matches!(blocked, Ok(Ok(()))) {
        fs::write(&raced_scope, "peer-won-publish")?;
    }
    sqlx::query("COMMIT").execute(&mut conn).await?;
    let output = child.wait_with_output()?;
    blocked.context("CLI did not reach blocked scope SELECT")??;
    fail(output);
    assert!(raced_out.exists());
    assert_eq!(fs::read_to_string(&raced_scope)?, "peer-won-publish");
    // Explicit separate duplicate options cannot silently override values.
    fail(cli(
        &url,
        &[
            "export-native-ordered-with-scope",
            "--out",
            "one",
            "--out",
            "two",
        ],
    )?);
    Ok(())
}
