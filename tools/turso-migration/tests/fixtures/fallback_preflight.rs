//! Mandatory actual synthetic PG source→Turso→separately reconstructed PG
//! fallback historical preflight. This is not restore-lineage or authority.
use super::pin;
use anatase_turso_migration::{
    model::quote_identifier,
    turso::post_floor::{PostFloorPins, ORDERED_RULES_POST_FLOOR_PINS_FORMAT},
};
use anyhow::{ensure, Context, Result};
use sqlx::{
    postgres::{PgConnectOptions, PgConnection},
    Connection as _,
};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output},
};

const SOURCE: &str = "synthetic_scope79_ci_source";
const FALLBACK: &str = "synthetic_scope79_ci_fallback";
const INSTANCE: &str = "synthetic-fallback-ci";
const CHAT: i64 = -1004242;
const CHANNEL: i64 = -1004243;
const DOMAIN: &str = "unified-composite-voice-v3-ordered-reactions-rules-v1";
const SEED: &str = r#"
INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at)
SELECT -1004242,i,7000+i,'synthetic-ci '||i,jsonb_build_object('message_id',i,'chat',jsonb_build_object('id',-1004242,'title','Synthetic','type','supergroup'),'date',1767225600+i,'from',jsonb_build_object('id',7000+i,'first_name','Synthetic','is_bot',false),'text','synthetic-ci '||i),
       '2026-01-01 00:00:00+00'::timestamptz+i*interval '1 second',
       '2026-01-01 00:00:00+00'::timestamptz+i*interval '1 second'
FROM generate_series(1,3) i;
INSERT INTO bot_settings(key,value,updated_at) VALUES
 ('synthetic:é','v1','2026-01-01 00:00:00+00'),('synthetic:Z','v2','2026-01-01 00:00:00+00');
INSERT INTO rule_scope_state(bot_id,chat_id,rule_id,state_key,value_json,version,updated_at) VALUES
 (12345,-1004242,'synthetic-rule','a',NULL,1,'2026-01-01 00:00:00+00'),
 (12345,-1004242,'synthetic-rule','é','null'::jsonb,2,'2026-01-01 00:00:00+00');
"#;

fn private_write(path: &Path, bytes: impl AsRef<[u8]>) -> Result<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

struct Harness {
    root: PathBuf,
    work: PathBuf,
    migrate: PathBuf,
    provision: PathBuf,
}
impl Harness {
    fn command(&self, bin: impl AsRef<Path>) -> Command {
        let mut cmd = Command::new(bin.as_ref());
        cmd.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", self.work.join("home"))
            .current_dir(&self.work);
        // Dedicated test fixture URLs explicitly carry any synthetic
        // service authentication; do not inherit ambient database secrets.
        cmd
    }
    fn checked(&self, mut cmd: Command) -> Result<Output> {
        let out = cmd.output()?;
        ensure!(
            out.status.success(),
            "synthetic fixture command failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(out)
    }
    fn cli(&self, args: &[&str]) -> Result<Output> {
        Ok(self
            .command(env!("CARGO_BIN_EXE_anatase-turso-migration"))
            .args(args)
            .output()?)
    }
    fn cli_ok(&self, args: &[&str]) -> Result<Output> {
        self.checked(self.cli_cmd(args))
    }
    fn cli_cmd(&self, args: &[&str]) -> Command {
        let mut cmd = self.command(env!("CARGO_BIN_EXE_anatase-turso-migration"));
        cmd.args(args);
        cmd
    }
    fn application(&self, bin: &Path, url: &str, name: &str, profile: Option<&Path>) -> Result<()> {
        let mut cmd = self.command(bin);
        cmd.env("ENV_FILE", "/dev/null")
            .env("DATABASE_URL", url)
            .env("ANATASE_EXPECTED_DATABASE_NAME", name);
        if let Some(profile) = profile {
            cmd.env("LLM_PROFILES_PATH", profile)
                .arg("--confirm-scope-change");
        }
        self.checked(cmd)?;
        Ok(())
    }
}

async fn empty_local(url: &str, name: &str) -> Result<PgConnection> {
    let opts: PgConnectOptions = url.parse()?;
    ensure!(
        opts.get_database() == Some(name)
            && (opts.get_socket().is_some_and(|p| p.is_absolute())
                || opts.get_host() == "127.0.0.1"),
        "dedicated local synthetic PG fixture required"
    );
    let mut pg = PgConnection::connect(url).await?;
    let (database,local):(String,bool)=sqlx::query_as("SELECT current_database()::text,inet_server_addr() IS NULL OR inet_server_addr()<<='127.0.0.0/8'::inet")
        .fetch_one(&mut pg).await?;
    ensure!(database == name && local, "wrong synthetic fixture");
    let empty:bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN('r','p','f')) AND to_regnamespace('mcp_private') IS NULL")
        .fetch_one(&mut pg).await?;
    ensure!(empty, "synthetic fixture already populated");
    sqlx::query("SET TIME ZONE 'UTC'").execute(&mut pg).await?;
    Ok(pg)
}

#[derive(PartialEq, Eq)]
struct Fingerprint {
    payload: Vec<String>,
    scope: Vec<String>,
}

async fn fingerprint(
    pg: &mut PgConnection,
    header: &anatase_turso_migration::SnapshotHeader,
    seq: &anatase_turso_migration::sequences::SequenceManifest,
) -> Result<Fingerprint> {
    let mut all = Vec::new();
    for t in &header.tables {
        all.push(t.name.clone());
        let rel = format!(
            "{}.{}",
            quote_identifier(&t.schema)?,
            quote_identifier(&t.name)?
        );
        let keys = t
            .primary_key
            .iter()
            .map(|k| quote_identifier(k))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        // row_to_json(t) would collapse SQL NULL and a JSON null. Cast
        // each field to text independently before JSON-array framing:
        // SQL NULL remains null, a JSON null becomes the string "null".
        let cols = t
            .columns
            .iter()
            .map(|c| Ok(format!("t.{}::text", quote_identifier(&c.name)?)))
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let sql =
            format!("SELECT to_json(ARRAY[{cols}]::text[])::text FROM {rel} t ORDER BY {keys}");
        all.extend(
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut *pg)
                .await?,
        );
    }
    for s in &seq.evidence.sequences {
        all.push(s.sequence_name.clone());
        let sql = format!(
            "SELECT last_value::text || ':' || is_called::text FROM {}.{}",
            quote_identifier(&s.sequence_schema)?,
            quote_identifier(&s.sequence_name)?
        );
        all.push(
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_one(&mut *pg)
                .await?,
        );
    }
    let scope = sqlx::query_scalar::<_, String>(
        "SELECT row_to_json(x)::text FROM mcp_private.instance_scope x",
    )
    .fetch_all(&mut *pg)
    .await?;
    all.extend(sqlx::query_scalar::<_,String>("SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN('r','p','f') ORDER BY c.relname").fetch_all(&mut *pg).await?);
    Ok(Fingerprint {
        payload: all,
        scope,
    })
}

#[tokio::test]
#[ignore = "requires two dedicated empty local synthetic PG databases and real built application migrate/provision binaries"]
async fn actual_rules79_fallback_preflight_reconstructed_pg_cli() -> Result<()> {
    let source_url = std::env::var("ANATASE_TEST_FALLBACK_SOURCE_URL")?;
    let fallback_url = std::env::var("ANATASE_TEST_FALLBACK_PG_URL")?;
    ensure!(
        source_url != fallback_url,
        "separate source/fallback databases required"
    );
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let work = temp.path().canonicalize()?;
    fs::create_dir(work.join("home"))?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let h = Harness {
        root,
        work: work.clone(),
        migrate: PathBuf::from(std::env::var("ANATASE_TEST_FALLBACK_MIGRATE_BIN")?)
            .canonicalize()?,
        provision: PathBuf::from(std::env::var("ANATASE_TEST_FALLBACK_PROVISION_BIN")?)
            .canonicalize()?,
    };
    let mut source = empty_local(&source_url, SOURCE).await?;
    let mut fallback = empty_local(&fallback_url, FALLBACK).await?;
    let profile = work.join("synthetic-profile.toml");
    let config = fs::read_to_string(h.root.join("config/llm_profiles.toml.example"))?
        .replace("id = \"nedonews\"", "id = \"synthetic-fallback-ci\"")
        .replace(
            "display_name = \"НедоNews\"",
            "display_name = \"Synthetic CI\"",
        )
        .replace("-1001932061163", "-1004242")
        .replace("-1001575496091", "-1004243")
        .replace("5939287960", "12345");
    private_write(&profile, &config)?;
    for (url, name) in [(&source_url, SOURCE), (&fallback_url, FALLBACK)] {
        h.application(&h.migrate, url, name, None)?;
        h.application(&h.provision, url, name, Some(&profile))?;
    }
    let contract: Vec<anatase_turso_migration::TableSchema> =
        serde_json::from_slice(&fs::read(h.root.join(
            "tools/turso-migration/real-schema/unified-ordered-rules-v1-source-contract.json",
        ))?)?;
    assert_eq!(contract.len(), 79);
    let mut capture = vec!["install-capture", "--pg-url", &source_url];
    for table in &contract {
        capture.extend(["--table", &table.name]);
    }
    h.cli_ok(&capture)?;
    sqlx::raw_sql(SEED).execute(&mut source).await?;
    sqlx::raw_sql(SEED).execute(&mut fallback).await?;
    let snapshot = work.join("snapshot.jsonl");
    let scope = work.join("scope.json");
    let snapshot_s = snapshot.to_str().context("snapshot path")?;
    let scope_s = scope.to_str().context("scope path")?;
    let mut export = vec![
        "export-native-ordered-with-scope",
        "--pg-url",
        &source_url,
        "--out",
        snapshot_s,
        "--scope-out",
        scope_s,
    ];
    for table in &contract {
        export.extend(["--table", &table.name]);
    }
    h.cli_ok(&export)?;
    let scope_fact: serde_json::Value = serde_json::from_slice(&fs::read(&scope)?)?;
    assert_eq!(scope_fact["instance_id"], INSTANCE);
    assert_eq!(scope_fact["discussion_chat_id"], CHAT);
    assert_eq!(scope_fact["source_channel_id"], CHANNEL);
    let sequences = work.join("sequences.json");
    let sequences_s = sequences.to_str().context("sequence path")?;
    h.cli_ok(&[
        "capture-sequences-streamed",
        "--pg-url",
        &source_url,
        "--snapshot",
        snapshot_s,
        "--source-quiesced",
        "true",
        "--out",
        sequences_s,
    ])?;
    let reference_dir = work.join("reference");
    let mut prepare = h.command("python3");
    prepare
        .arg(h.root.join("scripts/prepare_native79_fixture.py"))
        .arg("dense")
        .arg(&reference_dir);
    h.checked(prepare)?;
    let reference = reference_dir.join("reference.db");
    let target = work.join("target.db");
    let wal = work.join("target.db-wal");
    for (a, b) in [
        (&reference, &target),
        (&reference_dir.join("reference.db-wal"), &wal),
    ] {
        fs::copy(a, b)?;
        fs::set_permissions(b, fs::Permissions::from_mode(0o600))?;
    }
    let target_s = target.to_str().context("target path")?;
    let manifest = work.join("manifest.json");
    let manifest_s = manifest.to_str().context("manifest path")?;
    h.cli_ok(&[
        "capture-native-schema-streamed",
        "--snapshot",
        snapshot_s,
        "--reference-path",
        reference.to_str().context("reference")?,
        "--domain",
        DOMAIN,
        "--out",
        manifest_s,
    ])?;
    h.cli_ok(&[
        "import-native-streamed",
        "--snapshot",
        snapshot_s,
        "--native-manifest",
        manifest_s,
        "--turso-path",
        target_s,
        "--target-quiesced",
        "true",
        "--batch-size",
        "100",
        "--domain",
        DOMAIN,
    ])?;
    let floor = work.join("floors.log");
    let floor_s = floor.to_str().context("floor report")?;
    let seed = h.cli_ok(&[
        "seed-unified-ordered-rules-v1-id-floors-streamed",
        "--snapshot",
        snapshot_s,
        "--manifest",
        sequences_s,
        "--native-manifest",
        manifest_s,
        "--target-path",
        target_s,
        "--target-quiesced",
        "true",
    ])?;
    private_write(&floor, seed.stdout)?;
    for p in [&snapshot, &scope, &sequences, &manifest, &target, &wal] {
        fs::set_permissions(p, fs::Permissions::from_mode(0o600))?;
    }
    let pins = PostFloorPins {
        format: ORDERED_RULES_POST_FLOOR_PINS_FORMAT.into(),
        snapshot: pin(&snapshot)?,
        native_manifest: pin(&manifest)?,
        sequences: pin(&sequences)?,
        floor_report: pin(&floor)?,
        main: pin(&target)?,
        wal: Some(pin(&wal)?),
    };
    let pin_path = work.join("pins.json");
    private_write(&pin_path, serde_json::to_vec(&pins)?)?;
    let approved = pin(&pin_path)?.sha256;
    let scope_pin = pin(&scope)?;
    let files = [
        &snapshot, &scope, &sequences, &manifest, &target, &wal, &floor, &pin_path,
    ];
    let captured = files.iter().map(|p| pin(p)).collect::<Result<Vec<_>>>()?;
    let header = anatase_turso_migration::read_snapshot_file(snapshot_s)?.header;
    assert_eq!(header.tables, contract);
    let seq = anatase_turso_migration::sequences::read_sequence_manifest(sequences_s)?;
    // Current physical fallback identity independently observed from the
    // freshly prepared dedicated DB, never inferred from historical scope.
    let (database_oid,system_identifier):(i64,String)=sqlx::query_as("SELECT oid::bigint,(pg_control_system()).system_identifier::text FROM pg_database WHERE datname=current_database()").fetch_one(&mut fallback).await?;
    let oid = database_oid.to_string();
    let wrong_system = (system_identifier.parse::<u64>()? + 1).to_string();
    let chat = CHAT.to_string();
    let channel = CHANNEL.to_string();
    let scope_bytes = scope_pin.bytes.to_string();
    let args = vec![
        "diagnose-fallback-pg-rules79",
        "--snapshot",
        snapshot_s,
        "--native-manifest",
        manifest_s,
        "--manifest",
        sequences_s,
        "--floor-report",
        floor_s,
        "--target-path",
        target_s,
        "--pins",
        pin_path.to_str().context("pins path")?,
        "--pins-sha256",
        &approved,
        "--target-quiesced",
        "true",
        "--scope-artifact",
        scope_s,
        "--scope-sha256",
        &scope_pin.sha256,
        "--scope-bytes",
        &scope_bytes,
        "--expected-instance",
        INSTANCE,
        "--expected-discussion-chat",
        &chat,
        "--expected-source-channel",
        &channel,
        "--fallback-pg-url",
        &fallback_url,
        "--expected-fallback-system-identifier",
        &system_identifier,
        "--expected-fallback-database",
        FALLBACK,
        "--expected-fallback-database-oid",
        &oid,
        "--fallback-quiesced",
        "true",
    ];
    let check_inputs = || -> Result<()> {
        assert_eq!(
            files.iter().map(|p| pin(p)).collect::<Result<Vec<_>>>()?,
            captured
        );
        assert!(!work.join("target.db-shm").exists() && !work.join("target.db-journal").exists());
        Ok(())
    };
    let expected = serde_json::json!({"format":"rules79-fallback-historical-match-v1","tables":79,"rows":8,"foreign_keys":33,"allocators":36,"fallback_identity_matches_expected":true,"historical_scope_matches":true,"historical_baseline_matches":true,"restore_lineage_verified":false,"current_authority":false,"operator_apply_supported":false});
    let baseline = fingerprint(&mut fallback, &header, &seq).await?;
    let positive = h.cli_ok(&args)?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&positive.stdout)?,
        expected
    );
    assert!(
        fingerprint(&mut fallback, &header, &seq).await? == baseline,
        "fallback baseline changed"
    );
    check_inputs()?;
    let refuse = |args: &[&str]| -> Result<()> {
        let out = h.cli(args)?;
        assert!(!out.status.success() && out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr)
            .contains("Rules79 fallback historical match rejected"));
        check_inputs()?;
        Ok(())
    };
    let mut wrong = args.clone();
    let at = wrong
        .iter()
        .position(|v| *v == "--expected-fallback-system-identifier")
        .context("identity flag")?;
    wrong[at + 1] = &wrong_system;
    refuse(&wrong)?;
    assert!(
        fingerprint(&mut fallback, &header, &seq).await? == baseline,
        "fallback baseline changed"
    );
    // Negative mutations are confined to the dedicated disposable fixture;
    // each read-only rejection must leave that changed checkpoint unchanged.
    for (mutate, restore) in [
        (
            "UPDATE telegram_messages SET text='wrong' WHERE id=1",
            "UPDATE telegram_messages SET text='synthetic-ci 1' WHERE id=1",
        ),
        (
            "UPDATE rule_scope_state SET value_json='null'::jsonb WHERE state_key='a'",
            "UPDATE rule_scope_state SET value_json=NULL WHERE state_key='a'",
        ),
        (
            "SELECT setval('telegram_messages_id_seq',4,true)",
            "SELECT setval('telegram_messages_id_seq',3,true)",
        ),
    ] {
        sqlx::raw_sql(mutate).execute(&mut fallback).await?;
        let changed = fingerprint(&mut fallback, &header, &seq).await?;
        assert!(
            changed != baseline,
            "synthetic mutation did not change independent fingerprint"
        );
        refuse(&args)?;
        assert!(
            fingerprint(&mut fallback, &header, &seq).await? == changed,
            "fallback changed after refusal"
        );
        sqlx::raw_sql(restore).execute(&mut fallback).await?;
        assert!(
            fingerprint(&mut fallback, &header, &seq).await? == baseline,
            "fallback baseline changed"
        );
    }
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&h.cli_ok(&args)?.stdout)?,
        expected
    );
    assert!(
        fingerprint(&mut fallback, &header, &seq).await? == baseline,
        "fallback baseline changed"
    );
    check_inputs()?;
    // Use the real provisioner with a different synthetic config, never
    // bypass its protected scope table or create a synthetic authority flag.
    let alternate = work.join("alternate-profile.toml");
    private_write(
        &alternate,
        config.replace(
            "id = \"synthetic-fallback-ci\"",
            "id = \"synthetic-fallback-other\"",
        ),
    )?;
    h.application(&h.provision, &fallback_url, FALLBACK, Some(&alternate))?;
    let changed = fingerprint(&mut fallback, &header, &seq).await?;
    assert!(
        changed != baseline,
        "synthetic mutation did not change independent fingerprint"
    );
    refuse(&args)?;
    assert!(
        fingerprint(&mut fallback, &header, &seq).await? == changed,
        "fallback changed after refusal"
    );
    // Restore the independently specified synthetic scope via the real
    // provisioner. Provision timestamp can legitimately change, so compare
    // ALL payload/allocator/catalogue facts independently and then repeat
    // the exact historical match; the prior full-scope refusal check stays.
    h.application(&h.provision, &fallback_url, FALLBACK, Some(&profile))?;
    assert!(
        fingerprint(&mut fallback, &header, &seq).await?.payload == baseline.payload,
        "scope restoration changed fallback payload or allocator"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&h.cli_ok(&args)?.stdout)?,
        expected
    );
    check_inputs()?;
    // Private exact handoff to the subsequent mandatory cfg(test) writer
    // rehearsal, never an authorization/lineage receipt. These are the
    // independently observed original pins, not repins of changed files.
    let handoff = PathBuf::from(std::env::var("ANATASE_TEST_FALLBACK_REVERSE_HANDOFF_DIR")?);
    ensure!(
        handoff.is_absolute()
            && handoff.canonicalize()? == handoff
            && fs::symlink_metadata(&handoff)?.file_type().is_dir()
            && fs::metadata(&handoff)?.permissions().mode() & 0o077 == 0
            && fs::read_dir(&handoff)?.next().is_none(),
        "private empty synthetic CI handoff required"
    );
    for (from, original_pin) in files.iter().zip(&captured) {
        let to = handoff.join(from.file_name().context("handoff artifact name")?);
        fs::copy(from, &to)?;
        fs::set_permissions(&to, fs::Permissions::from_mode(0o600))?;
        assert_eq!(&pin(&to)?, original_pin);
    }
    private_write(
        &handoff.join("expected.json"),
        serde_json::to_vec(&serde_json::json!({
            "format":"rules79-synthetic-ci-reverse-handoff-v1",
            "approved_pins_sha256":approved,
            "scope_pin":scope_pin,
            "fallback_database":FALLBACK,
            "fallback_database_oid":database_oid,
            "fallback_system_identifier":system_identifier
        }))?,
    )?;
    check_inputs()?;
    Ok(())
}

#[path = "avatar_v2_operator.rs"]
mod avatar_v2_operator;
