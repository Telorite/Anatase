use std::process::Command;

fn run_validate(dir: &std::path::Path, explicit_env: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_validate_instance_config"))
        .env_clear()
        .env("ENV_FILE", explicit_env)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn validator_uses_explicit_dotenv_instead_of_local_default() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(".env"), "DATABASE_URL=decoy-fixture\n").unwrap();
    std::fs::write(
        dir.path().join("chosen.env"),
        "TELOXIDE_TOKEN=explicit-fixture\n",
    )
    .unwrap();

    let error = run_validate(dir.path(), "chosen.env");
    assert!(error.contains("DATABASE_URL must be set"), "{error}");
    assert!(!error.contains("explicit-fixture"), "{error}");
}

#[test]
fn validator_does_not_search_parents_for_an_explicit_file() {
    let dir = tempfile::tempdir().unwrap();
    let child = dir.path().join("child");
    std::fs::create_dir(&child).unwrap();
    std::fs::write(
        dir.path().join("chosen.env"),
        "TELOXIDE_TOKEN=parent-fixture\n",
    )
    .unwrap();

    let error = run_validate(&child, "chosen.env");
    assert!(
        error.contains("failed to load dotenv file chosen.env"),
        "{error}"
    );
}

#[test]
fn dev_smoke_rejects_missing_or_ambiguous_chat_before_loading_credentials() {
    let dir = tempfile::tempdir().unwrap();
    for args in [
        &[][..],
        &["--chat-id"][..],
        &["--chat-id", "0"][..],
        &["--chat-id", "-100123", "--chat-id", "-100124"][..],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_dev_bot_smoke_send"))
            .env_clear()
            .current_dir(dir.path())
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("non-zero target chat id"), "{error}");
        assert!(!error.contains(".env.dev"), "{error}");
    }
}

#[test]
fn migrate_checks_explicit_environment_before_opening_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_migrate"))
        .env_clear()
        .env("ENV_FILE", "missing.env")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("failed to load dotenv file missing.env"),
        "{error}"
    );
}

#[test]
fn validator_does_not_log_dotenv_contents_on_parse_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("chosen.env"),
        "TELOXIDE_TOKEN = 'fixture-unclosed\n",
    )
    .unwrap();
    let error = run_validate(dir.path(), "chosen.env");
    assert!(
        error.contains("failed to load dotenv file chosen.env"),
        "{error}"
    );
    assert!(!error.contains("fixture-unclosed"), "{error}");
}

// A deliberately invalid later startup setting gives us a deterministic
// sentinel for backend acceptance, without loading real profiles, secrets,
// contacting Telegram or opening a database.
fn validator_backend_error(dir: &std::path::Path, backend: Option<&std::ffi::OsStr>) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_validate_instance_config"));
    command
        .env_clear()
        .env("ENV_FILE", "chosen.env")
        .env("ANATASE_STARTUP_MIGRATION_MODE", "fixture-invalid")
        .current_dir(dir);
    if let Some(value) = backend {
        command.env("ANATASE_OPS_BACKEND", value);
    }
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    String::from_utf8(output.stderr).unwrap()
}

const BACKEND_REJECTION: &str = "ANATASE_OPS_BACKEND supports only postgres for the bot; use the optional Turso shadow manifest for a scoped read-only check";
const LATER_STARTUP_REJECTION: &str =
    "ANATASE_STARTUP_MIGRATION_MODE must be 'migrate' or 'verify'";

fn validator_backend_fixture(dir: &std::path::Path, dotenv_backend: &str) {
    std::fs::write(
        dir.join("chosen.env"),
        format!(
            "TELOXIDE_TOKEN=synthetic-fixture\nDATABASE_URL=synthetic-fixture\n{dotenv_backend}"
        ),
    )
    .unwrap();
}

#[test]
fn validator_rejects_all_explicit_non_postgres_backends_before_later_startup_checks() {
    use std::ffi::OsStr;
    let dir = tempfile::tempdir().unwrap();
    validator_backend_fixture(dir.path(), "");
    // No normalization: match the original app guard's exact OsString
    // comparison rather than interpreting empty/invalid UTF-8 as unset.
    for value in [
        "turso",
        "",
        "postgre",
        "Postgres",
        " postgres",
        "postgres ",
        "postgresql",
    ] {
        let error = validator_backend_error(dir.path(), Some(OsStr::new(value)));
        assert!(error.contains(BACKEND_REJECTION), "{value:?}: {error}");
        assert!(
            !error.contains(LATER_STARTUP_REJECTION),
            "{value:?}: {error}"
        );
    }
    for accepted in [None, Some(OsStr::new("postgres"))] {
        let error = validator_backend_error(dir.path(), accepted);
        assert!(
            error.contains(LATER_STARTUP_REJECTION),
            "{accepted:?}: {error}"
        );
        assert!(!error.contains(BACKEND_REJECTION), "{accepted:?}: {error}");
    }
}

#[cfg(unix)]
#[test]
fn validator_rejects_non_unicode_backend_instead_of_treating_it_as_unset() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    let dir = tempfile::tempdir().unwrap();
    validator_backend_fixture(dir.path(), "");
    let error = validator_backend_error(dir.path(), Some(OsStr::from_bytes(b"postgres\xff")));
    assert!(error.contains(BACKEND_REJECTION), "{error}");
    assert!(!error.contains(LATER_STARTUP_REJECTION), "{error}");
}

#[test]
fn validator_backend_gate_honours_explicit_dotenv_and_process_override() {
    use std::ffi::OsStr;
    let dir = tempfile::tempdir().unwrap();
    validator_backend_fixture(dir.path(), "ANATASE_OPS_BACKEND=turso\n");
    let error = validator_backend_error(dir.path(), None);
    assert!(error.contains(BACKEND_REJECTION), "{error}");
    let error = validator_backend_error(dir.path(), Some(OsStr::new("postgres")));
    assert!(error.contains(LATER_STARTUP_REJECTION), "{error}");
    validator_backend_fixture(dir.path(), "ANATASE_OPS_BACKEND=postgres\n");
    let error = validator_backend_error(dir.path(), None);
    assert!(error.contains(LATER_STARTUP_REJECTION), "{error}");
    let error = validator_backend_error(dir.path(), Some(OsStr::new("turso")));
    assert!(error.contains(BACKEND_REJECTION), "{error}");
}
