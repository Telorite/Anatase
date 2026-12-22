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
