use tg_ai_bot_teloxide::db::{
    build_pool, check_expected_database, check_migration_journals, migrate,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tg_ai_bot_teloxide::app::load_env_file()?;

    let check_only = std::env::args().skip(1).any(|arg| arg == "--check");
    let pool = build_pool().await?;
    if check_only {
        // Read-only operator preflight: report journal drift without
        // applying migrations or touching DDL/ACL.
        check_expected_database(&pool).await?;
        let report = check_migration_journals(&pool).await?;
        println!("migration journal check: {}", report.describe());
        anyhow::ensure!(
            report.is_ready(),
            "migration journals are not ready (see report above)"
        );
        println!("migration journals match the embedded sources");
        return Ok(());
    }
    // check_expected_database runs inside migrate() itself.
    migrate(&pool).await?;
    println!("database migrations applied");
    Ok(())
}
