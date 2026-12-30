//! Real embedded backend contract probe; shares the rules schema, not the SQLite driver.
use anyhow::Result;
use turso::{Builder, params, transaction::TransactionBehavior};
const SCHEMA: &str = include_str!("../../../src/features/rules/embedded.sql");
#[tokio::test]
async fn commit_rollback_reopen_and_business_dedup() -> Result<()> {
    let scratch = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/test-tmp");
    std::fs::create_dir_all(&scratch)?;
    let dir = tempfile::tempdir_in(scratch)?;
    let file = dir.path().join("rules.db");
    let file = file.to_str().unwrap();
    for pass in 0..2 {
        let db = Builder::new_local(file).build().await?;
        let mut conn = db.connect()?;
        conn.execute_batch(SCHEMA).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        let seen=tx.execute("insert into rule_event_dedup values (1,-1,'evt','quiz',1,'committed') on conflict do nothing",()).await?;
        assert_eq!(seen, if pass == 0 { 1 } else { 0 });
        if seen == 1 {
            tx.execute(
                "insert into rule_scope_state values (1,-1,'quiz','winner/A',?,1)",
                params!["17"],
            )
            .await?;
            tx.execute("insert into rule_rewards(bot_id,chat_id,rule_id,user_id,delta,business_key,reason) values(1,-1,'quiz','17',5,'quiz/A','first')",()).await?;
            tx.execute(
                "insert into rule_timers values(1,-1,'game','7',1,1,5,'{}','pending')",
                (),
            )
            .await?;
            tx.execute("insert into rule_outbox(bot_id,chat_id,rule_id,revision_id,event_id,action_index,idempotency_key,effect_kind,payload_json) values (1,-1,'quiz',1,'evt',1,'key','reply','{}')",()).await?;
        }
        tx.commit().await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await?;
        tx.execute("update rule_scope_state set version=version+1", ())
            .await?;
        tx.rollback().await?;
        let result=conn.prepare("select (select version from rule_scope_state),(select sum(delta) from rule_rewards),(select count(*) from rule_timers),(select count(*) from rule_outbox),(select count(*) from rule_scope_state where bot_id=2)").await?.query_row(()).await?;
        for (i, n) in [1, 5, 1, 1, 0].into_iter().enumerate() {
            assert_eq!(result.get::<i64>(i)?, n);
        }
    }
    Ok(())
}
