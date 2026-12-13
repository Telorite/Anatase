"""Measure /undo in an isolated copy using an already migrated disposable TEST_DATABASE_URL."""
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPO = Path("src/features/manual_moderation/repo.rs")


def instrument(source, name):
    start = source.index("pub async fn claim_undo_action(")
    body = source[start:source.index("\n}", start) + 2]
    lock = "lock_target(&mut tx, target.0, target.1).await?;"
    assert lock in body
    body = body.replace("claim_undo_action(", name + "(").replace(
        lock, lock + "\nlet locked=std::time::Instant::now();"
    )
    return body.replace("tx.commit().await?;", """tx.commit().await?;
        LOCK_US.store(locked.elapsed().as_micros() as u64,Ordering::Relaxed);""")


HARNESS = r"""
#[cfg(test)]
mod bench_undo {
use super::*;
use std::sync::atomic::{AtomicU64,Ordering};
static LOCK_US:AtomicU64=AtomicU64::new(0);
#[tokio::test]
async fn compare() -> anyhow::Result<()> {
    let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    let chat=-1001932061163i64;
    let mut samples=[vec![],vec![],vec![],vec![]];
    let mut calls=[vec![],vec![],vec![],vec![]];
    for i in 0..220 {
        let user=Utc::now().timestamp_micros();
        let actor=user+1;
        let batch=create_batch(&pool,chat,actor,1000000000+i*2,"warn").await?;
        let w=add_warning(&pool,batch.id,chat,user,actor,std::time::Duration::from_secs(3600),None).await?;
        let undo=create_batch(&pool,chat,actor,1000000001+i*2,"undo").await?;
        for retry in 0..2 {
            let count="select coalesce(sum(calls),0)::bigint from pg_stat_statements where dbid=(select oid from pg_database where datname=current_database()) and query not like '%pg_stat_statements%'";
            let before:i64=sqlx::query_scalar(count).fetch_one(&pool).await?;
            let result=if i%2==0 {
                baseline(&pool,undo.id,batch.id,w.action_id,actor).await?
            }else{
                candidate(&pool,undo.id,batch.id,w.action_id,actor).await?
            };
            assert_eq!(result,if retry==0{UndoClaim::WarningRevoked}else{UndoClaim::Conflict});
            let after:i64=sqlx::query_scalar(count).fetch_one(&pool).await?;
            if i>=20 {
                let k=retry*2+(i%2) as usize;
                samples[k].push(LOCK_US.load(Ordering::Relaxed));
                calls[k].push(after-before);
            }
        }
    }
    for k in 0..4 {
        samples[k].sort();
        calls[k].sort();
        println!("UNDO {} n=100 statements={} hold_p50_us={} hold_p95_us={}",
            ["base","head","base-replay","head-replay"][k],calls[k][49],samples[k][49],samples[k][94]);
    }
    assert!(calls.iter().flatten().all(|n|*n>0),"pg_stat_statements did not observe the workload");
    assert!(calls[1][49] <= calls[0][49] && calls[3][49] <= calls[2][49]);
    Ok(())
}
"""


def main():
    if not os.environ.get("TEST_DATABASE_URL"):
        raise ValueError("Requires a disposable pgvector database with pg_stat_statements")
    base = subprocess.check_output(
        ["git", "show", f"f8bf10f9:{REPO}"], cwd=ROOT, text=True
    )
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp)
        for path in ["src", "crates", "config", "migrations", "tests", "scripts", "examples", "docs", "prompts", "test-data", "verification"]:
            if (ROOT / path).exists():
                shutil.copytree(ROOT / path, target / path)
        for path in ROOT.iterdir():
            if path.is_file() and not path.name.startswith("."):
                shutil.copyfile(path, target / path.name)
        repo = target / REPO
        head = repo.read_text()
        repo.write_text(head + HARNESS + instrument(base, "baseline") +
                        instrument(head, "candidate") + "\n}\n")
        subprocess.run(["cargo", "test", "--locked", "--lib", "--features",
                        "manual-moderation", "bench_undo::compare", "--", "--nocapture"],
                       cwd=target, check=True)


if __name__ == "__main__":
    main()
