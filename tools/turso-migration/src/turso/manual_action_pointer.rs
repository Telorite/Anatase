//! Exact nullable self-FK restoration shared with the isolated runtime copy.
//! No FK disable/deferral or alternate pointer semantics.
use anyhow::bail;

use anyhow::{Context, Result};
use turso::{Connection, Statement};

pub(super) async fn prepare(conn: &Connection) -> Result<Statement> {
    Ok(conn.prepare("UPDATE manual_moderation_actions SET supersedes_action_id=?1 WHERE id=?2 AND supersedes_action_id IS NULL").await?)
}

pub(super) async fn fill(stmt: &mut Statement, pointer: i64, id: i64) -> Result<()> {
    if stmt
        .execute((pointer, id))
        .await
        .context("manual moderation self-FK fill failed")?
        != 1
    {
        bail!("manual moderation pointer fill did not update exactly one row");
    }
    Ok(())
}
