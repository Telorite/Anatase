//! Shared native writable table/allocator gate. Import shadows with
//! approximate DDL are not valid runtime stores. The independently audited
//! source sequence floor is supplied by the migration layer, not guessed
//! from retained row IDs.
use anyhow::{Context, Result, ensure};
use turso::Connection;

/// Match SQL tokens, permitting only whitespace, identifier/keyword case
/// and a terminal semicolon difference. Keep quoted values exactly as-is.
pub(crate) fn norm_ddl(value: &str) -> Vec<String> {
    let mut chars = value.chars().peekable();
    let mut tokens = Vec::new();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let mut token = String::from(c);
        if matches!(c, '\'' | '"') {
            while let Some(next) = chars.next() {
                token.push(next);
                if next == c {
                    if chars.peek() == Some(&c) {
                        token.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
        } else if c.is_ascii_alphanumeric() || c == '_' {
            while chars
                .peek()
                .is_some_and(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
            {
                token.push(chars.next().unwrap());
            }
            token.make_ascii_lowercase();
        }
        tokens.push(token);
    }
    if tokens.last().is_some_and(|t| t == ";") {
        tokens.pop();
    }
    tokens
}

/// Exact authored object check for native stores without an ID allocator.
/// This is a schema gate only; owner and scope remain the caller's contract.
pub(crate) async fn require_native_definition(
    conn: &Connection,
    kind: &str,
    name: &str,
    expected: &str,
) -> Result<()> {
    let mut rows = conn
        .query(
            "SELECT sql FROM sqlite_schema WHERE type=? AND name=?",
            (kind, name),
        )
        .await?;
    let actual = rows
        .next()
        .await?
        .context("missing native runtime schema object")?
        .get::<String>(0)?;
    ensure!(
        rows.next().await?.is_none() && norm_ddl(&actual) == norm_ddl(expected),
        "incompatible native runtime layout; generic shadows are read-only"
    );
    Ok(())
}

async fn require_native_identity_shape(
    conn: &Connection,
    table: &str,
    ddl: &str,
    floor: i64,
) -> Result<()> {
    ensure!(
        (0..i64::MAX).contains(&floor),
        "invalid source identity floor"
    );
    // Interpolate only a validated ASCII identifier in the one max query.
    ensure!(
        !table.is_empty()
            && table.as_bytes()[0].is_ascii_alphabetic()
            && table
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid native table identifier"
    );
    require_native_definition(conn, "table", table, ddl).await?;
    let mut rows = conn
        .query("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
        .await?;
    let installed = match rows.next().await? {
        None => 0,
        Some(row) => {
            let value = row.get::<i64>(0)?;
            ensure!(
                rows.next().await?.is_none(),
                "duplicate source identity floor"
            );
            value
        }
    };
    drop(rows);
    ensure!(
        installed >= floor && installed < i64::MAX,
        "source identity floor not installed"
    );
    let mut rows = conn
        .query(&format!("SELECT COALESCE(max(id),0) FROM \"{table}\""), ())
        .await?;
    let max_id = rows
        .next()
        .await?
        .context("missing maximum runtime ID")?
        .get::<i64>(0)?;
    ensure!(
        rows.next().await?.is_none() && installed >= max_id,
        "native allocator is behind installed IDs"
    );
    drop(rows);
    Ok(())
}

pub(crate) async fn require_native_identity(
    conn: &Connection,
    table: &str,
    ddl: &str,
    floor: i64,
) -> Result<()> {
    require_native_identity_shape(conn, table, ddl, floor).await?;
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type='trigger' AND tbl_name=? LIMIT 1",
            (table,),
        )
        .await?;
    ensure!(
        rows.next().await?.is_none(),
        "unexpected native runtime trigger"
    );
    Ok(())
}

// No generic trigger exception: exactly the voice table, private shape
// helper, typed current source gate and the same transaction.
#[cfg(feature = "search-turso")]
pub(crate) async fn require_native_voice_identity_revision(
    conn: &Connection,
    ddl: &str,
    floor: i64,
    gate: &crate::features::search_turso::native_revision::RevisionGate,
) -> Result<()> {
    let table = "voice_transcription_jobs";
    require_native_identity_shape(conn, table, ddl, floor).await?;
    gate.require_writer_tables(conn, &[table]).await
}
