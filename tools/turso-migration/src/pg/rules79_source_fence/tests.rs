//! Actual PostgreSQL16 on the dedicated fully migrated synthetic source.
//! No production endpoint, service stop, privilege or writer authority.
use super::*;
use crate::{
    model::LogicalValue,
    pg::{connect_pg, export_snapshot_to_file_ordered_with_scope, install_capture},
    read_snapshot_file,
};
use sqlx::postgres::PgConnectOptions;
use std::time::Duration;
use tokio::{
    task::JoinHandle,
    time::{sleep, timeout},
};

const DB: &str = "synthetic_source_fence79";
const CHAT: i64 = -1004242;
// The clean migrated CI clone is deliberately NOT provisioned again. The
// fixture-only default singleton comes from migration 20261107150000; it
// is not an approval of live scope and need not equal our synthetic row.
const FIXTURE_SCOPE: (&str, i64, Option<i64>) = ("nedonews", -1001932061163, Some(-1001575496091));
fn expected_scope() -> (String, i64, Option<i64>) {
    (FIXTURE_SCOPE.0.into(), FIXTURE_SCOPE.1, FIXTURE_SCOPE.2)
}

async fn relation_oid(conn: &mut PgConnection, qualified: &str) -> Result<i64> {
    Ok(sqlx::query_scalar("SELECT to_regclass($1)::oid::bigint")
        .bind(qualified)
        .fetch_one(conn)
        .await?)
}

/// Start a real separately connected writer/DDL transaction; prove it is
/// actually waiting in PostgreSQL, not merely delayed by local scheduling.
async fn start_waiter(
    url: &str,
    observer: &mut PgConnection,
    oid: i64,
    mode: &str,
    sql: &'static str,
) -> Result<JoinHandle<Result<()>>> {
    let mut conn = connect_pg(url).await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await?;
    let task = tokio::spawn(async move {
        sqlx::query("BEGIN").execute(&mut conn).await?;
        let result = sqlx::query(sql).execute(&mut conn).await;
        sqlx::query("ROLLBACK").execute(&mut conn).await?;
        result?;
        Ok(())
    });
    timeout(Duration::from_secs(3),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='relation' AND pid=$1 AND relation::bigint=$2 AND mode=$3 AND NOT granted)")
                .bind(pid).bind(oid).bind(mode).fetch_one(&mut *observer).await?;
            if waiting {break;}
            ensure!(!task.is_finished(),"expected physical waiter finished before lock release");
            sleep(Duration::from_millis(10)).await;
        }
        Ok::<(),anyhow::Error>(())
    }).await.context("PostgreSQL waiter never blocked")??;
    Ok(task)
}
async fn require_first_relation_unlocked(conn: &mut PgConnection) -> Result<()> {
    sqlx::query("BEGIN").execute(&mut *conn).await?;
    let result =
        sqlx::query("LOCK TABLE ONLY mcp_private.instance_scope IN ROW EXCLUSIVE MODE NOWAIT")
            .execute(&mut *conn)
            .await;
    sqlx::query("ROLLBACK").execute(&mut *conn).await?;
    result.context("previous data fence retained early table lock")?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires dedicated fully migrated actual synthetic PG16 source, no production"]
async fn rules79_physical_source_fence_blocks_data_writes_preserves_rr_export() -> Result<()> {
    let url = std::env::var("ANATASE_SYNTHETIC_SOURCE_FENCE_PG_URL")?;
    let options: PgConnectOptions = url.parse()?;
    ensure!(
        options.get_host() == "127.0.0.1" && options.get_database() == Some(DB),
        "dedicated local synthetic Rules79 source required"
    );
    let mut observer = connect_pg(&url).await?;
    let (name,oid):(String,i64)=sqlx::query_as("SELECT current_database()::text,oid::bigint FROM pg_database WHERE datname=current_database()").fetch_one(&mut observer).await?;
    ensure!(name == DB, "wrong synthetic source database");
    let source = authored_ordered_rules_source_catalogue()?;
    let tables: Vec<_> = source.iter().map(|t| t.name.clone()).collect();
    validate_ordered_rules_source_catalogue(
        &discover_schema(&mut observer, "public", &tables).await?,
    )?;
    assert_eq!(read_instance_scope(&mut observer).await?, expected_scope());
    let empty: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&mut observer)
        .await?;
    ensure!(empty == 0, "fresh migrated synthetic source required");
    install_capture(&url, "public", &tables).await?;
    sqlx::query("INSERT INTO telegram_messages(chat_id,message_id,user_id,text,raw_json,created_at,updated_at) VALUES($1,91001,770601,'fence fixture',jsonb_build_object('message_id',91001,'chat',jsonb_build_object('id',$1,'title','Synthetic','type','supergroup'),'date',1767225600,'from',jsonb_build_object('id',770601,'first_name','Synthetic','is_bot',false),'text','fence fixture'),'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00')").bind(CHAT).execute(&mut observer).await?;
    let journal:(i64,i64)=sqlx::query_as("SELECT count(*)::bigint,coalesce(max(change_seq),0)::bigint FROM turso_migration_capture.change_log").fetch_one(&mut observer).await?;
    ensure!(
        journal.0 > 0 && journal.1 > 0,
        "actual capture fixture missing"
    );
    let migration_journals:(i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM public._sqlx_migrations)::bigint,(SELECT count(*) FROM public._anatase_poll_migrations)::bigint").fetch_one(&mut observer).await?;
    let message_oid = relation_oid(&mut observer, "public.telegram_messages").await?;
    // Acquired physical fence, followed by deterministic actual blocked DML.
    let mut fence = acquire_on(connect_pg(&url).await?, DB, oid, 2_000).await?;
    assert_eq!(fence.locked.len(), 83);
    fence.revalidate().await?;
    let dml=start_waiter(&url,&mut observer,message_oid,"RowExclusiveLock","UPDATE public.telegram_messages SET text='would alter' WHERE chat_id=-1004242 AND message_id=91001").await?;
    // The existing independent RR READ ONLY exporter still succeeds while a
    // selected writer is queued before its row/advisory capture trigger. Do
    // NOT queue an ACCESS EXCLUSIVE waiter before starting this reader.
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("snapshot.jsonl");
    let (header, _, scope) = timeout(
        Duration::from_secs(12),
        export_snapshot_to_file_ordered_with_scope(
            &url,
            "public",
            &tables,
            path.to_str().context("synthetic snapshot path")?,
        ),
    )
    .await
    .context("RR export blocked by physical data fence")??;
    validate_ordered_rules_source_catalogue(&header.tables)?;
    assert_eq!(header.watermark_change_seq, journal.1);
    assert_eq!(
        (
            scope.instance_id(),
            scope.discussion_chat_id(),
            scope.source_channel_id()
        ),
        FIXTURE_SCOPE
    );
    assert!(scope.matches_header(&header));
    let snapshot = read_snapshot_file(path.to_str().unwrap())?;
    assert_eq!(snapshot.header, header);
    let rows = &snapshot.rows_by_table["telegram_messages"];
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].values["text"],
        LogicalValue::Text("fence fixture".into())
    );
    assert!(!dml.is_finished());
    fence.revalidate().await?;
    // Standalone sequence allocation is NOT fenced. Measure the limitation
    // on this disposable DB; the independent allocator-stop/recheck remains
    // mandatory later, and this intentional test consumes one synthetic ID.
    let next: i64 = timeout(
        Duration::from_secs(3),
        sqlx::query_scalar(
            "SELECT nextval(pg_get_serial_sequence('public.telegram_messages','id'))::bigint",
        )
        .fetch_one(&mut observer),
    )
    .await
    .context("standalone sequence unexpectedly blocked")??;
    assert!(next > 0);
    // Real selected DDL and all auxiliary writer-mode lock requests wait.
    let ddl = start_waiter(
        &url,
        &mut observer,
        message_oid,
        "AccessExclusiveLock",
        "ALTER TABLE public.telegram_messages ADD COLUMN fence_fixture_column text",
    )
    .await?;
    let mut auxiliary = Vec::new();
    for (name, statement) in [
        (
            "mcp_private.instance_scope",
            "LOCK TABLE ONLY mcp_private.instance_scope IN ROW EXCLUSIVE MODE",
        ),
        (
            "turso_migration_capture.change_log",
            "LOCK TABLE ONLY turso_migration_capture.change_log IN ROW EXCLUSIVE MODE",
        ),
        (
            "public._sqlx_migrations",
            "LOCK TABLE ONLY public._sqlx_migrations IN ROW EXCLUSIVE MODE",
        ),
        (
            "public._anatase_poll_migrations",
            "LOCK TABLE ONLY public._anatase_poll_migrations IN ROW EXCLUSIVE MODE",
        ),
    ] {
        let relation = relation_oid(&mut observer, name).await?;
        auxiliary.push(
            start_waiter(&url, &mut observer, relation, "RowExclusiveLock", statement).await?,
        );
    }
    assert!(
        !ddl.is_finished()
            && !dml.is_finished()
            && auxiliary.iter().all(|task| !task.is_finished())
    );
    fence.release().await?;
    for waiter in std::iter::once(dml)
        .chain(std::iter::once(ddl))
        .chain(auxiliary)
    {
        timeout(Duration::from_secs(5), waiter)
            .await
            .context("waiter still blocked after fence release")???;
    }
    require_first_relation_unlocked(&mut observer).await?;
    // Missing or extra physical catalogue and absent capture trigger refuse.
    for (drift, restore) in [
        (
            "CREATE TABLE public.fence_extra_fixture(id bigint PRIMARY KEY)",
            "DROP TABLE public.fence_extra_fixture",
        ),
        (
            "ALTER TABLE public.rule_event_progress RENAME TO fence_missing_fixture",
            "ALTER TABLE public.fence_missing_fixture RENAME TO rule_event_progress",
        ),
    ] {
        sqlx::query(drift).execute(&mut observer).await?;
        assert!(acquire_on(connect_pg(&url).await?, DB, oid, 2_000)
            .await
            .is_err());
        require_first_relation_unlocked(&mut observer).await?;
        sqlx::query(restore).execute(&mut observer).await?;
    }
    // This failure happens *after* SHARE lock acquisition, before evidence
    // can escape. Earlier table locks must also be gone.
    sqlx::query("DROP TRIGGER turso_migration_capture ON public.telegram_messages")
        .execute(&mut observer)
        .await?;
    assert!(acquire_on(connect_pg(&url).await?, DB, oid, 2_000)
        .await
        .is_err());
    require_first_relation_unlocked(&mut observer).await?;
    install_capture(&url, "public", &tables).await?;
    // Schema-wide CREATE is not blocked by per-relation locks. A post-export
    // revalidation detects this actual extra object and invalidates/releases.
    let mut fence = acquire_on(connect_pg(&url).await?, DB, oid, 2_000).await?;
    sqlx::query("CREATE TABLE public.fence_extra_fixture(id bigint PRIMARY KEY)")
        .execute(&mut observer)
        .await?;
    assert!(fence.revalidate().await.is_err());
    require_first_relation_unlocked(&mut observer).await?;
    assert!(fence.revalidate().await.is_err());
    sqlx::query("DROP TABLE public.fence_extra_fixture")
        .execute(&mut observer)
        .await?;
    // Hold a conflicting lock on a later-selected table. Actual acquisition
    // timeout must release all previously acquired earlier SHARE locks.
    let mut blocker = connect_pg(&url).await?;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    sqlx::query("LOCK TABLE ONLY public.telegram_messages IN ROW EXCLUSIVE MODE")
        .execute(&mut blocker)
        .await?;
    let result = timeout(
        Duration::from_secs(3),
        acquire_on(connect_pg(&url).await?, DB, oid, 100),
    )
    .await
    .context("source fence acquisition unbounded")?;
    let err = result
        .err()
        .context("contended data fence unexpectedly acquired")?;
    assert!(err.chain().any(|e|matches!(e.downcast_ref::<sqlx::Error>(),Some(sqlx::Error::Database(db)) if db.code().as_deref()==Some("55P03"))),"unexpected fence timeout error: {err:#}");
    require_first_relation_unlocked(&mut observer).await?;
    sqlx::query("ROLLBACK").execute(&mut blocker).await?;
    // RAII cancellation/drop: owned PgConnection closes, no pool return.
    let fence = acquire_on(connect_pg(&url).await?, DB, oid, 2_000).await?;
    drop(fence);
    timeout(Duration::from_secs(3), async {
        sqlx::query("BEGIN").execute(&mut observer).await?;
        sqlx::query("LOCK TABLE ONLY mcp_private.instance_scope IN ROW EXCLUSIVE MODE")
            .execute(&mut observer)
            .await?;
        sqlx::query("ROLLBACK").execute(&mut observer).await?;
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("owned fence Drop did not release PostgreSQL session lock")??;
    // The physical fence itself cannot write source rows. Every attempted
    // write/DDL fixture rolled back; the separate nextval above is intentional.
    let actual: String = sqlx::query_scalar(
        "SELECT text FROM telegram_messages WHERE chat_id=-1004242 AND message_id=91001",
    )
    .fetch_one(&mut observer)
    .await?;
    assert_eq!(actual, "fence fixture");
    assert_eq!(read_instance_scope(&mut observer).await?, expected_scope());
    let after:(i64,i64)=sqlx::query_as("SELECT count(*)::bigint,coalesce(max(change_seq),0)::bigint FROM turso_migration_capture.change_log").fetch_one(&mut observer).await?;
    assert_eq!(after, journal);
    let after_migrations:(i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM public._sqlx_migrations)::bigint,(SELECT count(*) FROM public._anatase_poll_migrations)::bigint").fetch_one(&mut observer).await?;
    assert_eq!(after_migrations, migration_journals);
    validate_ordered_rules_source_catalogue(
        &discover_schema(&mut observer, "public", &tables).await?,
    )?;
    assert_eq!(inventory(&mut observer, &tables).await?.len(), 83);
    Ok(())
}
