//! Isolated storage/data tests only. They do not establish worker admission,
//! post-floor origin, serving authority or a production rollback contract.
use super::*;
use crate::{
    model::{compute_rows_sha256, compute_snapshot_id_with_order, SnapshotRow, SnapshotRowOrder},
    native_schema::{
        authored_ordered_rules_avatar_claim_v2_source_catalogue,
        authored_ordered_rules_source_catalogue,
        capture_native_schema_manifest_streamed_with_policy, NativeImportPolicy,
    },
    pg::row_from_json_object,
};
use anyhow::ensure;
use serde_json::{json, Value as Json};
use sqlx::{Connection as _, PgConnection};

const V1: &str = include_str!("../../real-schema/unified_ordered_rules_v1_native.sql");
const V2: &str = include_str!("../../real-schema/unified_ordered_rules_avatar_claim_v2_native.sql");
const AVATAR_V1: &str = include_str!("../../../../src/features/labels/avatar_native_draft.sql");
const AVATAR_V2: &str =
    include_str!("../../../../src/features/labels/avatar_native_claim_v2_draft.sql");
const PG_MIGRATION: &str =
    include_str!("../../../../migrations/20270101120000_spammer_avatar_claim_token.sql");
const POLICY: NativeImportPolicy =
    NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2;
const DOMAIN: NativeImportDomain =
    NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesAvatarClaimV2;
const OLD_POLICY: NativeImportPolicy =
    NativeImportPolicy::UnifiedCompositeVoiceV3OrderedReactionsRulesV1;
const TOKEN: &str = "73943d11-60c3-4f20-bcf5-29a185104599";
const TIME: &str = "2026-01-01 00:00:00+00:00";

fn row(table: &TableSchema, value: Json) -> Result<SnapshotRow> {
    Ok(SnapshotRow {
        table: table.name.clone(),
        values: row_from_json_object(table, &value)?,
    })
}

fn avatar_value(key: &str, status: &str, token: Option<&str>) -> Json {
    let processing = status == "processing";
    json!({
        "chat_id": -1004242, "telegram_user_id": 7001,
        "avatar_file_unique_id": key, "avatar_file_id": "synthetic-file",
        "embedding": null, "embedding_model": null,
        "status": status, "attempts": if processing { 1 } else { 0 },
        "next_attempt_at": TIME,
        "processing_started_at": processing.then_some(TIME),
        "lease_expires_at": processing.then_some("2026-01-01 00:10:00+00:00"),
        "error_kind": null, "lease_reclaim_count": 0, "confirmed_at": TIME,
        "created_at": TIME, "updated_at": TIME, "dataset_avatar_file_id": null,
        "claim_token": token
    })
}

fn fixture(tables: Vec<TableSchema>) -> Result<SnapshotData> {
    let mut rows_by_table: BTreeMap<String, Vec<SnapshotRow>> = tables
        .iter()
        .map(|t| (t.name.clone(), Vec::new()))
        .collect();
    for (name, mut value) in [
        (
            "telegram_chat_users",
            json!({
                "chat_id": -1004242, "telegram_user_id": 7001,
                "first_seen_at": null, "last_seen_at": null, "first_message_id": null,
                "last_message_id": null, "message_count": 0, "reply_count": 0,
                "link_count": 0, "media_count": 0, "reply_to_channel_post_count": 0,
                "reply_to_bot_count": 0, "member_status": null, "is_admin": false,
                "is_present": null, "member_observed_at": null, "first_joined_at": null,
                "last_joined_at": null, "last_left_at": null, "last_invite_link": null,
                "via_chat_folder_invite_link": false, "created_at": TIME, "updated_at": TIME,
                "is_spammer": true, "spam_score": 0, "spam_message_count": 0,
                "spam_last_marked_at": null, "spam_reason": null, "spam_type": null,
                "spam_types": {}, "spam_profile_labels": [], "spam_profile_note": null,
                "membership_first_confirmed_at": null, "membership_last_confirmed_at": null
            }),
        ),
        (
            "telegram_gemma2_claim_clock",
            json!({"singleton":1,"generation":0}),
        ),
        (
            "spammer_avatar_embeddings",
            avatar_value("a-claimed", "processing", Some(TOKEN)),
        ),
        (
            "spammer_avatar_embeddings",
            avatar_value("b-legacy", "processing", None),
        ),
        (
            "spammer_avatar_embeddings",
            avatar_value("c-pending", "pending", None),
        ),
    ] {
        let table = tables
            .iter()
            .find(|t| t.name == name)
            .context("fixture table")?;
        if name == "spammer_avatar_embeddings" && table.column("claim_token").is_none() {
            // Independently construct a historical fixture, not a conversion
            // or admission of a live V2 snapshot into V1.
            value
                .as_object_mut()
                .context("historical avatar fixture")?
                .remove("claim_token");
        }
        rows_by_table
            .get_mut(name)
            .context("fixture row collection")?
            .push(row(table, value)?);
    }
    let row_order = SnapshotRowOrder::Legacy;
    let snapshot_id = compute_snapshot_id_with_order("public", 0, "0/0", &tables, row_order)?;
    let rows_sha256 = compute_rows_sha256(&tables, &rows_by_table);
    Ok(SnapshotData {
        header: SnapshotHeader {
            format: SNAPSHOT_FORMAT.into(),
            row_order,
            snapshot_id,
            source_schema: "public".into(),
            watermark_change_seq: 0,
            wal_lsn: "0/0".into(),
            rows_sha256,
            tables,
        },
        rows_by_table,
    })
}

async fn empty_db(path: &str, ddl: &str) -> Result<()> {
    let db = turso::Builder::new_local(path).build().await?;
    let conn = db.connect()?;
    conn.execute_batch(ddl).await?;
    Ok(())
}

#[tokio::test]
async fn avatar_claim_v2_schema_import_and_reverse_storage() -> Result<()> {
    let old = authored_ordered_rules_source_catalogue()?;
    let new = authored_ordered_rules_avatar_claim_v2_source_catalogue()?;
    assert_eq!(old.len(), 79);
    let changed: Vec<_> = old
        .iter()
        .zip(&new)
        .filter(|(a, b)| a != b)
        .map(|(a, _)| a.name.as_str())
        .collect();
    assert_eq!(changed, ["spammer_avatar_embeddings"]);
    // V2 native schema changes exactly the independently authored table DDL.
    assert_eq!(V1.matches(AVATAR_V1.trim()).count(), 1);
    assert_eq!(V1.replace(AVATAR_V1.trim(), AVATAR_V2.trim()), V2);
    let snapshot = fixture(new)?;
    let dir = tempfile::tempdir()?;
    let reference = dir.path().join("reference.db");
    let historical = dir.path().join("historical.db");
    let target = dir.path().join("target.db");
    let source = dir.path().join("source.jsonl");
    let reference = reference.to_str().context("reference path")?;
    let historical = historical.to_str().context("historical path")?;
    let target = target.to_str().context("target path")?;
    let source = source.to_str().context("snapshot path")?;
    empty_db(reference, V2).await?;
    empty_db(historical, V1).await?;
    empty_db(target, V2).await?;
    crate::write_snapshot_file(&snapshot, source)?;
    assert!(
        capture_native_schema_manifest_streamed_with_policy(source, historical, Some(POLICY))
            .await
            .is_err()
    );
    assert!(capture_native_schema_manifest_streamed_with_policy(
        source,
        reference,
        Some(OLD_POLICY)
    )
    .await
    .is_err());
    assert!(
        capture_native_schema_manifest_streamed_with_policy(source, reference, None)
            .await
            .is_err()
    );
    let manifest =
        capture_native_schema_manifest_streamed_with_policy(source, reference, Some(POLICY))
            .await?;
    let opts = ImportOptions {
        batch_size: 1,
        fail_after_batches: None,
    };
    let old_snapshot = fixture(old)?;
    let old_source = dir.path().join("historical.jsonl");
    let old_target = dir.path().join("historical-target.db");
    let old_source = old_source.to_str().context("historical snapshot path")?;
    let old_target = old_target.to_str().context("historical target path")?;
    empty_db(old_target, V1).await?;
    crate::write_snapshot_file(&old_snapshot, old_source)?;
    let old_manifest = capture_native_schema_manifest_streamed_with_policy(
        old_source,
        historical,
        Some(OLD_POLICY),
    )
    .await?;
    assert!(capture_native_schema_manifest_streamed_with_policy(
        old_source,
        reference,
        Some(POLICY),
    )
    .await
    .is_err());
    let old_result = import_native_streamed_snapshot_domain(
        old_source,
        &old_manifest,
        old_target,
        &opts,
        true,
        Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1),
    )
    .await?;
    assert_eq!(old_result.rows_imported, 5);
    assert!(import_native_streamed_snapshot_domain(
        source,
        &manifest,
        target,
        &opts,
        true,
        Some(NativeImportDomain::UnifiedCompositeVoiceV3OrderedReactionsRulesV1)
    )
    .await
    .is_err());
    let result = import_native_streamed_snapshot_domain(
        source,
        &manifest,
        target,
        &opts,
        true,
        Some(DOMAIN),
    )
    .await?;
    assert_eq!(result.rows_imported, 5);
    let repeat = import_native_streamed_snapshot_domain(
        source,
        &manifest,
        target,
        &opts,
        true,
        Some(DOMAIN),
    )
    .await?;
    assert_eq!(repeat.rows_imported, 0);
    assert_eq!(repeat.batches_skipped, result.batches_seen);

    let db = turso::Builder::new_local(target).build().await?;
    let conn = db.connect()?;
    let table = snapshot
        .table("spammer_avatar_embeddings")
        .context("avatar table")?;
    let fields = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let mut rows = conn
        .query(
            &format!(
                "SELECT {fields} FROM spammer_avatar_embeddings ORDER BY avatar_file_unique_id"
            ),
            (),
        )
        .await?;
    for expected in &snapshot.rows_by_table["spammer_avatar_embeddings"] {
        let actual = reverse_data::decode_reverse_row(
            table,
            &rows.next().await?.context("missing avatar row")?,
        )?;
        assert_eq!(actual, expected.values);
        let back = reverse_data::row_json(table, &actual)?;
        assert_eq!(row_from_json_object(table, &back)?, expected.values);
    }
    assert!(rows.next().await?.is_none());
    drop(rows);
    // Reverse diagnostics consume typed data from an untrusted after-image.
    // Exercise malformed UUID and token/status via a synthetic SELECT, not
    // by disabling table CHECKs or writing invalid facts into the target.
    for (column, literal) in [
        ("claim_token", "'71943D11-60c3-4f20-bcf5-29a185104599'"),
        ("status", "'pending'"),
    ] {
        let fields = table
            .columns
            .iter()
            .map(|c| {
                if c.name == column {
                    Ok(literal.to_owned())
                } else {
                    quote_identifier(&c.name)
                }
            })
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        let mut bad = conn.query(&format!("SELECT {fields} FROM spammer_avatar_embeddings WHERE avatar_file_unique_id='a-claimed'"),()).await?;
        assert!(reverse_data::decode_reverse_row(
            table,
            &bad.next().await?.context("synthetic malformed avatar")?
        )
        .is_err());
    }

    for invalid in [
        "73943D11-60c3-4f20-bcf5-29a185104599",
        "73943d11_60c3-4f20-bcf5-29a185104599",
        "73943d11-60c3-4f20-bcf5-29a18510459-",
    ] {
        assert!(conn.execute("UPDATE spammer_avatar_embeddings SET claim_token=? WHERE avatar_file_unique_id='a-claimed'",(invalid,)).await.is_err());
        let bad = row(table, avatar_value("invalid", "processing", Some(invalid)))?;
        assert!(DOMAIN.validate_row(&bad, table).is_err());
    }
    let bad = row(table, avatar_value("invalid", "pending", Some(TOKEN)))?;
    assert!(DOMAIN.validate_row(&bad, table).is_err());
    assert!(conn.execute("UPDATE spammer_avatar_embeddings SET claim_token=? WHERE avatar_file_unique_id='c-pending'",(TOKEN,)).await.is_err());
    Ok(())
}

/// Run only on a fresh synthetic PG16 database provisioned with the exact
/// historical V1 migrations. Verify the actual migration in a transaction,
/// including catalogue, exact before/after JSON and typed UUID reconstruction.
#[tokio::test]
#[ignore = "requires dedicated local PG16 avatar_schema_v2_fixture provisioned at exact RulesV1"]
async fn avatar_claim_v2_actual_pg_additive_catalogue() -> Result<()> {
    let dsn = std::env::var("ANATASE_TEST_AVATAR_V2_PG")?;
    let opts: sqlx::postgres::PgConnectOptions = dsn.parse()?;
    assert!(matches!(opts.get_host(), "127.0.0.1" | "localhost" | "::1"));
    assert_eq!(opts.get_database(), Some("avatar_schema_v2_fixture"));
    let mut pg = PgConnection::connect_with(&opts).await?;
    assert_eq!(
        sqlx::query_scalar::<_, String>("SHOW server_version_num")
            .fetch_one(&mut pg)
            .await?,
        "160014"
    );
    let old = authored_ordered_rules_source_catalogue()?;
    let names = old.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
    let actual = crate::pg::discover_schema(&mut pg, "public", &names).await?;
    assert_eq!(actual, old);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.telegram_chat_users")
            .fetch_one(&mut pg)
            .await?,
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM public.spammer_avatar_embeddings")
            .fetch_one(&mut pg)
            .await?,
        0
    );
    let mut tx = pg.begin().await?;
    sqlx::raw_sql("INSERT INTO public.telegram_chat_users(chat_id,telegram_user_id,is_spammer) VALUES(-1004242,7001,true);
        INSERT INTO public.spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts)
        VALUES(-1004242,7001,'synthetic-legacy','synthetic-file','processing',1),(-1004242,7001,'synthetic-pending','synthetic-file','pending',0);")
        .execute(&mut *tx).await?;
    let before = sqlx::query_scalar::<_, Json>(
        "SELECT to_jsonb(e) FROM public.spammer_avatar_embeddings e ORDER BY avatar_file_unique_id",
    )
    .fetch_all(&mut *tx)
    .await?;
    sqlx::raw_sql(PG_MIGRATION).execute(&mut *tx).await?;
    let new = authored_ordered_rules_avatar_claim_v2_source_catalogue()?;
    let actual = crate::pg::discover_schema(&mut tx, "public", &names).await?;
    assert_eq!(actual, new);
    let after = sqlx::query_scalar::<_,Json>("SELECT to_jsonb(e)-'claim_token' FROM public.spammer_avatar_embeddings e ORDER BY avatar_file_unique_id").fetch_all(&mut *tx).await?;
    assert_eq!(before, after);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM public.spammer_avatar_embeddings WHERE claim_token IS NULL"
        )
        .fetch_one(&mut *tx)
        .await?,
        2
    );
    assert_eq!(sqlx::query("UPDATE public.spammer_avatar_embeddings SET claim_token=$1::text::uuid WHERE avatar_file_unique_id='synthetic-legacy'").bind(TOKEN).execute(&mut *tx).await?.rows_affected(),1);
    let table = new
        .iter()
        .find(|t| t.name == "spammer_avatar_embeddings")
        .context("avatar catalogue")?;
    let source = sqlx::query_scalar::<_,Json>("SELECT to_jsonb(e) FROM public.spammer_avatar_embeddings e WHERE avatar_file_unique_id='synthetic-legacy'").fetch_one(&mut *tx).await?;
    let typed = row_from_json_object(table, &source)?;
    assert_eq!(typed["claim_token"], LogicalValue::Text(TOKEN.into()));
    let reverse = reverse_data::row_json(table, &typed)?;
    let reconstructed = sqlx::query_scalar::<_,Json>("SELECT to_jsonb(r) FROM jsonb_populate_record(NULL::public.spammer_avatar_embeddings,$1) r").bind(reverse).fetch_one(&mut *tx).await?;
    assert_eq!(row_from_json_object(table, &reconstructed)?, typed);
    // Actual source data, both UUID and SQL NULL, through the same native
    // strict typed binding and reverse decoder used by the direct-final
    // importer. Reconstruct in PostgreSQL's native row type without writing.
    let native_db = turso::Builder::new_local(":memory:").build().await?;
    let native = native_db.connect()?;
    native.execute("PRAGMA foreign_keys=ON", ()).await?;
    native.execute_batch(V2).await?;
    let user_table = new
        .iter()
        .find(|t| t.name == "telegram_chat_users")
        .context("chat user catalogue")?;
    let user = sqlx::query_scalar::<_,Json>("SELECT to_jsonb(e) FROM public.telegram_chat_users e WHERE chat_id=-1004242 AND telegram_user_id=7001").fetch_one(&mut *tx).await?;
    insert_row_strict(
        &native,
        user_table,
        &row_from_json_object(user_table, &user)?,
    )
    .await?;
    let actual_pg = sqlx::query_scalar::<_, Json>(
        "SELECT to_jsonb(e) FROM public.spammer_avatar_embeddings e ORDER BY avatar_file_unique_id",
    )
    .fetch_all(&mut *tx)
    .await?;
    for value in &actual_pg {
        let typed = row_from_json_object(table, value)?;
        DOMAIN.validate_row(
            &SnapshotRow {
                table: table.name.clone(),
                values: typed.clone(),
            },
            table,
        )?;
        insert_row_strict(&native, table, &typed).await?;
    }
    let fields = table
        .columns
        .iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let mut native_rows = native
        .query(
            &format!(
                "SELECT {fields} FROM spammer_avatar_embeddings ORDER BY avatar_file_unique_id"
            ),
            (),
        )
        .await?;
    assert_eq!(actual_pg.len(), 2);
    for expected in &actual_pg {
        let native_row = reverse_data::decode_reverse_row(
            table,
            &native_rows
                .next()
                .await?
                .context("missing actual native avatar")?,
        )?;
        assert_eq!(native_row, row_from_json_object(table, expected)?);
        let back = reverse_data::row_json(table, &native_row)?;
        let pg_row = sqlx::query_scalar::<_,Json>("SELECT to_jsonb(r) FROM jsonb_populate_record(NULL::public.spammer_avatar_embeddings,$1) r").bind(back).fetch_one(&mut *tx).await?;
        assert_eq!(row_from_json_object(table, &pg_row)?, native_row);
    }
    assert!(native_rows.next().await?.is_none());
    drop(native_rows);
    assert!(native
        .query("PRAGMA foreign_key_check", ())
        .await?
        .next()
        .await?
        .is_none());
    // A check failure must not undo the prior observations; use a savepoint.
    sqlx::query("SAVEPOINT negative").execute(&mut *tx).await?;
    assert!(sqlx::query("UPDATE public.spammer_avatar_embeddings SET claim_token=$1::text::uuid WHERE avatar_file_unique_id='synthetic-pending'").bind(TOKEN).execute(&mut *tx).await.is_err());
    sqlx::query("ROLLBACK TO SAVEPOINT negative")
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    assert_eq!(
        crate::pg::discover_schema(&mut pg, "public", &names).await?,
        old
    );
    Ok(())
}

/// Separate exact disposable V2 database. This test exercises the existing
/// bounded data-only insert/update writer against a fully typed after-image,
/// and exactly one independently authored leaf deletion. It creates no V2
/// origin/authority type and never admits an operator or production target.
#[tokio::test]
#[ignore = "requires dedicated local PG16 avatar_schema_v2_reverse_fixture provisioned at exact RulesV1"]
async fn avatar_claim_v2_actual_pg_reverse_roundtrip() -> Result<()> {
    use super::reverse_data::{native_floors, reverse_plan::plan_rows, Floors, Row};
    use super::reverse_rehearsal::{apply, pg_floors, read_native, read_pg};
    const DB: &str = "avatar_schema_v2_reverse_fixture";
    const NEW_TOKEN: &str = "6a24fcdb-01fd-43a8-88c3-123456789abc";
    const AFTER: &str = "2026-01-01 00:12:00+00:00";
    let dsn = std::env::var("ANATASE_TEST_AVATAR_V2_REVERSE_PG")?;
    let opts: sqlx::postgres::PgConnectOptions = dsn.parse()?;
    ensure!(
        opts.get_host() == "127.0.0.1" && opts.get_database() == Some(DB),
        "dedicated local V2 fixture only"
    );
    let mut pg = PgConnection::connect_with(&opts).await?;
    let identity: (String, bool, String)=sqlx::query_as("SELECT current_database()::text,COALESCE(inet_server_addr()='127.0.0.1'::inet,false),current_setting('server_version_num')").fetch_one(&mut pg).await?;
    assert_eq!(identity, (DB.into(), true, "160014".into()));
    sqlx::query("SET TIME ZONE 'UTC'").execute(&mut pg).await?;
    let old = authored_ordered_rules_source_catalogue()?;
    let names = old.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
    assert_eq!(
        crate::pg::discover_schema(&mut pg, "public", &names).await?,
        old
    );
    for query in [
        "SELECT count(*) FROM telegram_chat_users",
        "SELECT count(*) FROM spammer_avatar_embeddings",
        "SELECT count(*) FROM admin_events",
        "SELECT count(*) FROM ask_runs",
    ] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(query)
                .fetch_one(&mut pg)
                .await?,
            0,
            "fixture must be fresh"
        );
    }
    let mut setup = pg.begin().await?;
    sqlx::raw_sql(PG_MIGRATION).execute(&mut *setup).await?;
    sqlx::raw_sql("INSERT INTO public.telegram_chat_users(chat_id,telegram_user_id,is_spammer,created_at,updated_at) VALUES(-1004242,7001,true,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'); INSERT INTO public.ask_runs(id,chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(10,-1004242,100,7001,'synthetic explicit ID','succeeded','2026-01-01 00:00:00+00');").execute(&mut *setup).await?;
    sqlx::query("INSERT INTO public.spammer_avatar_embeddings(chat_id,telegram_user_id,avatar_file_unique_id,avatar_file_id,status,attempts,processing_started_at,lease_expires_at,claim_token,next_attempt_at,confirmed_at,created_at,updated_at) VALUES(-1004242,7001,'synthetic-claimed','fixture-file','processing',1,'2026-01-01 00:00:00+00','2026-01-01 00:10:00+00',$1::text::uuid,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00'),(-1004242,7001,'synthetic-pending','fixture-file','pending',0,NULL,NULL,NULL,'2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00','2026-01-01 00:00:00+00')").bind(TOKEN).execute(&mut *setup).await?;
    setup.commit().await?;
    let schemas = authored_ordered_rules_avatar_claim_v2_source_catalogue()?;
    assert_eq!(
        crate::pg::discover_schema(&mut pg, "public", &names).await?,
        schemas
    );
    assert_eq!(schemas.len(), 79);
    let frozen = read_pg(&mut pg, &schemas).await?;
    let (_, _, seq) = crate::sequences::observe_on(&mut pg, "public", &names).await?;
    assert_eq!(seq.len(), 36);
    let frozen_seq = pg_floors(&mut pg, &seq).await?;
    assert_eq!(frozen_seq["admin_events"], (1, false));
    assert_eq!(frozen_seq["ask_runs"], (1, false));
    let native_db = turso::Builder::new_local(":memory:").build().await?;
    let native = native_db.connect()?;
    native.execute("PRAGMA foreign_keys=ON", ()).await?;
    native.execute_batch(V2).await?;
    let find = |name: &str| {
        schemas
            .iter()
            .find(|t| t.name == name)
            .context("fixture catalogue relation")
    };
    for name in crate::model::topological_order(&schemas)? {
        let t = find(&name)?;
        for row in frozen[&name].values() {
            insert_row_strict(&native, t, row).await?;
        }
    }
    // Independently model the source allocator reservation in this in-memory
    // test; actual complete import/sequence provenance is a separate gate.
    let installed = native_floors(&native).await?;
    let mut expected_old = Floors::new();
    for s in seq.iter().filter(|s| s.column_name == "id") {
        let old = installed.get(&s.table_name).copied().unwrap_or(0);
        let floor = old.max(s.last_value);
        assert!(floor > 0);
        if installed.contains_key(&s.table_name) {
            assert_eq!(
                native
                    .execute(
                        "UPDATE sqlite_sequence SET seq=?1 WHERE name=?2",
                        (floor, s.table_name.as_str())
                    )
                    .await?,
                1
            );
        } else {
            assert_eq!(
                native
                    .execute(
                        "INSERT INTO sqlite_sequence(name,seq) VALUES(?1,?2)",
                        (s.table_name.as_str(), floor)
                    )
                    .await?,
                1
            );
        }
        expected_old.insert(s.table_name.clone(), floor);
    }
    let before_floors = native_floors(&native).await?;
    assert_eq!(before_floors, expected_old);
    assert_eq!(before_floors.len(), 35);
    assert_eq!(before_floors["admin_events"], 1);
    assert_eq!(before_floors["ask_runs"], 10);
    let before = read_native(&native, &schemas).await?;
    ensure!(before == frozen, "V2 fixture initial typed rows differ");
    let avatar = find("spammer_avatar_embeddings")?;
    let key_for = |name: &str| {
        Row::from([
            ("chat_id".into(), LogicalValue::Int(-1004242)),
            ("telegram_user_id".into(), LogicalValue::Int(7001)),
            (
                "avatar_file_unique_id".into(),
                LogicalValue::Text(name.into()),
            ),
        ])
    };
    let claimed_key = avatar.pk_json(&key_for("synthetic-claimed"))?;
    let pending_key = avatar.pk_json(&key_for("synthetic-pending"))?;
    let pending = before[&avatar.name][&pending_key].clone();
    let mut expected = before.clone();
    let changed = expected
        .get_mut(&avatar.name)
        .context("avatar model")?
        .get_mut(&claimed_key)
        .context("claimed model")?;
    for (field, value) in [
        ("status", LogicalValue::Text("retry_wait".into())),
        ("claim_token", LogicalValue::Null),
        ("processing_started_at", LogicalValue::Null),
        ("lease_expires_at", LogicalValue::Null),
        ("error_kind", LogicalValue::Text("fixture_retry".into())),
        ("updated_at", LogicalValue::Text(AFTER.into())),
    ] {
        changed.insert(field.into(), value);
    }
    let new_avatar = row(
        avatar,
        avatar_value("synthetic-new", "processing", Some(NEW_TOKEN)),
    )?
    .values;
    let new_key = avatar.pk_json(&new_avatar)?;
    assert!(expected
        .get_mut(&avatar.name)
        .unwrap()
        .insert(new_key, new_avatar.clone())
        .is_none());
    assert_eq!(
        expected.get_mut(&avatar.name).unwrap().remove(&pending_key),
        Some(pending.clone())
    );
    let admin = find("admin_events")?;
    let admin_row = Row::from([
        ("id".into(), LogicalValue::Int(2)),
        ("telegram_user_id".into(), LogicalValue::Null),
        ("telegram_chat_id".into(), LogicalValue::Null),
        (
            "event_type".into(),
            LogicalValue::Text("synthetic-v2-first".into()),
        ),
        ("payload".into(), LogicalValue::Text("null".into())),
        ("created_at".into(), LogicalValue::Text(AFTER.into())),
    ]);
    assert!(expected
        .get_mut(&admin.name)
        .unwrap()
        .insert(admin.pk_json(&admin_row)?, admin_row)
        .is_none());
    let ask = find("ask_runs")?;
    assert_eq!(frozen[&ask.name].len(), 1);
    let mut new_ask = frozen[&ask.name].values().next().unwrap().clone();
    for (field, value) in [
        ("id", LogicalValue::Int(11)),
        ("command_message_id", LogicalValue::Int(101)),
        (
            "question",
            LogicalValue::Text("synthetic after explicit ID".into()),
        ),
        ("created_at", LogicalValue::Text(AFTER.into())),
    ] {
        new_ask.insert(field.into(), value);
    }
    assert!(expected
        .get_mut(&ask.name)
        .unwrap()
        .insert(ask.pk_json(&new_ask)?, new_ask)
        .is_none());
    assert_eq!(native.execute("UPDATE spammer_avatar_embeddings SET status='retry_wait',claim_token=NULL,processing_started_at=NULL,lease_expires_at=NULL,error_kind='fixture_retry',updated_at=?1 WHERE chat_id=-1004242 AND telegram_user_id=7001 AND avatar_file_unique_id='synthetic-claimed'",(AFTER,)).await?,1);
    insert_row_strict(&native, avatar, &new_avatar).await?;
    assert_eq!(native.execute("DELETE FROM spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7001 AND avatar_file_unique_id='synthetic-pending'",()).await?,1);
    assert_eq!(native.execute("INSERT INTO admin_events(event_type,payload,created_at) VALUES('synthetic-v2-first','null',?1)",(AFTER,)).await?,1);
    assert_eq!(native.execute("INSERT INTO ask_runs(chat_id,command_message_id,requester_user_id,question,status,created_at) VALUES(-1004242,101,7001,'synthetic after explicit ID','succeeded',?1)",(AFTER,)).await?,1);
    let after = read_native(&native, &schemas).await?;
    ensure!(
        after == expected,
        "V2 after-image exact independent model differs"
    );
    assert!(native
        .query("PRAGMA foreign_key_check", ())
        .await?
        .next()
        .await?
        .is_none());
    let after_floors = native_floors(&native).await?;
    let mut expected_floors = before_floors.clone();
    expected_floors.insert("admin_events".into(), 2);
    expected_floors.insert("ask_runs".into(), 11);
    assert_eq!(after_floors, expected_floors);
    let plan = plan_rows(&frozen, &before, &after)?;
    plan.validate(&schemas)?;
    // Do not change the generic test-only no-delete rule. The one independent
    // explicitly authored V2 leaf deletion is verified and applied separately.
    assert!(plan.expected_without_deletes(&frozen).is_err());
    // Independently calculated post-image must match the exact V2 native
    // write/readback and its one explicitly authored leaf deletion. The
    // existing SQL fixture path and admission checks remain unchanged.
    let ordered = plan.expected_with_deletes(&schemas, &frozen)?;
    assert_eq!(ordered.tables, expected);
    assert_eq!(
        ordered.deletion_order,
        vec![(avatar.name.clone(), pending_key.clone())]
    );
    assert!(schemas
        .iter()
        .all(|t| t.foreign_keys.iter().all(|fk| fk.ref_table != avatar.name)));
    let mut intermediate = after.clone();
    assert!(intermediate
        .get_mut(&avatar.name)
        .unwrap()
        .insert(pending_key, pending)
        .is_none());
    let mut expected_pg_seq = frozen_seq.clone();
    expected_pg_seq.insert("admin_events".into(), (3, false));
    expected_pg_seq.insert("ask_runs".into(), (12, false));
    let mut expected_seq_metadata = seq.clone();
    for s in &mut expected_seq_metadata {
        let (value, called) = expected_pg_seq[&s.table_name];
        s.last_value = value;
        s.is_called = called;
    }
    for commit in [false, true] {
        let mut tx = pg.begin().await?;
        apply(
            &mut tx,
            &schemas,
            &schemas,
            &frozen,
            &before,
            &intermediate,
            &intermediate,
            &seq,
            &frozen_seq,
            &after_floors,
            &before_floors,
        )
        .await?;
        assert_eq!(sqlx::query("DELETE FROM public.spammer_avatar_embeddings WHERE chat_id=-1004242 AND telegram_user_id=7001 AND avatar_file_unique_id='synthetic-pending' AND status='pending' AND claim_token IS NULL").execute(&mut *tx).await?.rows_affected(),1);
        ensure!(
            read_pg(&mut tx, &schemas).await? == expected,
            "V2 exact typed recovery mismatch"
        );
        assert_eq!(pg_floors(&mut tx, &seq).await?, expected_pg_seq);
        assert_eq!(
            crate::sequences::observe_on(&mut tx, "public", &names)
                .await?
                .2,
            expected_seq_metadata
        );
        let validated:i64=sqlx::query_scalar("SELECT count(*) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE n.nspname='public' AND c.contype='f' AND c.convalidated").fetch_one(&mut *tx).await?;
        assert_eq!(
            validated,
            schemas
                .iter()
                .map(|t| t.foreign_keys.len() as i64)
                .sum::<i64>()
        );
        if commit {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
            ensure!(
                read_pg(&mut pg, &schemas).await? == frozen,
                "V2 transaction rollback changed fixture data"
            );
            assert_eq!(pg_floors(&mut pg, &seq).await?, frozen_seq);
        }
    }
    pg.close().await?;
    let mut reopened = PgConnection::connect_with(&opts).await?;
    sqlx::query("SET TIME ZONE 'UTC'")
        .execute(&mut reopened)
        .await?;
    ensure!(
        read_pg(&mut reopened, &schemas).await? == expected,
        "V2 committed data differs after reopen"
    );
    assert_eq!(pg_floors(&mut reopened, &seq).await?, expected_pg_seq);
    let mut repeat = reopened.begin().await?;
    let err = apply(
        &mut repeat,
        &schemas,
        &schemas,
        &frozen,
        &before,
        &intermediate,
        &intermediate,
        &seq,
        &frozen_seq,
        &after_floors,
        &before_floors,
    )
    .await
    .err()
    .context("repeated V2 fixture application accepted")?;
    assert!(err.to_string().contains("fallback is not exactly frozen"));
    repeat.rollback().await?;
    ensure!(
        read_pg(&mut reopened, &schemas).await? == expected,
        "repeat refusal changed V2 committed data"
    );
    assert_eq!(pg_floors(&mut reopened, &seq).await?, expected_pg_seq);
    eprintln!("V2 synthetic reverse: {} tables, {} payload rows after, {} source allocators, exact UUID and JSON null roundtrip, transactional rollback, commit/reopen and repeat refusal; no authority",schemas.len(),after.values().map(BTreeMap::len).sum::<usize>(),seq.len());
    Ok(())
}
