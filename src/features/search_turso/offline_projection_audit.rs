//! Test-only diagnostic: stream the exact existing application projection from
//! one already-audited read transaction. No index file, writer, API, provider,
//! readiness receipt or runtime admission. The ignored operator wrapper lives
//! in stats::turso::offline_stats, reusing its independent artifacts and scope.
use super::{PublicFacts, project_row, source_select};
use crate::features::memory::embedding::{EMBEDDINGGEMMA2_DIMENSIONS, EMBEDDINGGEMMA2_MODEL_ID};
use anyhow::{Context, ensure};
use turso::Connection;

/// Numeric aggregate only; deliberately no scoped identifier, text, vectors,
/// names, source model, timestamps or rejected-row details.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ProjectionAggregate {
    source_rows: usize,
    searchable: usize,
    original_text: usize,
    transcript: usize,
    hidden_tombstones: usize,
    visible_textless: usize,
    flagged_forward: usize,
    ready_rows: usize,
    ready_eligible: usize,
    ready_ineligible: usize,
    pub(super) projected_vectors: usize,
}

/// Caller owns the existing read-only, scope- and snapshot-pinned transaction.
/// Do not open a new database or create a projection generation here.
pub(crate) async fn audit_selected_scope_projection(
    conn: &Connection,
    scope: i64,
    capture_seq: i64,
    expected_rows: usize,
) -> anyhow::Result<ProjectionAggregate> {
    ensure!(
        scope < 0 && capture_seq >= 0 && expected_rows > 0,
        "offline scope or snapshot count invalid"
    );
    let model = Some(EMBEDDINGGEMMA2_MODEL_ID);
    let (sql, vector_col) = source_select(true, model);
    let mut rows = conn.query(&sql, (scope,)).await?;
    let mut summary = ProjectionAggregate::default();
    let mut previous_key = None;
    while let Some(row) = rows.next().await? {
        let ready = row.get::<Option<String>>(vector_col)?;
        ensure!(
            ready.as_deref().is_none_or(|status| status == "ready"),
            "unexpected projected embedding status"
        );
        let (doc, facts) = project_row(&row, capture_seq, true, model, vector_col)?;
        let facts = facts.context("public projection facts missing")?;
        let key = (doc.chat_id, doc.message_id);
        ensure!(
            doc.chat_id == scope
                && doc.source_seq == capture_seq
                && previous_key.is_none_or(|previous| previous < key),
            "offline projection scope, capture or key order mismatch"
        );
        previous_key = Some(key);
        summary.source_rows += 1;
        ensure!(
            summary.source_rows <= expected_rows,
            "offline projection row count exceeds audited source count"
        );

        // Independently compare the source's minimal visibility/eligibility
        // predicates to the projected facts. The parser stays entirely in
        // project_row; only direct source membership and nullness are checked.
        let source_user = row.get::<Option<i64>>(2)?;
        let ordinary_author = source_user.is_some() || row.get::<Option<i64>>(9)?.is_some();
        let forwarded = row.get::<i64>(8)? == 1;
        let automatic_forward = row.get::<i64>(14)? == 1;
        let visible = row.get::<Option<String>>(6)?.is_none()
            && row.get::<Option<String>>(7)?.is_none()
            && (ordinary_author || forwarded || automatic_forward);
        let expected_original = if visible {
            row.get::<Option<String>>(3)?
        } else {
            None
        };
        let expected_transcript = if visible && ordinary_author {
            row.get::<Option<String>>(25)?
        } else {
            None
        };
        let has_original = expected_original.is_some();
        let has_transcript = expected_transcript.is_some();
        let eligible = visible && has_original;
        ensure!(
            facts.ordinary_author == (visible && ordinary_author)
                && facts.forwarded == (visible && forwarded)
                && facts.automatic_forward == (visible && automatic_forward)
                && facts.original_text == expected_original
                && facts.transcript == expected_transcript
                && facts.searchable == (has_original || has_transcript)
                && doc.text == facts.body()
                && doc.user_id == if visible { source_user } else { None },
            "offline projection visibility/body/searchability mismatch"
        );
        if !visible {
            ensure!(
                facts == PublicFacts::default()
                    && doc.user_id.is_none()
                    && doc.reply_to_message_id.is_none()
                    && doc.text.is_empty()
                    && doc.deleted,
                "offline projection tombstone retains visible facts"
            );
        }
        ensure!(
            doc.embedding.len()
                == if ready.is_some() && eligible {
                    EMBEDDINGGEMMA2_DIMENSIONS
                } else {
                    0
                },
            "offline projection vector eligibility mismatch"
        );
        summary.searchable += usize::from(facts.searchable);
        summary.original_text += usize::from(has_original);
        summary.transcript += usize::from(has_transcript);
        summary.hidden_tombstones += usize::from(!visible);
        summary.visible_textless += usize::from(visible && !facts.searchable);
        summary.flagged_forward += usize::from(facts.forwarded || facts.automatic_forward);
        summary.ready_rows += usize::from(ready.is_some());
        summary.ready_eligible += usize::from(ready.is_some() && eligible);
        summary.ready_ineligible += usize::from(ready.is_some() && !eligible);
        summary.projected_vectors += usize::from(!doc.embedding.is_empty());
    }
    ensure!(
        summary.source_rows == expected_rows
            && summary.ready_rows == summary.ready_eligible + summary.ready_ineligible
            && summary.projected_vectors == summary.ready_eligible
            && summary.source_rows
                == summary.searchable + summary.hidden_tombstones + summary.visible_textless,
        "offline projection aggregate reconciliation mismatch"
    );
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::ErrorKind, path::Path};
    use turso::Builder;

    const SCOPE: i64 = -1001;

    // Entirely synthetic, mirrors the exact SELECT's source column contract.
    async fn fixture(path: &Path) -> anyhow::Result<()> {
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute_batch(r#"
            CREATE TABLE _turso_migration_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            INSERT INTO _turso_migration_meta VALUES('snapshot_id','synthetic-capacity-snapshot'),('last_change_seq','9');
            CREATE TABLE telegram_user_profiles(telegram_user_id INTEGER PRIMARY KEY, first_name TEXT, last_name TEXT, username TEXT);
            CREATE TABLE telegram_messages(chat_id INTEGER,message_id INTEGER,user_id INTEGER,text TEXT,created_at TEXT,reply_to_message_id INTEGER,deleted_by_bot_at TEXT,spam_marked_at TEXT,is_forwarded INTEGER NOT NULL,sender_chat_id INTEGER,is_automatic_forward INTEGER NOT NULL,via_bot_id INTEGER,has_links INTEGER NOT NULL,has_photo INTEGER NOT NULL,has_video INTEGER NOT NULL,has_document INTEGER NOT NULL,has_audio INTEGER NOT NULL,has_voice INTEGER NOT NULL,has_sticker INTEGER NOT NULL,has_animation INTEGER NOT NULL,raw_json TEXT,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE voice_transcription_jobs(chat_id INTEGER,message_id INTEGER,status TEXT,cleaned_text TEXT,PRIMARY KEY(chat_id,message_id));
            CREATE TABLE telegram_message_embeddings_gemma2(chat_id INTEGER,message_id INTEGER,status TEXT,embedding TEXT,embedding_model TEXT,PRIMARY KEY(chat_id,message_id));
            INSERT INTO telegram_user_profiles VALUES(10,'Fixture',NULL,'fixture');
            INSERT INTO telegram_messages VALUES
              (-1001,1,10,'selected','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,9,1,1,0,0,0,0,0,0,'{"video_note":{}}'),
              (-1001,2,10,NULL,'2026-03-01T00:00:00Z',1,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,1,0,0,'{}'),
              (-1001,3,10,'hidden','2026-03-01T00:00:00Z',1,'2026-03-02T00:00:00Z',NULL,0,NULL,0,NULL,0,0,0,0,0,1,0,0,'invalid-hidden-json'),
              (-1001,4,10,'spam','2026-03-01T00:00:00Z',NULL,NULL,'2026-03-02T00:00:00Z',0,NULL,0,NULL,0,0,0,0,0,0,0,0,'invalid-hidden-json'),
              (-1001,5,10,NULL,'2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,1,0,0,'{}'),
              (-1001,6,NULL,'forward','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,1,NULL,0,0,0,0,0,0,0,0,'{"forward_origin":{"chat":{"title":"fixture"}}}'),
              (-1001,7,NULL,'unowned','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'invalid-hidden-json'),
              (-1001,8,10,'','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}'),
              (-1001,9,10,'pending','2026-03-01T00:00:00Z',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'{}'),
              (-1002,1,10,'foreign','invalid-date',NULL,NULL,NULL,0,NULL,0,NULL,0,0,0,0,0,0,0,0,'invalid-json');
            INSERT INTO voice_transcription_jobs VALUES
             (-1001,2,'sent','cleaned'),(-1001,3,'sent','hidden'),(-1001,5,'pending','unsent'),(-1001,6,'sent','ignored-nonordinary');
            "#).await?;
        let vector = format!("[{}]", vec!["1"; EMBEDDINGGEMMA2_DIMENSIONS].join(","));
        for id in [1i64, 2, 3, 4, 5, 6, 7, 8] {
            conn.execute(
                "INSERT INTO telegram_message_embeddings_gemma2 VALUES(?1,?2,'ready',?3,?4)",
                (SCOPE, id, vector.as_str(), EMBEDDINGGEMMA2_MODEL_ID),
            )
            .await?;
        }
        // Non-ready and out-of-scope bad values must never become vectors.
        conn.execute_batch("INSERT INTO telegram_message_embeddings_gemma2 VALUES(-1001,9,'pending','invalid','wrong'),(-1002,1,'ready','invalid','wrong');").await?;
        Ok(())
    }

    fn image(path: &Path) -> anyhow::Result<Vec<Option<Vec<u8>>>> {
        ["", "-wal", "-shm", "-journal"]
            .into_iter()
            .map(|suffix| {
                let mut name = path.as_os_str().to_os_string();
                name.push(suffix);
                match fs::read(name) {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(err.into()),
                }
            })
            .collect()
    }

    #[tokio::test]
    async fn exact_offline_search_projection_aggregate_no_write() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("synthetic.db");
        fixture(&path).await?;
        let before = image(&path)?;
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        assert_eq!(
            audit_selected_scope_projection(&conn, SCOPE, 9, 9).await?,
            ProjectionAggregate {
                source_rows: 9,
                searchable: 5,
                original_text: 4,
                transcript: 1,
                hidden_tombstones: 3,
                visible_textless: 1,
                flagged_forward: 1,
                ready_rows: 8,
                ready_eligible: 3,
                ready_ineligible: 5,
                projected_vectors: 3,
            }
        );
        assert!(
            audit_selected_scope_projection(&conn, SCOPE, 9, 8)
                .await
                .is_err()
        );
        assert!(
            audit_selected_scope_projection(&conn, SCOPE, 9, 10)
                .await
                .is_err()
        );
        assert!(
            audit_selected_scope_projection(&conn, SCOPE, -1, 9)
                .await
                .is_err()
        );
        assert!(
            audit_selected_scope_projection(&conn, 1001, 9, 9)
                .await
                .is_err()
        );
        assert!(
            audit_selected_scope_projection(&conn, -1002, 9, 1)
                .await
                .is_err()
        );
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        assert!(
            image(&path)? == before,
            "read-only success/refusals changed bytes"
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_offline_search_projection_rejects_bad_selected_facts_no_write()
    -> anyhow::Result<()> {
        for mutation in [
            "UPDATE telegram_messages SET has_links=2 WHERE chat_id=-1001 AND message_id=1",
            "UPDATE telegram_messages SET raw_json='invalid' WHERE chat_id=-1001 AND message_id=1",
            "UPDATE telegram_message_embeddings_gemma2 SET embedding_model='wrong' WHERE chat_id=-1001 AND message_id=1",
        ] {
            let temp = tempfile::tempdir()?;
            let path = temp.path().join("synthetic.db");
            fixture(&path).await?;
            let db = Builder::new_local(path.to_str().context("fixture path")?)
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute(mutation, ()).await?;
            drop(conn);
            drop(db);
            let before = image(&path)?;
            let db = Builder::new_local(path.to_str().context("fixture path")?)
                .read_only(true)
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute("BEGIN", ()).await?;
            assert!(
                audit_selected_scope_projection(&conn, SCOPE, 9, 9)
                    .await
                    .is_err()
            );
            conn.execute("ROLLBACK", ()).await?;
            drop(conn);
            drop(db);
            assert!(image(&path)? == before, "read-only refusal changed bytes");
        }
        Ok(())
    }

    #[test]
    fn exact_private_capacity_mode_whitelist() -> anyhow::Result<()> {
        use super::super::offline_index_capacity_audit::CapacityFtsMode;
        assert_eq!(CapacityFtsMode::parse("eager")?, CapacityFtsMode::Eager);
        assert_eq!(
            CapacityFtsMode::parse("deferred")?,
            CapacityFtsMode::Deferred
        );
        for invalid in ["", "Eager", "deferred ", "abort", "auto"] {
            assert!(CapacityFtsMode::parse(invalid).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn exact_offline_norm_aggregates_and_bounded_pairs_no_write() -> anyhow::Result<()> {
        use super::super::offline_semantic_norm_audit::audit_selected_scope_norms;
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("synthetic-norm.db");
        fixture(&path).await?;
        let before = image(&path)?;
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        let result = audit_selected_scope_norms(&conn, SCOPE, 9, 9).await?;
        assert_eq!(result.source_rows, 9);
        assert_eq!(result.ordinary_nonforward_vectors, 2);
        assert_eq!(result.norms.vectors, 3);
        assert_eq!(result.norms.f64_norm_min, Some(512.0_f64.sqrt()));
        assert_eq!(result.norms.f64_norm_max, Some(512.0_f64.sqrt()));
        assert_eq!(result.norms.f32_squared_norm_zero, 0);
        assert_eq!(result.norms.f32_squared_norm_subnormal, 0);
        assert_eq!(result.document_proxies, 2);
        assert_eq!(result.sampled_targets, 3);
        assert_eq!(result.sampled_pairs, 6);
        for distance in [&result.blob, &result.text] {
            assert_eq!(distance.query_or_decode_error, 0);
            assert_eq!(distance.nonfinite, 0);
            assert_eq!(distance.material_range_violation, 0);
            assert_eq!(distance.delta_gt_epsilon, 0);
        }
        assert_eq!(result.blob_text_finite_delta_gt_epsilon, 0);
        assert!(
            audit_selected_scope_norms(&conn, SCOPE, 9, 8)
                .await
                .is_err()
        );
        assert!(
            audit_selected_scope_norms(&conn, SCOPE - 1, 9, 9)
                .await
                .is_err()
        );
        conn.execute("ROLLBACK", ()).await?;
        drop(conn);
        drop(db);
        assert!(
            image(&path)? == before,
            "norm diagnostic changed source bytes"
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_offline_norm_diagnostic_matches_oracle_for_extreme_norm() -> anyhow::Result<()> {
        use super::super::offline_semantic_norm_audit::audit_selected_scope_norms;
        use crate::features::memory::embedding::pgvector_literal_for_dimensions;
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("synthetic-norm-underflow.db");
        fixture(&path).await?;
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .build()
            .await?;
        let conn = db.connect()?;
        let mut tiny = vec![2.5e-23_f32; EMBEDDINGGEMMA2_DIMENSIONS];
        tiny[0] = 4e-23;
        let literal = pgvector_literal_for_dimensions(&tiny, EMBEDDINGGEMMA2_DIMENSIONS)?;
        conn.execute(
            "UPDATE telegram_message_embeddings_gemma2 SET embedding=?1 WHERE chat_id=?2 AND message_id=1",
            (literal, SCOPE),
        ).await?;
        drop(conn);
        drop(db);
        let before = image(&path)?;
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        let result = audit_selected_scope_norms(&conn, SCOPE, 9, 9).await?;
        assert_eq!(result.norms.vectors, 3);
        assert_eq!(result.norms.f32_squared_norm_subnormal, 1);
        assert_eq!(result.norms.vectors_with_nonzero_square_rounded_zero, 1);
        assert_eq!(result.sampled_pairs, 6);
        assert_eq!(result.sampled_f32_norm_product_zero, 1);
        // The scalar risk counters above still identify this fixture, but
        // the repaired engine must match the independent high-precision
        // distance oracle for every sampled pair, on both input encodings.
        for distance in [&result.blob, &result.text] {
            assert_eq!(distance.material_range_violation, 0, "{result:?}");
            assert_eq!(distance.delta_gt_epsilon, 0, "{result:?}");
            assert_eq!(distance.query_or_decode_error, 0, "{result:?}");
            assert_eq!(distance.nonfinite, 0, "{result:?}");
        }
        assert_eq!(result.blob_text_finite_delta_gt_epsilon, 0);
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        assert!(
            image(&path)? == before,
            "underflow diagnostic changed source bytes"
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_offline_search_index_capacity_private_build_and_cleanup() -> anyhow::Result<()> {
        use super::super::offline_index_capacity_audit::CapacityFtsMode;
        for mode in [CapacityFtsMode::Eager, CapacityFtsMode::Deferred] {
            capacity_fixture(mode).await?;
        }
        Ok(())
    }

    async fn capacity_fixture(
        mode: super::super::offline_index_capacity_audit::CapacityFtsMode,
    ) -> anyhow::Result<()> {
        use super::super::offline_index_capacity_audit::audit_private_index_capacity;
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir()?;
        // The owner-private source directory is part of the production audit
        // contract; establish it before writing this synthetic fixture.
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700))?;
        let path = temp.path().join("synthetic.db");
        fixture(&path).await?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let output = temp.path().join("private-output");
        fs::create_dir(&output)?;
        fs::set_permissions(&output, fs::Permissions::from_mode(0o700))?;
        let before = image(&path)?;
        let db = Builder::new_local(path.to_str().context("fixture path")?)
            .read_only(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("BEGIN", ()).await?;
        let result = audit_private_index_capacity(
            &conn,
            &path,
            &output,
            ("synthetic-capacity-snapshot", 9, SCOPE, 9),
            None,
            mode,
        )
        .await?;
        assert_eq!(result.fts_mode, mode);
        assert_eq!(result.documents, 9);
        assert_eq!(result.vectors_512, 3);
        assert!(result.final_logical_bytes() > 0);
        assert!(
            !result.semantic_proxy_attempted
                && !result.semantic_proxy_failed
                && result.semantic_document_vector_proxy.is_none()
        );
        assert!(fs::read_dir(&output)?.next().is_none());

        // Wrong snapshot is refused by the exact source-metadata gate, and
        // the disposable output must still be empty after refusal.
        assert!(
            audit_private_index_capacity(
                &conn,
                &path,
                &output,
                ("wrong-synthetic-snapshot", 9, SCOPE, 9),
                None,
                mode,
            )
            .await
            .is_err()
        );
        assert!(fs::read_dir(&output)?.next().is_none());
        // Count and scope disagreement refuse before materialization.
        assert!(
            audit_private_index_capacity(
                &conn,
                &path,
                &output,
                ("synthetic-capacity-snapshot", 9, SCOPE, 8),
                None,
                mode,
            )
            .await
            .is_err()
        );
        assert!(
            audit_private_index_capacity(
                &conn,
                &path,
                &output,
                ("synthetic-capacity-snapshot", 9, -1002, 1),
                None,
                mode,
            )
            .await
            .is_err()
        );
        assert!(fs::read_dir(&output)?.next().is_none());
        // Never reuse an existing output or another location.
        let retained = output.join("untouched");
        fs::write(&retained, b"synthetic sentinel")?;
        assert!(
            audit_private_index_capacity(
                &conn,
                &path,
                &output,
                ("synthetic-capacity-snapshot", 9, SCOPE, 9),
                None,
                mode,
            )
            .await
            .is_err()
        );
        assert_eq!(fs::read(&retained)?, b"synthetic sentinel");
        let another = tempfile::tempdir()?;
        assert!(
            audit_private_index_capacity(
                &conn,
                &path,
                another.path(),
                ("synthetic-capacity-snapshot", 9, SCOPE, 9),
                None,
                mode,
            )
            .await
            .is_err()
        );
        conn.execute("COMMIT", ()).await?;
        drop(conn);
        drop(db);
        assert!(
            image(&path)? == before,
            "private index rehearsal changed source bytes"
        );
        Ok(())
    }
}
