use anatase_engine_api::Cohorts;
use anatase_turso::*;
use anyhow::Result;

fn vector(axis: usize) -> Vec<f32> {
    let mut v = vec![0.; 512];
    v[axis] = 1.;
    v
}
fn scope(chat: i64) -> Scope {
    Scope {
        instance: "one".into(),
        chat,
    }
}
const T: i64 = 1_728_007_200;
fn rows() -> Vec<Fact> {
    vec![
        Fact {
            message: 1,
            human: Some(7),
            at: T - 1,
            text: Some("Москва".into()),
            vector: Some(vector(0)),
        },
        Fact {
            message: 2,
            human: Some(7),
            at: T,
            text: Some("Встреча в МОСКВЕ".into()),
            vector: Some(vector(1)),
        },
        Fact {
            message: 3,
            human: Some(8),
            at: T + 1,
            text: None,
            vector: None,
        },
        Fact {
            message: 4,
            human: None,
            at: T + 1,
            text: Some("".into()),
            vector: None,
        },
        Fact {
            message: 5,
            human: Some(8),
            at: T + 86400,
            text: Some("москва".into()),
            vector: None,
        },
    ]
}
#[tokio::test]
async fn reopen_and_scope() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("archive.db");
    let file = file.to_str().unwrap();
    let mut facts = rows();
    facts.reverse();
    facts.push(facts[0].clone());
    let cutoff = T + 90000;
    let snapshot = Snapshot::new(scope(1), cutoff, facts)?;
    {
        let a = Archive::open(file, scope(1)).await?;
        assert!(!a.import(&snapshot, 2).await?);
        assert!(a.human_days(0, cutoff).await.is_err());
        let mut changed = rows();
        changed[0].human = Some(99);
        assert!(
            a.import(&Snapshot::new(scope(1), cutoff, changed)?, 3)
                .await
                .is_err()
        );
    }
    let a = Archive::open(file, scope(1)).await?;
    assert!(a.import(&snapshot, 3).await?);
    assert!(a.import(&snapshot, 3).await?);
    assert_eq!(a.human_days(T, cutoff).await?, [(8, 20000), (8, 20001)]);
    assert_eq!(a.human_days(0, T + 1).await?, [(7, 19999), (7, 20000)]);
    assert!(a.human_days(T, cutoff + 1).await.is_err());
    let b = Archive::open(file, scope(2)).await?;
    assert!(b.import(&snapshot, 1).await.is_err());
    assert!(b.import(&Snapshot::new(scope(2), cutoff, [])?, 1).await?);
    assert!(b.human_days(0, cutoff).await?.is_empty());
    assert!(
        b.search("Москва", Mode::Literal, 0, cutoff, 1)
            .await?
            .is_empty()
    );
    let c = Archive::open(
        file,
        Scope {
            instance: "two".into(),
            chat: 1,
        },
    )
    .await?;
    assert!(c.human_days(0, cutoff).await.is_err());
    Ok(())
}

#[tokio::test]
async fn retrieval() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let a = Archive::open(dir.path().join("query.db").to_str().unwrap(), scope(1)).await?;
    let end = T + 90000;
    assert!(a.import(&Snapshot::new(scope(1), end, rows())?, 16).await?);
    assert_eq!(a.search("МосКвА", Mode::Literal, 0, end, 10).await?, [5, 1]);
    assert_eq!(
        a.search("Москва", Mode::Hybrid(None), T, end, 10).await?,
        [5]
    );
    assert_eq!(
        a.search("Москва", Mode::Vector(&vector(1)), 0, end, 1)
            .await?,
        [2]
    );
    assert_eq!(
        a.search("Москва", Mode::Hybrid(Some(&vector(1))), 0, end, 3)
            .await?,
        [1, 5, 2]
    );
    assert_eq!(a.search("встреча", Mode::FullText, 0, end, 10).await?, [2]);
    assert!(a.search("a", Mode::Vector(&[1.]), 0, end, 1).await.is_err());
    Ok(())
}

#[tokio::test]
async fn rejects_unknown_schema_and_bad_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("wrong.db");
    let file = file.to_str().unwrap();
    {
        let db = turso::Builder::new_local(file).build().await?;
        db.connect()?.execute_batch("pragma user_version=9").await?;
    }
    assert!(Archive::open(file, scope(1)).await.is_err());
    let mut conflicting = rows();
    conflicting[1].message = 1;
    assert!(Snapshot::new(scope(1), T + 90000, conflicting).is_err());
    assert!(Snapshot::new(scope(1), T, rows()).is_err());
    Ok(())
}

#[tokio::test]
async fn active_generation_is_stable_during_other_imports() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("concurrent.db");
    let file = file.to_str().unwrap();
    let a = Archive::open(file, scope(1)).await?;
    let b = Archive::open(file, scope(2)).await?;
    let end = T + 90000;
    a.import(&Snapshot::new(scope(1), end, rows())?, 16).await?;
    let snap = Snapshot::new(scope(2), end, rows())?;
    for _ in 0..5 {
        let (read, write) = tokio::join!(
            a.search("Москва", Mode::FullText, 0, end, 10),
            b.import(&snap, 1)
        );
        write?;
        assert_eq!(read?, [5, 2, 1]);
    }
    Ok(())
}

#[path = "../../cohort_fixture.rs"]
mod cohort_fixture;

#[tokio::test]
async fn same_daily_facts_as_postgres() -> Result<()> {
    use cohort_fixture::*;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("parity.db");
    let archive = Archive::open(file.to_str().unwrap(), scope(1)).await?;
    let facts = EVENTS.iter().enumerate().map(|(i, &(author, at))| Fact {
        message: i as i64 + 1,
        at,
        human: Some(author),
        text: Some("example".into()),
        vector: None,
    });
    let snapshot = Snapshot::new(scope(1), CUTOFF + 1, facts)?;
    assert!(archive.import(&snapshot, 100).await?);
    assert_eq!(archive.human_days(START, CUTOFF).await?, EXPECTED);
    Ok(())
}

#[tokio::test]
async fn fork_storage_and_fts_archive_share_one_turso_runtime() -> Result<()> {
    use teloxide_storage::{
        TursoKvStorage,
        v2::{KvStorage, Scope as KvScope, ScopedKey},
    };

    let dir = tempfile::tempdir()?;
    let kv_file = dir.path().join("metadata.db");
    let archive_file = dir.path().join("messages.db");
    let archive = Archive::open(archive_file.to_str().unwrap(), scope(1)).await?;
    let cutoff = T + 90000;
    let snapshot = Snapshot::new(scope(1), cutoff, rows())?;
    let key = ScopedKey::new(KvScope::new("one")?, "chat-1")?;
    let other = ScopedKey::new(KvScope::new("two")?, "chat-1")?;
    {
        let kv = TursoKvStorage::open(kv_file.to_str().unwrap()).await?;
        assert!(!archive.import(&snapshot, 2).await?);
        assert!(kv.get(&key).await?.is_none());
        assert!(archive.import(&snapshot, 32).await?);
        kv.put(key.clone(), cutoff.to_be_bytes().to_vec()).await?;
    }
    let kv = TursoKvStorage::open(kv_file.to_str().unwrap()).await?;
    assert_eq!(kv.get(&key).await?, Some(cutoff.to_be_bytes().to_vec()));
    assert!(kv.get(&other).await?.is_none());
    assert_eq!(
        archive
            .search("Москва", Mode::FullText, 0, cutoff, 5)
            .await?,
        [5, 2, 1]
    );
    Ok(())
}

#[tokio::test]
async fn recreated_source_resumes_and_detects_embedding_corruption() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("resume.db");
    let file = path.to_str().unwrap();
    let cutoff = T + 90000;
    let snapshot = || Snapshot::new(scope(1), cutoff, rows());
    {
        let a = Archive::open(file, scope(1)).await?;
        assert!(!a.import(&snapshot()?, 2).await?);
    }
    let mutate = |sql: &'static str| async move {
        let db = turso::Builder::new_local(file)
            .experimental_index_method(true)
            .build()
            .await?;
        db.connect()?.execute(sql, ()).await?;
        Ok::<(), anyhow::Error>(())
    };
    mutate("update facts set embedding=null where message=1").await?;
    {
        let a = Archive::open(file, scope(1)).await?;
        let mut changed = rows();
        changed[0].vector = None;
        assert!(
            a.import(&Snapshot::new(scope(1), cutoff, changed)?, 3)
                .await
                .unwrap_err()
                .to_string()
                .contains("source changed")
        );
        assert!(
            a.import(&snapshot()?, 3)
                .await
                .unwrap_err()
                .to_string()
                .contains("reconciliation")
        );
        assert!(a.human_days(0, cutoff).await.is_err());
    }
    {
        let db = turso::Builder::new_local(file)
            .experimental_index_method(true)
            .build()
            .await?;
        let conn = db.connect()?;
        let v = vector(0);
        let text = format!(
            "[{}]",
            v.iter().map(f32::to_string).collect::<Vec<_>>().join(",")
        );
        conn.execute(
            "update facts set embedding=vector32(?1) where message=1",
            turso::params![text],
        )
        .await?;
    }
    let a = Archive::open(file, scope(1)).await?;
    // The textual vector32 oracle must reconcile byte-for-byte with direct BLOBs.
    assert!(
        a.import(
            &Snapshot::new(scope(1), cutoff, rows().into_iter().rev())?,
            3
        )
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn russian_forms_after_reopen_are_fts_only() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ru.db");
    let file = path.to_str().unwrap();
    let end = T + 90000;
    {
        let a = Archive::open(file, scope(1)).await?;
        assert!(a.import(&Snapshot::new(scope(1), end, rows())?, 16).await?);
    }
    let a = Archive::open(file, scope(1)).await?;
    assert_eq!(a.search("встречи", Mode::FullText, 0, end, 10).await?, [2]);
    assert!(
        a.search("встречи", Mode::Literal, 0, end, 10)
            .await?
            .is_empty()
    );
    assert!(
        a.search("проводы", Mode::FullText, 0, end, 10)
            .await?
            .is_empty()
    );
    Ok(())
}
