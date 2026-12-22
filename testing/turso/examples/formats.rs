use anatase_turso::*;
use anyhow::Result;
use teloxide_storage::{
    TursoKvStorage,
    v2::{KvStorage, Scope as KvScope, ScopedKey},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let path = std::env::var("BENCH_DB")?;
    let action = std::env::args().nth(1).unwrap();
    let scope = Scope {
        instance: "one".into(),
        chat: 1,
    };
    let snap = Snapshot::new(
        scope.clone(),
        9,
        (1..=4).map(|i| Fact {
            message: i,
            at: i,
            human: Some(i),
            text: Some("Встреча".into()),
            vector: Some(vec![i as f32; 512]),
        }),
    )?;
    assert_eq!(
        std::path::Path::new(&path).exists(),
        matches!(action.as_str(), "read" | "reject" | "resume")
    );
    let opened = Archive::open(&path, scope).await;
    if action == "reject" {
        println!("rejection {:?}", opened.as_ref().err());
        assert!(
            opened
                .err()
                .unwrap()
                .to_string()
                .contains("unsupported FTS tokenizer 'ru_stem'")
        );
        println!("v{SCHEMA_VERSION} rejected future schema");
        return Ok(());
    }
    let archive = opened?;
    let key = ScopedKey::new(KvScope::new("one")?, "generation")?;
    let kv = TursoKvStorage::open(&format!("{path}.kv")).await?;
    if action == "interrupt" {
        assert!(!archive.import(&snap, 2).await?);
        assert!(kv.get(&key).await?.is_none());
        println!("v{SCHEMA_VERSION} interrupted after commit");
        std::process::exit(0);
    }
    if action == "resume" {
        assert!(kv.get(&key).await?.is_none());
        assert!(
            archive
                .search("встреча", Mode::FullText, 0, 9, 10)
                .await
                .is_err()
        );
    }
    if action != "read" {
        assert!(
            archive
                .import(&snap, if action == "resume" { 2 } else { 4 })
                .await?
        );
        kv.put(key.clone(), vec![1, 2, 3]).await?;
    }
    assert_eq!(kv.get(&key).await?, Some(vec![1, 2, 3]));
    assert_eq!(
        archive.search("встреча", Mode::FullText, 0, 9, 10).await?,
        [4, 3, 2, 1]
    );
    let hits = archive.search("встречи", Mode::FullText, 0, 9, 10).await?;
    if action == "read" && std::env::var_os("V1").is_some()
        || action == "resume"
        || SCHEMA_VERSION == 1
    {
        assert!(hits.is_empty())
    } else {
        assert_eq!(hits, [4, 3, 2, 1])
    }
    println!("v{SCHEMA_VERSION} {action} storage+fts ok");
    Ok(())
}
