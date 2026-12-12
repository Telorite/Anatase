//! Synthetic, local, one reader. Excludes import; no OS cache flush.
use anatase_turso::*;
use anyhow::Result;
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("bench.db");
    let scope = Scope {
        instance: "bench".into(),
        chat: 42,
    };
    let archive = Archive::open(file.to_str().unwrap(), scope.clone()).await?;
    let end = 1_800_000_000;
    let snapshot = Snapshot::new(
        scope,
        end,
        (1..=4096).map(|i| Fact {
            message: i,
            at: end - i,
            human: Some(i % 79),
            text: Some(format!("Встреча группа{} Москва", i % 67)),
            vector: None,
        }),
    )?;
    while !archive.import(&snapshot, 512).await? {}
    for kind in ["literal", "fts"] {
        let start = Instant::now();
        let mut us = vec![];
        for i in 0..201 {
            let query = format!("группа{}", 10 + (i * 37) % 57);
            let now = Instant::now();
            let ids = archive
                .search(
                    &query,
                    if kind == "literal" {
                        Mode::Literal
                    } else {
                        Mode::FullText
                    },
                    0,
                    end,
                    10,
                )
                .await?;
            let elapsed = now.elapsed().as_micros();
            assert_eq!(
                ids,
                (0..10)
                    .map(|j| 10 + (i * 37) % 57 + 67 * j)
                    .collect::<Vec<_>>()
            );
            if i == 0 {
                println!("{kind} first_us={elapsed}")
            } else {
                us.push(elapsed)
            }
        }
        us.sort_unstable();
        println!(
            "{kind} warm_n=200 p50_us={} p95_us={} p99_us={} total_qps={:.1}",
            us[99],
            us[189],
            us[197],
            201. / start.elapsed().as_secs_f64()
        );
    }
    println!(
        "files_bytes={}",
        std::fs::read_dir(dir.path())?
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum::<u64>()
    );
    Ok(())
}
