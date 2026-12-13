//! Synthetic, local, one reader. Excludes import; no OS cache flush.
use anatase_turso::*;
use anyhow::Result;
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let arg = |name, default: i64| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let rows = arg("ROWS", 4096);
    let batch = usize::try_from(arg("BATCH", 512))?;
    let reads = arg("READS", 200);
    assert!(rows >= 670 && reads > 0);
    let rss = || {
        std::fs::read_to_string("/proc/self/status")
            .unwrap_or_default()
            .lines()
            .find(|l| l.starts_with("VmHWM"))
            .unwrap_or("RSS unavailable")
            .to_owned()
    };
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("bench.db");
    let scope = Scope {
        instance: "bench".into(),
        chat: 42,
    };
    let archive = Archive::open(file.to_str().unwrap(), scope.clone()).await?;
    let end = 1_800_000_000;
    let begin = Instant::now();
    let snapshot = Snapshot::new(
        scope,
        end,
        (1..=rows).map(|i| Fact {
            message: i,
            at: end - i,
            human: Some(i % 79),
            text: Some(format!("Встреча группа{} Москва", i % 67)),
            vector: None,
        }),
    )?;
    println!(
        "rows={rows} batch={batch} spool_s={:.3} {}",
        begin.elapsed().as_secs_f64(),
        rss()
    );
    let mut count = 0;
    while !archive.import(&snapshot, batch).await? {
        count += batch;
        if count % (batch * 32) == 0 {
            println!("imported={count} {}", rss());
        }
    }
    let secs = begin.elapsed().as_secs_f64();
    println!(
        "total_import_s={secs} rows_per_s={:.1} {}",
        rows as f64 / secs,
        rss()
    );
    for kind in ["literal", "fts"] {
        let start = Instant::now();
        let mut us = vec![];
        for i in 0..=reads {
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
            "{kind} warm_n={reads} p50_us={} p95_us={} p99_us={} total_qps={:.1}",
            us[(us.len() * 50).div_ceil(100) - 1],
            us[(us.len() * 95).div_ceil(100) - 1],
            us[(us.len() * 99).div_ceil(100) - 1],
            (reads + 1) as f64 / start.elapsed().as_secs_f64()
        );
    }
    println!(
        "{} files_bytes={}",
        rss(),
        std::fs::read_dir(dir.path())?
            .map(|f| f.unwrap().metadata().unwrap().len())
            .sum::<u64>()
    );
    Ok(())
}
