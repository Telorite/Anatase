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
    let file = std::env::var_os("BENCH_DB")
        .map_or_else(|| dir.path().join("bench.db"), std::path::PathBuf::from);
    anyhow::ensure!(!file.exists(), "benchmark requires fresh file");
    let staged = std::env::var_os("STAGED").is_some();
    let path = file.to_str().unwrap();
    let wal = || std::fs::metadata(format!("{path}-wal")).map_or(0, |m| m.len());
    let connect = || turso::Builder::new_local(path).experimental_index_method(true);
    if staged {
        let db = connect().build().await?;
        let c = db.connect()?;
        c.execute_batch(SCHEMA).await?;
        c.execute_batch(VERSION_SQL).await?;
    }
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
    let mut timings = Timings::default();
    let mut peak = 0;
    let load = Instant::now();
    loop {
        let done = archive
            .import_measured(&snapshot, batch, &mut timings)
            .await?;
        peak = peak.max(wal());
        if done {
            break;
        }
        count += batch;
        if count % (batch * 32) == 0 {
            println!("imported={count} {}", rss());
        }
    }
    let elapsed = load.elapsed();
    println!(
        "load_s={:.6} insert_s={:.6} commit_s={:.6} reconcile_s={:.6} wal_sample_max_bytes={peak} {}",
        elapsed.as_secs_f64(),
        (elapsed - timings.commit - timings.reconcile).as_secs_f64(),
        timings.commit.as_secs_f64(),
        timings.reconcile.as_secs_f64(),
        rss()
    );
    if staged {
        let db = connect().build().await?;
        let c = db.connect()?;
        for phase in ["load", "fts"] {
            if phase == "fts" {
                let t = Instant::now();
                c.execute_batch(FTS).await?;
                println!(
                    "fts_build_s={:.6} wal_bytes={} {}",
                    t.elapsed().as_secs_f64(),
                    wal(),
                    rss()
                );
            }
            let t = Instant::now();
            let status = c
                .prepare("pragma wal_checkpoint(truncate)")
                .await?
                .query_row(())
                .await?;
            assert_eq!(status.get::<i64>(0)?, 0);
            println!(
                "{phase}_checkpoint_s={:.6} db_bytes={} wal_bytes={}",
                t.elapsed().as_secs_f64(),
                file.metadata()?.len(),
                wal()
            );
        }
    }
    drop(archive);
    let secs = begin.elapsed().as_secs_f64();
    println!(
        "total_import_s={secs} rows_per_s={:.1} {}",
        rows as f64 / secs,
        rss()
    );
    let archive = Archive::open(
        path,
        Scope {
            instance: "bench".into(),
            chat: 42,
        },
    )
    .await?;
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
    println!("{} files_bytes={}", rss(), file.metadata()?.len() + wal());
    Ok(())
}
