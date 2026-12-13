use anatase_turso::{HUMAN_DAYS_SQL, Mode, search_sql};
use anyhow::Result;
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let path = std::env::var("BENCH_DB")?;
    assert!(std::path::Path::new(&path).is_file());
    let db = turso::Builder::new_local(&path)
        .experimental_index_method(true)
        .build()
        .await?;
    let c = db.connect()?;
    let n: i64 = std::env::var("ROWS")?.parse()?;
    let probe = std::env::var("PROBE")?;
    let hash = std::env::var("TURSO_HASH_AGG").as_deref() == Ok("1");
    let v = [1.; 512];
    let sql=match probe.as_str(){
        "days"=>HUMAN_DAYS_SQL.to_owned(),
        "literal"=>search_sql(Mode::Literal)?.0,
        "fts"=>search_sql(Mode::FullText)?.0,
        "vector"=>search_sql(Mode::Vector(&v))?.0,
        "hybrid"=>search_sql(Mode::Hybrid(Some(&v)))?.0,
        "group"=>"select human,count(*) as n from facts where instance='bench' and chat=42 group by human order by n desc,human".into(),
        "control"=>"select human,count(*) from facts where instance='bench' and chat=42 group by human".into(),
        "distinct"=>"select distinct human from facts where instance='bench' and chat=42".into(),
        "wide"=>"select distinct at+0 from facts where instance='bench' and chat=42".into(),
        _=>panic!()
    };
    println!("probe={probe} hash={hash} sql={sql}");
    let mut ops = std::collections::BTreeSet::new();
    for prefix in ["explain query plan", "explain"] {
        let mut r = c.query(&format!("{prefix} {sql}"), ()).await?;
        while let Some(row) = r.next().await? {
            if prefix == "explain" {
                ops.insert(row.get::<String>(1)?);
            } else {
                println!("{}", row.get::<String>(3)?);
            }
        }
    }
    println!("{ops:?}");
    assert_eq!(
        ops.iter().any(|op| op.starts_with("HashAgg")),
        hash && probe == "group"
    );
    if !matches!(probe.as_str(), "distinct" | "wide" | "group") {
        return Ok(());
    }
    if probe != "group" {
        assert!(ops.contains("HashDistinct"))
    }
    let mut us = vec![];
    for _ in 0..5 {
        let mut seen = vec![false; if probe == "wide" { n as usize } else { 79 }];
        let start = Instant::now();
        let mut r = c.query(&sql, ()).await?;
        let mut prev = None;
        while let Some(row) = r.next().await? {
            let x = row.get::<i64>(0)?;
            let id = if probe == "wide" {
                1_800_000_000 - x - 1
            } else {
                x
            } as usize;
            assert!(!std::mem::replace(&mut seen[id], true));
            if probe == "group" {
                let count = row.get::<i64>(1)?;
                assert_eq!(count, n / 79 + i64::from(x > 0 && x <= n % 79));
                let key = (-count, x);
                assert!(prev.is_none_or(|p| p < key));
                prev = Some(key);
            }
        }
        us.push(start.elapsed().as_micros());
        assert!(seen.into_iter().all(|v| v));
    }
    us.sort();
    println!(
        "us={us:?} median_us={} {}",
        us[2],
        std::fs::read_to_string("/proc/self/status")?
            .lines()
            .find(|l| l.starts_with("VmHWM"))
            .unwrap()
    );
    Ok(())
}
