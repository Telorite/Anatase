//! Kernel lab only. All methods use the same normalized corpus and queries.
use std::time::Instant;
use turso_core::vector::{
    dense_prefix_cache::{CacheIdentity, DensePrefixCache, PrefixCacheSnapshot, StagedRow},
    matryoshka::{CascadeMode, cascade_topk_dot, prefix_cosine_f32},
    operations::distance_cos::vector_distance_cos,
    turboquant::{TurboQuantCodec, TurboQuantConfig},
    vector_types::Vector,
};

const D: usize = 512;
const N: usize = 4096;
const Q: usize = 100;
const K: usize = 10;
const P: usize = 128;
const SHORT: usize = 256;

fn dot(x: &[f32], y: &[f32]) -> f64 {
    x.iter()
        .zip(y)
        .map(|(&a, &b)| f64::from(a) * f64::from(b))
        .sum()
}
fn best(scores: impl Iterator<Item = (usize, f64)>, k: usize) -> Vec<usize> {
    let mut scores: Vec<_> = scores.collect();
    scores.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    scores.into_iter().take(k).map(|p| p.0).collect()
}
fn main() {
    let mode = std::env::args().nth(1).unwrap();
    let mut seed = 42u64;
    let mut data = vec![0f32; (N + Q) * D];
    for row in data.as_chunks_mut::<D>().0 {
        for x in row.iter_mut() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            *x = (seed >> 32) as i32 as f32;
        }
        let norm = dot(row, row).sqrt();
        for x in row {
            *x = (f64::from(*x) / norm) as f32
        }
    }
    let (corpus, queries) = data.split_at(N * D);
    let docs = || corpus.as_chunks::<D>().0.iter();
    let start = Instant::now();
    let mut bytes = 0;
    let blocks = match mode.as_str() {
        "tq" => std::iter::once(0..D).collect(),
        "pbq" => vec![0..128, 128..256, 256..512],
        _ => vec![],
    };
    let mut packed = vec![];
    for range in blocks {
        let codec = TurboQuantCodec::new(range.len(), TurboQuantConfig::default()).unwrap();
        let codes: Vec<_> = docs()
            .map(|x| {
                let code = codec.encode(&x[range.clone()]).unwrap();
                bytes += code.mse_packed.len() + code.qjl_bits.len() + 8;
                code
            })
            .collect();
        packed.push((range, codec, codes));
    }
    let cache = DensePrefixCache::new(8 << 20);
    let mut segments = vec![];
    if mode == "dense" {
        let rows: Vec<_> = docs()
            .enumerate()
            .map(|(i, x)| StagedRow {
                rowid: i as i64,
                prefix: &x[..P],
                total_norm: dot(x, x).sqrt(),
            })
            .collect();
        let staged = cache.stage(P, &rows).unwrap();
        let (token, ok) = cache.publish(
            staged,
            PrefixCacheSnapshot::Wal {
                checkpoint_sequence: 1,
                max_frame: 1,
            },
            CacheIdentity {
                database_incarnation: 1,
                index_runtime_id: 1,
                schema_generation: 1,
            },
        );
        assert!(ok);
        segments = cache.segments_for_token(&token);
        assert_eq!(segments.iter().map(|s| s.rows()).sum::<usize>(), N);
        bytes = cache.total_bytes();
    }
    let mut norms = vec![];
    if matches!(mode.as_str(), "cascade" | "bounded") {
        norms = docs()
            .map(|x| (dot(x, x).sqrt() as f32).next_up())
            .collect();
        bytes = 4 * N;
    }
    let build = start.elapsed();
    let mut hits = 0;
    let mut us = vec![];
    for q in queries.as_chunks::<D>().0 {
        let truth = best(docs().enumerate().map(|(i, x)| (i, dot(x, q))), K);
        let start = Instant::now();
        let found = match mode.as_str() {
            "exact" => {
                let q = Vector::from_slice(bytemuck::cast_slice(q)).unwrap();
                best(
                    docs().enumerate().map(|(i, x)| {
                        let v = Vector::from_slice(bytemuck::cast_slice(x)).unwrap();
                        (i, -vector_distance_cos(&q, &v).unwrap())
                    }),
                    K,
                )
            }
            "tq" | "pbq" => best(
                (0..N).map(|i| {
                    (
                        i,
                        packed
                            .iter()
                            .map(|(r, c, codes)| c.estimate_dot(&codes[i], &q[r.clone()]).unwrap())
                            .sum(),
                    )
                }),
                K,
            ),
            "cascade" | "bounded" => cascade_topk_dot(
                corpus,
                D,
                &norms,
                q,
                P,
                K,
                if mode == "bounded" {
                    CascadeMode::ExactBounded
                } else {
                    CascadeMode::ApproxTopN(SHORT)
                },
            )
            .unwrap()
            .0
            .into_iter()
            .map(|x| x.0)
            .collect(),
            "dense" => {
                let ids = best(
                    segments
                        .iter()
                        .flat_map(|s| s.iter_rows())
                        .map(|(id, x, _, _)| (id as usize, prefix_cosine_f32(&q[..P], x))),
                    SHORT,
                );
                best(
                    ids.into_iter()
                        .map(|i| (i, dot(&corpus[i * D..(i + 1) * D], q))),
                    K,
                )
            }
            _ => panic!(),
        };
        us.push(start.elapsed().as_micros());
        assert_eq!(found.len(), K);
        hits += truth.iter().filter(|id| found.contains(id)).count();
    }
    us.sort();
    println!(
        "{mode} n={N} queries={Q} payload_bytes={bytes} build_ms={} recall10={:.4} p50_us={} p95_us={} p99_us={} {}",
        build.as_millis(),
        hits as f64 / (Q * K) as f64,
        us[49],
        us[94],
        us[98],
        std::fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find(|l| l.starts_with("VmHWM"))
            .unwrap()
    );
    if matches!(mode.as_str(), "exact" | "bounded") {
        assert_eq!(hits, Q * K)
    }
    if mode == "dense" {
        cache.invalidate_all();
    }
}
