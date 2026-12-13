//! External merge sort. Each ascending run streams to an anonymous file.
//! At most one run per binary level survives. Memory is independent of row
//! count (two decoded records, bounded I/O buffers, and a fixed run stack).
use super::{Fact, Scope, vector_bytes};
use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, Write};
use tempfile::tempfile;

const MAX_TEXT: usize = 1024 * 1024;
type Run = BufWriter<File>;
fn encode(r: &Fact) -> Result<Vec<u8>> {
    let mut b = Vec::new();
    b.extend(r.message.to_le_bytes());
    b.extend(r.at.to_le_bytes());
    b.push(u8::from(r.human.is_some()));
    b.extend(r.human.unwrap_or_default().to_le_bytes());
    b.push(u8::from(r.text.is_some()));
    let text = r.text.as_deref().unwrap_or_default();
    ensure!(text.len() <= MAX_TEXT, "oversize source text");
    b.extend((text.len() as u32).to_le_bytes());
    b.extend(text.as_bytes());
    if let Some(v) = &r.vector {
        b.extend(vector_bytes(v)?);
    }
    Ok(b)
}
fn decode(mut bytes: &[u8]) -> Result<Fact> {
    let message = i64::from_le_bytes(take(&mut bytes)?);
    let at = i64::from_le_bytes(take(&mut bytes)?);
    let has_author = take::<1>(&mut bytes)?[0];
    let human = (has_author == 1).then_some(i64::from_le_bytes(take(&mut bytes)?));
    let has_text = take::<1>(&mut bytes)?[0];
    let len = u32::from_le_bytes(take(&mut bytes)?) as usize;
    ensure!(
        len <= MAX_TEXT && len <= bytes.len(),
        "invalid spool length"
    );
    let (body, vector) = bytes.split_at(len);
    let text = (has_text == 1).then_some(std::str::from_utf8(body)?.to_owned());
    ensure!(
        vector.is_empty() || vector.len() == 2048,
        "invalid embedding length"
    );
    let vector = (!vector.is_empty()).then(|| {
        vector
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| f32::from_le_bytes(*c))
            .collect()
    });
    Ok(Fact {
        message,
        at,
        human,
        text,
        vector,
    })
}
fn take<const N: usize>(r: &mut impl Read) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    r.read_exact(&mut bytes)?;
    Ok(bytes)
}
fn write_row(w: &mut impl Write, b: &[u8]) -> Result<()> {
    w.write_all(&(b.len() as u32).to_le_bytes())?;
    w.write_all(b)?;
    Ok(())
}
fn read_row(r: &mut impl Read) -> Result<Option<Vec<u8>>> {
    let mut size = [0; 4];
    if r.read(&mut size[..1])? == 0 {
        return Ok(None);
    }
    r.read_exact(&mut size[1..])?;
    let n = u32::from_le_bytes(size) as usize;
    ensure!((30..=MAX_TEXT + 2078).contains(&n), "invalid spool record");
    let mut b = vec![0; n];
    r.read_exact(&mut b)?;
    Ok(Some(b))
}
fn reader(mut w: Run) -> Result<BufReader<File>> {
    w.rewind()?;
    Ok(BufReader::new(w.into_inner()?))
}
fn id(b: &[u8]) -> i64 {
    i64::from_le_bytes(b[..8].try_into().unwrap())
}
fn merge(a: Run, b: Run) -> Result<Run> {
    let (mut a, mut b) = (reader(a)?, reader(b)?);
    let mut out = BufWriter::new(tempfile()?);
    let (mut left, mut right) = (read_row(&mut a)?, read_row(&mut b)?);
    while let (Some(x), Some(y)) = (&left, &right) {
        if id(x) == id(y) {
            ensure!(x == y, "conflicting source identity");
            right = read_row(&mut b)?;
        } else if id(x) < id(y) {
            write_row(&mut out, x)?;
            left = read_row(&mut a)?;
        } else {
            write_row(&mut out, y)?;
            right = read_row(&mut b)?;
        }
    }
    for (first, mut input) in [(left, a), (right, b)] {
        if let Some(b) = first {
            write_row(&mut out, &b)?;
            std::io::copy(&mut input, &mut out)?;
        }
    }
    Ok(out)
}

pub struct Snapshot {
    pub(super) scope: Scope,
    pub(super) cutoff: i64,
    pub(super) total: usize,
    pub(super) digest: Vec<u8>,
    data: File,
    offsets: File,
}
impl Snapshot {
    pub fn new(scope: Scope, cutoff: i64, facts: impl IntoIterator<Item = Fact>) -> Result<Self> {
        ensure!(
            !scope.instance.is_empty() && scope.instance.len() <= 256,
            "invalid instance"
        );
        let mut levels: [Option<Run>; 64] = std::array::from_fn(|_| None);
        let mut run = BufWriter::new(tempfile()?);
        let mut last = 0;
        for row in facts {
            ensure!(
                row.message > 0 && row.at >= 0 && row.at < cutoff,
                "invalid source bounds"
            );
            if row.message <= last {
                let mut level = 0;
                while let Some(prev) = levels[level].take() {
                    run = merge(prev, run)?;
                    level += 1;
                    ensure!(level < 64, "too many runs");
                }
                levels[level] = Some(run);
                run = BufWriter::new(tempfile()?);
            }
            last = row.message;
            write_row(&mut run, &encode(&row)?)?;
        }
        for prev in levels.into_iter().flatten() {
            run = merge(prev, run)?;
        }
        let mut input = reader(run)?;
        let mut index = BufWriter::new(tempfile()?);
        let mut hash = Sha256::new();
        hash.update(b"anatase-cohorts-v2");
        hash.update(scope.chat.to_le_bytes());
        hash.update(cutoff.to_le_bytes());
        hash.update((scope.instance.len() as u64).to_le_bytes());
        hash.update(scope.instance.as_bytes());
        let (mut total, mut offset) = (0usize, 0u64);
        while let Some(b) = read_row(&mut input)? {
            index.write_all(&offset.to_le_bytes())?;
            hash.update((b.len() as u32).to_le_bytes());
            hash.update(&b);
            offset += 4 + b.len() as u64;
            total += 1;
        }
        Ok(Self {
            scope,
            cutoff,
            total,
            digest: hash.finalize().to_vec(),
            data: input.into_inner(),
            offsets: index.into_inner()?,
        })
    }

    pub(super) fn rows(
        &self,
        start: usize,
        end: usize,
    ) -> Result<impl Iterator<Item = Result<Fact>> + '_> {
        // Positional reads let concurrent imports use independent cursors.
        let pos = if start < end {
            u64::from_le_bytes(take(&mut Cursor {
                file: &self.offsets,
                pos: 8 * start as u64,
            })?)
        } else {
            0
        };
        let mut input = BufReader::new(Cursor {
            file: &self.data,
            pos,
        });
        Ok(
            (start..end)
                .map(move |_| decode(&read_row(&mut input)?.context("missing source row")?)),
        )
    }
}
struct Cursor<'a> {
    file: &'a File,
    pos: u64,
}
impl Read for Cursor<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(self.file, buf, self.pos)?;
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(self.file, buf, self.pos)?;
        self.pos += n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn external_sort_matches_independent_map() -> Result<()> {
        for seed in 0..24 {
            let input = (0..180).map(|i| {
                let message = 1 + ((i * 37 + seed * 17) % 97);
                Fact {
                    message,
                    at: message,
                    human: (message % 3 != 0).then_some(message % 7),
                    text: (message % 2 == 0).then(|| format!("строка {message}")),
                    vector: None,
                }
            });
            let expected = input
                .clone()
                .map(|r| (r.message, r))
                .collect::<std::collections::BTreeMap<_, _>>();
            let snapshot = Snapshot::new(
                Scope {
                    instance: "fixture".into(),
                    chat: 1,
                },
                100,
                input,
            )?;
            let actual = snapshot
                .rows(0, snapshot.total)?
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(actual, expected.into_values().collect::<Vec<_>>());
        }
        Ok(())
    }
}
