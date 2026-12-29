// Copyright 2026 Matteo Merli <matteo.merli@gmail.com>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A store against a `BTreeMap`, over operations nobody chose (DESIGN.md §12).
//!
//! §12 asks for "random sequences of writes, deletes, range deletes, gets
//! under every comparison, scans forward and reverse, flushes, compactions
//! and reopens, checked against a `BTreeMap`". `tests/memtable.rs` does that
//! for the memtable alone; every test of the whole store writes a sequence
//! somebody thought of.
//!
//! That is the difference this is for. A hand-written sequence tests the
//! cases its author imagined, and the ones that break a store are the ones
//! nobody did — a delete of a key that only exists in a table two levels
//! down, a range deletion whose end lands exactly on a flushed boundary, a
//! reopen between a write and the flush that would have made it a table.
//!
//! The alphabet is deliberately small, so that overwrites and deletions pile
//! up on the same keys and a range deletion covers several of them. The
//! flushes, compactions and reopens are frequent for the same reason: a
//! sequence that never flushes is a memtable test, and `tests/memtable.rs`
//! already is one.
//!
//! The seed is fixed, so a failure is reproducible rather than a story about
//! a run nobody has any more.
//!
//! The second test is the same question over a shape made for one rule:
//! compactions out of L0 that leave tables of L1 where they are (§9).
//! `ROBLE_MODEL_SEEDS` sets how many seeds it runs (40 by default), and
//! `ROBLE_MODEL_SEED` the first of them, to replay the one a failure names.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use roble::sim::{SimEnv, SimFs};
use roble::{Comparison, Disk, Fs, Options, WriteBuf};
use roble_format::batch::Batch;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// A small, reproducible generator: the same seed gives the same run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Sixteen keys, so that writes land on each other and a range covers many.
fn key(n: u64) -> Vec<u8> {
    format!("/oxia/k{:02}", n % 16).into_bytes()
}

async fn load(name: &str) -> (SimEnv, PathBuf) {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let fs: &SimFs = env.sim();
    fs.mkdir_all(&dir).await.expect("mkdir");
    for entry in std::fs::read_dir(&src).expect("read fixture") {
        let entry = entry.expect("entry");
        let bytes = std::fs::read(entry.path()).expect("read file");
        let disk = fs
            .create(&dir.join(entry.file_name()))
            .await
            .expect("create");
        let (result, _) = disk.write(WriteBuf::new(bytes), 0, ()).await;
        result.expect("write");
        disk.sync(()).await.expect("sync");
        disk.close().await.expect("close");
    }
    fs.sync_dir(&dir).await.expect("sync dir");
    (env, dir)
}

async fn forward<F: Fs>(db: &roble::Db<F>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    let mut out = Vec::new();
    while scan.is_valid() {
        out.push((scan.key().to_vec(), scan.value().to_vec()));
        scan.next().await.expect("next");
    }
    out
}

async fn backward<F: Fs>(db: &roble::Db<F>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut scan = db.range(..).expect("scan");
    scan.last().await.expect("last");
    let mut out = Vec::new();
    while scan.is_valid() {
        out.push((scan.key().to_vec(), scan.value().to_vec()));
        scan.prev().await.expect("prev");
    }
    out.reverse();
    out
}

/// What the model says each comparison should answer for `probe`.
fn expected(model: &Model, probe: &[u8], how: Comparison) -> Option<(Vec<u8>, Vec<u8>)> {
    let p = probe.to_vec();
    let pair = |(k, v): (&Vec<u8>, &Vec<u8>)| (k.clone(), v.clone());
    match how {
        Comparison::Equal => model.get(&p).map(|v| (p.clone(), v.clone())),
        Comparison::Floor => model.range(..=p).next_back().map(pair),
        Comparison::Ceiling => model.range(p..).next().map(pair),
        Comparison::Lower => model.range(..p).next_back().map(pair),
        Comparison::Higher => model
            .range((std::ops::Bound::Excluded(p), std::ops::Bound::Unbounded))
            .next()
            .map(pair),
    }
}

/// Every comparison of every key in the alphabet, and of keys either side of
/// it, against the model.
async fn check_gets<F: Fs>(db: &roble::Db<F>, model: &Model, step: usize, seed: u64) {
    for n in 0..16u64 {
        for probe in [key(n), [key(n), vec![b'!']].concat()] {
            for how in [
                Comparison::Equal,
                Comparison::Floor,
                Comparison::Ceiling,
                Comparison::Lower,
                Comparison::Higher,
            ] {
                let found = db
                    .get(&probe, how)
                    .await
                    .expect("get")
                    .map(|f| (f.key, f.value));
                assert_eq!(
                    found,
                    expected(model, &probe, how),
                    "seed {seed} step {step}: {how:?} of {:?}",
                    String::from_utf8_lossy(&probe)
                );
            }
        }
    }
}

#[compio::test]
async fn a_store_answers_what_a_btreemap_would() {
    for seed in [1u64, 7, 99, 20_261_111] {
        let mut rng = Rng(seed);
        let (env, dir) = load("db-simple").await;
        // Compact at the first opportunity and write small tables, so that a
        // sequence this short still moves keys between levels.
        let options = || {
            Options::new()
                .l0_compaction_threshold(1)
                .target_file_size(512)
        };

        let mut db = roble::open_with(&env, &dir, options()).await.expect("open");
        let mut model: Model = forward(&db).await.into_iter().collect();

        for step in 0..60usize {
            let mut batch = Batch::new();
            match rng.below(10) {
                0..=4 => {
                    let k = key(rng.next());
                    let v = format!("v{step}").into_bytes();
                    batch.put(&k, &v).expect("put");
                    model.insert(k, v);
                }
                5..=7 => {
                    let k = key(rng.next());
                    batch.delete(&k).expect("delete");
                    model.remove(&k);
                }
                _ => {
                    // A range, always non-empty and in order.
                    let a = rng.below(16);
                    let b = a + 1 + rng.below(4);
                    let (start, end) = (key(a), key(b));
                    if start < end {
                        batch.delete_range(&start, &end).expect("delete_range");
                        model.retain(|k, _| !(*k >= start && *k < end));
                    }
                }
            }
            db.write_raw(&mut batch, true).await.expect("write");

            // Flush, compact and reopen often enough that the answer comes
            // from a different place each time: the memtable, a fresh table,
            // a compacted one, and a replayed log.
            match rng.below(4) {
                0 => {
                    db.flush().await.expect("flush");
                }
                1 => {
                    db.flush().await.expect("flush");
                    db.compact_once().await.expect("compact_once");
                }
                2 => {
                    drop(db);
                    db = roble::open_with(&env, &dir, options())
                        .await
                        .expect("reopen");
                }
                _ => {}
            }

            let scanned = forward(&db).await;
            let want: Vec<(Vec<u8>, Vec<u8>)> =
                model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert_eq!(
                scanned, want,
                "seed {seed} step {step}: a forward scan disagrees with the model"
            );
            assert_eq!(
                backward(&db).await,
                want,
                "seed {seed} step {step}: a reverse scan disagrees with the forward one"
            );
            check_gets(&db, &model, step, seed).await;
        }

        // And across one more reopen at the end, so that the last state is
        // read back from disk rather than from what is still in memory.
        drop(db);
        let db = roble::open_with(&env, &dir, options())
            .await
            .expect("final reopen");
        let want: Vec<(Vec<u8>, Vec<u8>)> =
            model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(
            forward(&db).await,
            want,
            "seed {seed}: a reopen disagrees with the model"
        );
    }
}

/// A key of one of eight clusters, which lie apart from each other.
fn clustered(cluster: u64, n: u64) -> Vec<u8> {
    format!("c{cluster}/{n:02}").into_bytes()
}

/// A record of the log every write goes to as well, past all the clusters.
fn logged(n: u64) -> Vec<u8> {
    format!("log/{n:06}").into_bytes()
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

/// Each flush here writes to a cluster or two and to the end of a log, so its
/// table reaches over all of L1 and has keys for little of it, and a
/// compaction leaves the rest where it is. The log is trimmed from the front,
/// and range deletions fall anywhere, many of them from one L1 table's bound
/// to another's, where an output has to end at a table that stays.
///
/// An output that overlapped a table of its level would fail the compaction,
/// since the version refuses the edit (`VersionSet::check`). A table left out
/// of a merge it belonged in would change an answer, or break the order of the
/// levels (`Db::check_levels`).
#[compio::test]
async fn compactions_that_leave_tables_in_place_change_no_answer() {
    const SEEDS: u64 = 40;
    let first = env_u64("ROBLE_MODEL_SEED").unwrap_or(1);
    let seeds = env_u64("ROBLE_MODEL_SEEDS").unwrap_or(SEEDS);
    // How many tables were left in place between two outputs, and how many of
    // them have an output before them that ends at a range deletion's
    // sentinel: a run without either would test nothing.
    let (mut left, mut met) = (0, 0);
    for seed in first..first + seeds {
        let mut rng = Rng(seed);
        let env = SimEnv::new();
        let dir = PathBuf::from("/db");
        let target = [200, 600, 2_000][rng.below(3) as usize];
        // An L1 that spills into L2, or one that never does.
        let lbase = [6_000, 1 << 20][rng.below(2) as usize];
        let options = || {
            Options::new()
                .create_if_missing(true)
                .disable_automatic_compactions(true)
                .l0_compaction_threshold(2)
                .target_file_size(target)
                .lbase_max_bytes(lbase)
        };
        let mut db = roble::open_with(&env, &dir, options()).await.expect("open");

        // An old value of every clustered key in L2: a range deletion goes on
        // into an output only over a table below it.
        let mut model = Model::new();
        let mut batch = Batch::new();
        for cluster in 0..8 {
            for n in 0..30 {
                batch.put(&clustered(cluster, n), b"old").expect("put");
                model.insert(clustered(cluster, n), b"old".to_vec());
            }
        }
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        let l1 = db.compact(0, &[table]).await.expect("compact into L1");
        db.compact(1, &l1).await.expect("compact into L2");

        let (mut appended, mut trimmed) = (0, 0);
        for step in 0..30usize {
            let at = format!("seed {seed} step {step}");
            for flush in 0..2 {
                let mut batch = Batch::new();
                for _ in 0..rng.below(3) {
                    let cluster = rng.below(8);
                    for _ in 0..1 + rng.below(12) {
                        let k = clustered(cluster, rng.below(30));
                        if rng.below(6) == 0 {
                            batch.delete(&k).expect("delete");
                            model.remove(&k);
                        } else {
                            let v = format!("{step}.{flush}").repeat(1 + rng.below(9) as usize);
                            batch.put(&k, v.as_bytes()).expect("put");
                            model.insert(k, v.into_bytes());
                        }
                    }
                }
                for _ in 0..rng.below(8) {
                    batch.put(&logged(appended), b"record").expect("put");
                    model.insert(logged(appended), b"record".to_vec());
                    appended += 1;
                }
                let deleted = match rng.below(8) {
                    0 | 1 => {
                        let from = trimmed;
                        trimmed += rng.below(appended - trimmed + 1);
                        Some((logged(from), logged(trimmed)))
                    }
                    2 => Some((
                        clustered(rng.below(8), rng.below(30)),
                        clustered(rng.below(8), rng.below(30)),
                    )),
                    3..=5 => {
                        // From just past one table to where the next starts,
                        // or the one after that.
                        let l1 = db.versions().version.level(1).to_vec();
                        let from = rng.below(l1.len() as u64 + 1) as usize;
                        let to = from + 1 + rng.below(2) as usize;
                        l1.get(from).zip(l1.get(to)).map(|(a, b)| {
                            let past = a.largest_user_key().expect("bound");
                            let start = b.smallest_user_key().expect("bound");
                            ([past, b"\0"].concat(), start.to_vec())
                        })
                    }
                    _ => None,
                };
                if let Some((start, end)) = deleted
                    && start < end
                {
                    batch.delete_range(&start, &end).expect("delete_range");
                    model.retain(|k, _| !(*k >= start && *k < end));
                }
                if batch.count() > 0 {
                    db.write_raw(&mut batch, true).await.expect("write");
                    db.flush().await.expect("flush");
                }
            }

            while let Some(pick) = db.pick() {
                let outputs = db
                    .compact_once()
                    .await
                    .unwrap_or_else(|e| panic!("{at}: {e}"));
                if pick.level == 0 {
                    let l1 = db.versions().version.level(1).to_vec();
                    let is_output = |t: &roble::Table| outputs.contains(&t.file_num);
                    let from = l1.iter().position(is_output).unwrap_or(0);
                    let to = l1.iter().rposition(is_output).unwrap_or(0);
                    left += l1[from..to].iter().filter(|t| !is_output(t)).count();
                    met += l1[from..to]
                        .windows(2)
                        .filter(|p| is_output(&p[0]) && !is_output(&p[1]))
                        .filter(|p| p[0].largest_is_exclusive().expect("bound"))
                        .count();
                }
            }
            if rng.below(6) == 0 {
                drop(db);
                db = roble::open_with(&env, &dir, options())
                    .await
                    .expect("reopen");
            }

            db.check_levels()
                .await
                .unwrap_or_else(|e| panic!("{at}: {e}"));
            let want: Vec<(Vec<u8>, Vec<u8>)> =
                model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert_eq!(forward(&db).await, want, "{at}: a forward scan");
            assert_eq!(backward(&db).await, want, "{at}: a reverse scan");
            for _ in 0..8 {
                let probe = match rng.below(4) {
                    0 => logged(rng.below(appended + 1)),
                    _ => clustered(rng.below(8), rng.below(30)),
                };
                for how in [
                    Comparison::Equal,
                    Comparison::Floor,
                    Comparison::Ceiling,
                    Comparison::Lower,
                    Comparison::Higher,
                ] {
                    let found = db.get(&probe, how).await.expect("get");
                    assert_eq!(
                        found.map(|f| (f.key, f.value)),
                        expected(&model, &probe, how),
                        "{at}: {how:?} of {}",
                        probe.escape_ascii()
                    );
                }
            }
        }
    }
    assert!(
        seeds < SEEDS || (left > 0 && met > 0),
        "{left} tables were left in place, {met} of them met by a range deletion"
    );
}
