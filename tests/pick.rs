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

//! Choosing what to compact.
//!
//! The picker is the one component whose whole job is to make the same
//! decision twice, so most of what follows is about *which* level it chose
//! and why, rather than about what the compaction then did. The last test is
//! the one that matters in practice: a store that keeps flushing has to
//! settle rather than pile up, once something compacts what the picker
//! names.
//!
//! Every store here is opened with automatic compactions off. The picker's
//! answer is a statement about a version, and these tests build their
//! versions by flushing: a flush that ran the compaction it chose would
//! have changed the version before the assertion could read it. What runs
//! the picker is `tests/schedule.rs`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use roble::sim::{SimEnv, SimFs};
use roble::{Comparison, Disk, Fs, Options, WriteBuf};
use roble_format::batch::Batch;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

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

async fn contents<F: Fs>(db: &roble::Db<F>) -> Model {
    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    let mut out = Model::new();
    while scan.is_valid() {
        out.insert(scan.key().to_vec(), scan.value().to_vec());
        scan.next().await.expect("next");
    }
    out
}

/// Writes `count` keys from `at` and flushes, giving one L0 table.
/// How deep L0 is, which is what `l0_compaction_threshold` is counted in.
fn l0_depth<F: Fs>(db: &roble::Db<F>) -> u64 {
    db.versions().version.l0_sublevels().expect("the sublevels") as u64
}

/// Writes `count` keys from `at` under `prefix` and flushes them, and says
/// which table that wrote.
///
/// Whether two calls share a key range is what decides whether their tables
/// stack: L0 is measured in the layers its tables form, so two flushes of
/// the same range are two layers and two flushes of different ranges are one
/// (§9, `Version::l0_sublevels`).
async fn flush_keys<F: Fs>(db: &roble::Db<F>, prefix: &str, at: usize, count: usize) -> u64 {
    let mut batch = Batch::new();
    for i in at..at + count {
        batch
            .put(format!("{prefix}{i:04}").as_bytes(), b"value")
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table")
}

#[compio::test]
async fn a_level_inside_its_allowance_is_left_alone() {
    let (env, dir) = load("db-twin-a").await;
    // The fixture arrives with one table in L0, so three more reach four.
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(4),
    )
    .await
    .expect("open");
    assert_eq!(db.versions().version.level(0).len(), 1);

    assert_eq!(db.pick(), None, "one layer in L0 is not worth compacting");
    // The same key range every time, so each flush lands a layer above the
    // last: four flushes of four different ranges would be one layer and
    // nothing to compact.
    for _ in 0..2 {
        flush_keys(&db, "a", 0, 4).await;
        assert_eq!(
            db.pick(),
            None,
            "{} layers in L0 is still inside the allowance",
            l0_depth(&db)
        );
    }

    flush_keys(&db, "a", 0, 4).await;
    let pick = db.pick().expect("four layers in L0 is past the allowance");
    assert_eq!(pick.level, 0);
    assert_eq!(pick.held, 4);
    assert_eq!(pick.allowance, 4);
    assert_eq!(pick.score(), 1.0);
}

#[compio::test]
async fn l0_is_picked_whole() {
    // L0's tables overlap, so compacting one means pulling in every one that
    // meets it, and in L0 that usually spreads to the lot.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2),
    )
    .await
    .expect("open");

    // Overlapping each other, so they stack; the fixture's own table is
    // somewhere else entirely and shares the bottom layer with the first.
    flush_keys(&db, "b", 0, 4).await;
    flush_keys(&db, "b", 2, 4).await;

    let mut in_l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    in_l0.sort();
    let mut picked = db.pick().expect("a pick").tables;
    picked.sort();
    assert_eq!(picked, in_l0, "the pick should be all of L0");
}

#[compio::test]
async fn the_worst_level_is_the_one_picked() {
    // Two levels past their allowances. The one further past is the one that
    // costs the most to leave alone.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2)
            .lbase_max_bytes(64),
    )
    .await
    .expect("open");

    // Put something in L1 first, far past a 64-byte allowance.
    flush_keys(&db, "c", 0, 40).await;
    let l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    db.compact(0, &l0).await.expect("compact");
    let l1_bytes: u64 = db.versions().version.level(1).iter().map(|t| t.size).sum();
    assert!(l1_bytes > 64, "L1 should be past its allowance");

    // And L0 barely past its own.
    flush_keys(&db, "d", 0, 1).await;
    flush_keys(&db, "d", 1, 1).await;
    assert_eq!(db.versions().version.level(0).len(), 2);

    let pick = db.pick().expect("a pick");
    assert_eq!(
        pick.level,
        1,
        "L1 at {}/{} is further past than L0 at {}/{}",
        l1_bytes,
        64,
        db.versions().version.level(0).len(),
        2
    );
    assert!(pick.score() > 2.0 / 2.0);
}

#[compio::test]
async fn a_tie_goes_to_the_level_nearest_l0() {
    // Both exactly at their allowance. L0 wins, because a table being in L0
    // costs every read and a table in L1 only the reads that get that far.
    let (env, dir) = load("db-twin-a").await;
    let l0_tables;
    let l1_bytes;

    {
        let db = roble::open_with(
            &env,
            &dir,
            Options::new()
                .disable_automatic_compactions(true)
                .l0_compaction_threshold(1)
                .lbase_max_bytes(1),
        )
        .await
        .expect("open");

        flush_keys(&db, "e", 0, 4).await;
        let l0: Vec<u64> = db
            .versions()
            .version
            .level(0)
            .iter()
            .map(|t| t.file_num)
            .collect();
        db.compact(0, &l0).await.expect("compact");
        // The same range twice, so L0 is two layers deep rather than two
        // tables wide: its allowance is counted in layers.
        flush_keys(&db, "f", 0, 4).await;
        flush_keys(&db, "f", 0, 4).await;

        l0_tables = l0_depth(&db);
        l1_bytes = db.versions().version.level(1).iter().map(|t| t.size).sum();
    }

    // Allowances set to exactly what each level holds, so both score one and
    // only the tie rule can decide between them.
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(l0_tables)
            .lbase_max_bytes(l1_bytes),
    )
    .await
    .expect("reopen");
    let pick = db.pick().expect("a pick");
    assert_eq!(
        pick.score(),
        1.0,
        "L{} should be exactly at one",
        pick.level
    );
    assert_eq!(
        pick.level, 0,
        "L0 at {l0_tables}/{l0_tables} ties L1 at {l1_bytes}/{l1_bytes}, and L0 wins"
    );
}

#[compio::test]
async fn a_level_below_l0_is_picked_one_table_at_a_time() {
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(1)
            .lbase_max_bytes(1),
    )
    .await
    .expect("open");

    // Two tables in L1, which do not overlap, so they stay two.
    for (prefix, at) in [("g", 0), ("h", 0)] {
        flush_keys(&db, prefix, at, 6).await;
        let l0: Vec<u64> = db
            .versions()
            .version
            .level(0)
            .iter()
            .map(|t| t.file_num)
            .collect();
        db.compact(0, &l0).await.expect("compact");
    }
    let in_l1: Vec<(u64, u64)> = db
        .versions()
        .version
        .level(1)
        .iter()
        .map(|t| (t.file_num, t.size))
        .collect();
    assert_eq!(in_l1.len(), 2, "L1 should hold two tables: {in_l1:?}");

    // L0 is empty now, so L1 is the only level past its allowance.
    assert!(db.versions().version.level(0).is_empty());
    let pick = db.pick().expect("a pick");
    assert_eq!(pick.level, 1);
    assert_eq!(pick.tables.len(), 1, "one table at a time below L0");

    // L2 is empty, so neither takes anything below along with it, and the
    // two are a tie that goes to the older.
    assert!(db.versions().version.level(2).is_empty());
    let oldest = in_l1.iter().map(|(n, _)| *n).min();
    assert_eq!(
        Some(pick.tables[0]),
        oldest,
        "with nothing below either, the lower file number goes first: {in_l1:?}"
    );
}

/// A store with nothing in it, which compacts only when told to, and stores
/// values as they are so a table's size is what its keys and values make it.
async fn empty() -> (SimEnv, roble::Db<SimFs>) {
    let env = SimEnv::new();
    let db = reopened(&env).await;
    (env, db)
}

/// The store of [`empty`], opened again.
async fn reopened(env: &SimEnv) -> roble::Db<SimFs> {
    roble::open_with(
        env,
        Path::new("/db"),
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .lbase_max_bytes(1)
            .compression(roble::Codec::None),
    )
    .await
    .expect("open")
}

/// Writes `count` keys under `prefix`, with values of 200 bytes, and
/// compacts the table they flush to down into `level`. Says which table it
/// ended up as.
///
/// Nothing is joined on the way down as long as no level it passes through
/// already holds a table over the same range, which the callers see to by
/// laying the deeper level first and giving each table of a level its own
/// prefix.
async fn table_in<F: Fs>(db: &roble::Db<F>, level: u32, prefix: &str, count: usize) -> u64 {
    let value = [b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..count {
        batch
            .put(format!("{prefix}{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let mut tables = vec![db.flush().await.expect("flush").expect("a table")];
    for from in 0..level {
        tables = db.compact(from, &tables).await.expect("compact");
    }
    assert_eq!(tables.len(), 1, "{prefix} should stay one table");
    tables[0]
}

/// Each table of `level` with its size and the bytes of the level below
/// that meet its range, bounds inclusive at both ends as a compaction joins
/// them.
fn with_overlap<F: Fs>(db: &roble::Db<F>, level: u32) -> Vec<(u64, u64, u64)> {
    let versions = db.versions();
    let below = versions.version.level(level + 1);
    versions
        .version
        .level(level)
        .iter()
        .map(|t| {
            let (lo, hi) = (
                t.smallest_user_key().expect("bound"),
                t.largest_user_key().expect("bound"),
            );
            let over = below
                .iter()
                .filter(|b| {
                    b.smallest_user_key().expect("bound") <= hi
                        && b.largest_user_key().expect("bound") >= lo
                })
                .map(|b| b.size)
                .sum();
            (t.file_num, t.size, over)
        })
        .collect()
}

#[compio::test]
async fn the_table_taking_the_least_below_for_its_size_is_picked() {
    // What a merge out of a level writes is the table plus every byte of
    // the level below it meets, so the pick that moves a byte down for the
    // least written is the one whose overlap is the smallest share of its
    // size. Three tables in L1 tell that apart from the two rules it could
    // be confused with: the largest table, which moves the most at once,
    // and the one meeting the fewest bytes below, whatever its size.
    let (_env, db) = empty().await;

    // L2 first, so L1 can be laid over it.
    table_in(&db, 2, "p", 30).await;
    table_in(&db, 2, "q", 100).await;
    table_in(&db, 2, "r", 5).await;

    // Over half its size below.
    let share = table_in(&db, 1, "p", 60).await;
    // The largest, and about its size below.
    let largest = table_in(&db, 1, "q", 100).await;
    // The fewest bytes below, but more than twice its size.
    let fewest = table_in(&db, 1, "r", 2).await;

    let l1 = with_overlap(&db, 1);
    let by = |n: u64| *l1.iter().find(|t| t.0 == n).expect("in L1");
    let (s, l, f) = (by(share), by(largest), by(fewest));
    assert!(
        l.1 > s.1 && l.1 > f.1,
        "the second should be the largest: {l1:?}"
    );
    assert!(
        f.2 < s.2 && f.2 < l.2,
        "the third should take the fewest bytes below: {l1:?}"
    );

    let pick = db.pick().expect("a pick");
    assert_eq!(pick.level, 1);
    assert_eq!(
        pick.tables,
        vec![share],
        "the smallest share below is the first table's: {l1:?}"
    );
}

#[compio::test]
async fn of_tables_taking_the_same_share_below_the_largest_goes_first() {
    // Neither table meets anything in L2, so each moves for its own bytes
    // alone. The largest takes the level furthest down in one compaction,
    // though the other one has the lower file number.
    let (_env, db) = empty().await;

    let smaller = table_in(&db, 1, "s", 10).await;
    let largest = table_in(&db, 1, "t", 20).await;
    assert!(smaller < largest, "the smaller one should be the older");

    let l1 = with_overlap(&db, 1);
    assert_eq!(l1.len(), 2);
    assert_eq!((l1[0].0, l1[0].2), (smaller, 0), "nothing below: {l1:?}");
    assert_eq!((l1[1].0, l1[1].2), (largest, 0), "nothing below: {l1:?}");
    assert!(l1[0].1 < l1[1].1, "and one is larger: {l1:?}");

    assert_eq!(db.pick().expect("a pick").tables, vec![largest]);
}

#[compio::test]
async fn tables_of_one_size_taking_the_same_share_below_go_by_file_number() {
    // Two tables built alike over two ranges laid out alike take exactly the
    // same share and are of one size, and the lower file number wins — not
    // the first in key order, which here is the other one.
    let (_env, db) = empty().await;

    table_in(&db, 2, "s", 10).await;
    table_in(&db, 2, "t", 10).await;
    let older = table_in(&db, 1, "t", 20).await;
    let newer = table_in(&db, 1, "s", 20).await;

    let l1 = with_overlap(&db, 1);
    assert_eq!(l1.len(), 2);
    assert_eq!(l1[0].0, newer, "the newer table is first in key order");
    assert_eq!(
        (l1[0].1, l1[0].2),
        (l1[1].1, l1[1].2),
        "the two should be the same size over the same bytes below: {l1:?}"
    );
    assert!(l1[0].2 > 0, "and take something along, or the tie is zero");

    assert_eq!(db.pick().expect("a pick").tables, vec![older]);
}

/// A store like [`empty`]'s whose L1 holds three tables of 20 keys, `q`, `r`
/// and `s`. The last compaction out of L0 took two tables, one with 10 keys
/// for `q` and a newer one with 10 for `s`. It wrote those two of L1 again,
/// and left `r` where it was.
///
/// L2 holds 10 keys under `q`, none under `r` and `below_s` under `s`.
async fn two_of_three_written_again(below_s: usize) -> (SimEnv, roble::Db<SimFs>) {
    let (env, db) = empty().await;
    table_in(&db, 2, "q", 10).await;
    table_in(&db, 2, "s", below_s).await;
    for prefix in ["q", "r", "s"] {
        table_in(&db, 1, prefix, 20).await;
    }
    let left = db.versions().version.level(1)[1].file_num;

    let l0 = [
        table_in(&db, 0, "q", 10).await,
        table_in(&db, 0, "s", 10).await,
    ];
    let outputs = db.compact(0, &l0).await.expect("compact");

    let l1: Vec<u64> = with_overlap(&db, 1).iter().map(|t| t.0).collect();
    assert_eq!(outputs.len(), 2, "an output on each side of `r`");
    assert_eq!(l1, [outputs[0], left, outputs[1]], "and `r` where it was");
    (env, db)
}

/// Compacts L1 away one pick at a time, and says which prefix went when.
async fn out_of_l1<F: Fs>(db: &roble::Db<F>) -> String {
    let mut order = String::new();
    while !db.versions().version.level(1).is_empty() {
        let pick = db.pick().expect("a pick");
        assert_eq!((pick.level, pick.tables.len()), (1, 1));
        {
            let versions = db.versions();
            let mut l1 = versions.version.level(1).iter();
            let picked = l1.find(|t| t.file_num == pick.tables[0]).expect("in L1");
            order.push(picked.smallest_user_key().expect("bound")[0] as char);
        }
        db.compact_once().await.expect("compact");
    }
    order
}

#[compio::test]
async fn a_table_of_l1_that_costs_more_to_keep_than_to_move_goes_first() {
    // The last compaction out of L0 read not quite two bytes of L1 for each
    // of L0's. That is what a byte of `q` or `s` costs where it is, and `r`
    // costs nothing. To move, `q` takes half its size of L2 along and `s` its
    // whole size, so both go before `r`, though that meets nothing below.
    // Moving `q` down is no compaction out of L0, and `s` is still weighed by
    // the last one that was.
    let (_env, db) = two_of_three_written_again(20).await;
    assert_eq!(out_of_l1(&db).await, "qsr");

    // Over three times its size of L2, `s` costs less to keep than to move,
    // and the smallest share below decides between it and `r`.
    let (_env, db) = two_of_three_written_again(70).await;
    assert_eq!(out_of_l1(&db).await, "qrs");
}

#[compio::test]
async fn small_tables_written_as_one_say_nothing_of_what_keeping_a_table_costs() {
    // As `two_of_three_written_again` has it, with twelve small tables in the
    // place of `r`. The compaction out of L0 has nothing for them, and writes
    // the ten between the first and the last again as one. The next one will
    // not, so their bytes do not count into what keeping `s` costs, which
    // stays under the three times its size it meets in L2.
    let (_env, db) = empty().await;
    table_in(&db, 2, "q", 10).await;
    table_in(&db, 2, "s", 70).await;
    table_in(&db, 1, "q", 20).await;
    for i in 0..12 {
        table_in(&db, 1, &format!("r{}", (b'a' + i) as char), 5).await;
    }
    table_in(&db, 1, "s", 20).await;
    let l0 = [
        table_in(&db, 0, "q", 10).await,
        table_in(&db, 0, "s", 10).await,
    ];
    let outputs = db.compact(0, &l0).await.expect("compact");
    assert_eq!(outputs.len(), 3, "`q`, ten of the small ones and `s`");

    assert_eq!(out_of_l1(&db).await, "qrrrs");
}

#[compio::test]
async fn a_store_just_opened_goes_by_the_share_below_until_l0_is_compacted() {
    // What the last compaction out of L0 read is not on the disk. Without it
    // no table costs anything to keep, and the first one to run after the
    // open says again what does.
    let (env, db) = two_of_three_written_again(20).await;
    drop(db);
    let db = reopened(&env).await;
    let l1 = with_overlap(&db, 1);
    assert_eq!(db.pick().expect("a pick").tables, [l1[1].0], "`r`: {l1:?}");

    let written_again = table_in(&db, 1, "q", 10).await;
    let l1 = with_overlap(&db, 1);
    assert_eq!(db.pick().expect("a pick").tables, [written_again], "{l1:?}");
}

#[compio::test]
async fn under_overwrites_of_any_key_l1_keeps_what_costs_nothing_there() {
    // A store that writes a log of its writes under keys of their own, as
    // Oxia does its notifications. Every compaction out of L0 has keys for
    // all of L1's records and none for the log it already holds. Once L2
    // has records from all over the key range, those of L1 meet some below
    // and the log meets nothing. By that alone the log goes down, and L1,
    // which has room for all the records, fills up with them.
    let env = SimEnv::new();
    let db = roble::open_with(
        &env,
        Path::new("/db"),
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2)
            .lbase_max_bytes(128 << 10)
            .target_file_size(2 << 10)
            .compression(roble::Codec::None),
    )
    .await
    .expect("open");
    // What L1 holds of each, added up over the last 100 flushes: a single
    // compaction moves a good part of it.
    let (mut records, mut log) = (0, 0);
    for flush in 0..500 {
        let mut batch = Batch::new();
        for i in flush * 32..(flush + 1) * 32 {
            // Each of 2,048 keys once before any of them again, far apart.
            let key = format!("k{:04}", i * 789 % 2048);
            batch.put(key.as_bytes(), &[b'v'; 30]).expect("put");
        }
        batch
            .put(format!("log{flush:04}").as_bytes(), &[b'l'; 750])
            .expect("put");
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
        while db.pick().is_some() {
            db.compact_once().await.expect("compact");
        }
        if flush >= 400 {
            for t in db.versions().version.level(1) {
                if t.smallest_user_key().expect("bound")[0] == b'k' {
                    records += t.size;
                } else {
                    log += t.size;
                }
            }
        }
    }
    assert!(
        records < log,
        "L1 held {} bytes of records and {} of the log",
        records / 100,
        log / 100
    );
}

#[compio::test]
async fn the_last_level_is_never_picked() {
    // There is nowhere below it, so saying it is past its allowance would be
    // saying something nothing can act on.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(1)
            .lbase_max_bytes(1)
            // Uncompressed: the sizes this test needs are of values of one
            // repeated byte, which compressed would be a fraction of them.
            .compression(roble::Codec::None),
    )
    .await
    .expect("open");

    // Enough bytes that the last level really is past its allowance, which
    // with an `lbase` of one is a hundred thousand: a handful of keys would
    // sit inside it and the test would pass whatever the rule said.
    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..700 {
        batch
            .put(format!("i{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");

    // Push it all the way down.
    for level in 0..6 {
        let tables: Vec<u64> = db
            .versions()
            .version
            .level(level)
            .iter()
            .map(|t| t.file_num)
            .collect();
        if tables.is_empty() {
            continue;
        }
        db.compact(level, &tables).await.expect("compact");
    }
    let last: u64 = db.versions().version.level(6).iter().map(|t| t.size).sum();
    assert!(
        last > 100_000,
        "the last level holds {last} bytes against an allowance of 100000, so it is \
         not past it and this test would pass either way"
    );
    assert_eq!(
        db.pick(),
        None,
        "the last level has nowhere to go, however far past its allowance"
    );
}

#[compio::test]
async fn the_allowance_grows_with_depth() {
    // Each level may hold ten times what the one above it may. A level that
    // would be past a flat allowance has to be left alone when the rule is
    // the right one.
    let (env, dir) = load("db-twin-a").await;
    let in_l2;

    {
        let db = roble::open_with(
            &env,
            &dir,
            Options::new()
                .disable_automatic_compactions(true)
                .l0_compaction_threshold(1)
                .lbase_max_bytes(1),
        )
        .await
        .expect("open");
        flush_keys(&db, "m", 0, 40).await;
        let l0: Vec<u64> = db
            .versions()
            .version
            .level(0)
            .iter()
            .map(|t| t.file_num)
            .collect();
        let l1 = db.compact(0, &l0).await.expect("compact");
        db.compact(1, &l1).await.expect("compact");
        in_l2 = db
            .versions()
            .version
            .level(2)
            .iter()
            .map(|t| t.size)
            .sum::<u64>();
        assert!(in_l2 > 2, "L2 should hold something: {in_l2}");
    }

    // An allowance L2 is comfortably inside — but only because it grows:
    // flat, L2 would be at twice its allowance and picked at once.
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(1000)
            .lbase_max_bytes(in_l2 / 2),
    )
    .await
    .expect("reopen");
    assert!(
        db.versions().version.level(0).len() < 1000 && db.versions().version.level(1).is_empty(),
        "only L2 should be in the running"
    );
    assert_eq!(
        db.pick(),
        None,
        "L2 holds {in_l2} against an allowance of {} and should be left alone",
        (in_l2 / 2) * 10
    );
}

#[compio::test]
async fn the_same_version_always_picks_the_same_thing() {
    // §9: a picker that read a clock or drew a random number would stop a
    // seeded run replaying. Asking twice is the cheapest way to say so.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2)
            .lbase_max_bytes(64),
    )
    .await
    .expect("open");
    flush_keys(&db, "j", 0, 8).await;
    flush_keys(&db, "j", 4, 8).await;

    let first = db.pick().expect("a pick");
    for _ in 0..8 {
        assert_eq!(
            db.pick().as_ref(),
            Some(&first),
            "the pick moved on its own"
        );
    }
}

#[compio::test]
async fn compacting_until_it_settles_changes_no_answer() {
    // What the picker is for. Flush repeatedly with allowances small enough
    // to be crossed, compact whatever it names, and the database has to end
    // up inside every allowance with exactly the keys it started with.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(3)
            .lbase_max_bytes(256),
    )
    .await
    .expect("open");

    let mut model = contents(&db).await;
    let mut deepest = 0;
    for round in 0..12 {
        let mut batch = Batch::new();
        for i in 0..6 {
            let key = format!("k{:04}", (round * 3 + i) % 20);
            let value = format!("round-{round}");
            batch.put(key.as_bytes(), value.as_bytes()).expect("put");
            model.insert(key.into_bytes(), value.into_bytes());
        }
        if round % 4 == 3 {
            let key = format!("k{:04}", round);
            batch.delete(key.as_bytes()).expect("delete");
            model.remove(key.as_bytes());
        }
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");

        let mut ran = 0;
        while let Some(pick) = db.pick() {
            deepest = deepest.max(pick.level);
            db.compact_once().await.expect("compact_once");
            ran += 1;
            assert!(ran < 50, "the picker never settled");
        }
        assert_eq!(db.pick(), None, "it should be inside every allowance now");
        assert_eq!(
            contents(&db).await,
            model,
            "compacting to a settled state changed an answer in round {round}"
        );
    }

    // It really did compact, and not only out of L0: a loop that never
    // picked a level below it would leave `compact_once`'s choice of level
    // untested.
    let below_l0: usize = (1..7).map(|l| db.versions().version.level(l).len()).sum();
    assert!(below_l0 > 0, "nothing ever got out of L0");
    assert!(
        deepest > 0,
        "every pick was L0, so nothing here says which level a pick compacts"
    );

    env.sim().crash();
    let db = roble::open_with(&env, &dir, Options::default())
        .await
        .expect("reopen");
    assert_eq!(
        contents(&db).await,
        model,
        "and it should read back the same"
    );
    assert_eq!(
        db.get(b"k0005", Comparison::Equal)
            .await
            .expect("get")
            .map(|f| f.value),
        model.get(b"k0005".as_slice()).cloned(),
    );
}

#[compio::test]
async fn l0_at_the_stop_writes_line_is_picked_over_anything_else() {
    // The mirror of `the_worst_level_is_the_one_picked`, and the one place
    // the score is not what decides. Past the line a write waits at, no
    // other level's merge would let that write through, however much further
    // past its own allowance it is (§9).
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2)
            .l0_stop_writes_threshold(2)
            .lbase_max_bytes(64),
    )
    .await
    .expect("open");

    // L1 far past a 64-byte allowance, exactly as that test sets it up.
    flush_keys(&db, "c", 0, 40).await;
    let l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    db.compact(0, &l0).await.expect("compact");
    let l1_bytes: u64 = db.versions().version.level(1).iter().map(|t| t.size).sum();
    assert!(l1_bytes > 64, "L1 should be past its allowance");

    // And L0 at the line, which is where it stops being a question of score.
    // The same key twice, so the two tables stack into the two layers the
    // line is counted in.
    flush_keys(&db, "d", 0, 1).await;
    flush_keys(&db, "d", 0, 1).await;
    assert_eq!(l0_depth(&db), 2);

    let pick = db.pick().expect("a pick");
    assert_eq!(
        pick.level, 0,
        "L0 is at the line a write waits at, so it is picked over L1 at {l1_bytes}/64"
    );
    assert_eq!(
        pick.tables.len(),
        2,
        "and the whole of L0 goes into it, as it always does"
    );
}

#[compio::test]
async fn l0_tables_that_do_not_overlap_are_left_alone_however_many() {
    // The whole of what counting layers is for. Ten tables flushed from ten
    // different key ranges are one layer and one seek, and merging them
    // would be work that buys a read nothing — where counting tables would
    // have called it a backlog of ten against an allowance of two.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(2),
    )
    .await
    .expect("open");

    for round in 0..10 {
        flush_keys(&db, "z", round * 10, 4).await;
    }

    assert_eq!(
        db.versions().version.level(0).len(),
        11,
        "the fixture's table and ten more"
    );
    assert_eq!(l0_depth(&db), 1, "and every one of them in the one layer");
    assert_eq!(
        db.pick(),
        None,
        "so there is nothing in L0 worth compacting"
    );
    assert_eq!(
        db.compaction_debt(),
        0,
        "and nothing owed for it either: debt is weighed against the same allowance"
    );
}

#[compio::test]
async fn l0s_debt_is_charged_by_the_layer_and_not_by_the_table() {
    // Two layers against an allowance of one is one layer's worth of bytes
    // — half of what L0 holds here, not a quarter of it. Charging by the
    // table would say a quarter, because the layers are two tables each.
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .disable_automatic_compactions(true)
            .l0_compaction_threshold(1),
    )
    .await
    .expect("open");

    // Four tables in two layers: two ranges, each flushed twice.
    flush_keys(&db, "g", 0, 4).await;
    flush_keys(&db, "g", 0, 4).await;
    flush_keys(&db, "h", 0, 4).await;
    flush_keys(&db, "h", 0, 4).await;

    let (tables, bytes) = {
        let versions = db.versions();
        let l0 = versions.version.level(0);
        (l0.len(), l0.iter().map(|t| t.size).sum::<u64>())
    };
    assert_eq!(tables, 5, "the fixture's table and four more");
    assert_eq!(l0_depth(&db), 2, "in two layers");

    assert_eq!(
        db.compaction_debt(),
        bytes / 2,
        "one layer over the allowance, charged at what a layer of {bytes} bytes across \
         two weighs"
    );
}
