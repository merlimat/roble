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

//! How often a read allocates, which is a property and not a measurement.
//!
//! A point lookup through a [`roble::GetBuf`] the caller hands back is meant
//! to allocate a bounded number of times however much data the store holds —
//! not "usually", and not "a bit more each release". That only stays true if
//! something fails when it stops being true: the cost it is guarding against
//! grew for months without anyone noticing, because a benchmark reports a
//! rate and a rate hides an allocation.
//!
//! This file has a global allocator of its own, so it has to be its own test
//! binary. The count is taken as the **difference** across a run of lookups,
//! after a warm-up, so nothing start-up does is charged to it, and on the
//! test's own thread, so nothing another thread does is charged to it either.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::{Path, PathBuf};

use roble::{Comparison, GetBuf};

thread_local! {
    /// How many times this thread has asked for memory, a resize included.
    ///
    /// Per thread, because everything a test measures runs on the test's own
    /// thread: compio polls a future on the thread that blocks on it, and a
    /// store never leaves the thread it was opened on. The rest of the
    /// process allocates on threads of its own — the other tests, the
    /// harness starting them and printing their results, compio's workers
    /// for blocking calls — and a count for the whole process charged the
    /// measured loop with whatever of that a busy machine delayed into it:
    /// 2,000 warm writes "allocated" four times, and all four were the
    /// harness printing the result of the test before. A call that hands
    /// work to one of those workers is still counted here, since what it
    /// hands over is boxed on this thread.
    ///
    /// `const`, and nothing to drop, so reading it from inside the allocator
    /// allocates nothing and cannot fail, on a thread that is ending as well.
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

/// How many times the calling thread has allocated so far.
fn allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

struct Counting;

// SAFETY: every method forwards to `System` with the layout it was given and
// returns what `System` returned, so the allocator contract is `System`'s.
// The counter is the only addition.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.with(|n| n.set(n.get() + 1));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new: usize) -> *mut u8 {
        ALLOCS.with(|n| n.set(n.get() + 1));
        unsafe { System.realloc(ptr, layout, new) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn fixture(name: &str) -> (tempfile::TempDir, PathBuf) {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    let tmp = tempfile::tempdir().expect("temp dir");
    let dst = tmp.path().join(name);
    std::fs::create_dir(&dst).expect("create");
    for entry in std::fs::read_dir(&src).expect("read fixture") {
        let entry = entry.expect("entry");
        std::fs::copy(entry.path(), dst.join(entry.file_name())).expect("copy");
    }
    (tmp, dst)
}

/// A warm `get_into` allocates **nothing at all**.
///
/// The fixture is the database the read probes are asked of: tables that
/// overlap in L0 above one in L6, so a lookup searches more than one of them
/// and a per-table allocation would show up as more than one per lookup.
#[compio::test]
async fn a_warm_point_lookup_allocates_nothing() {
    let (_tmp, dir) = fixture("db-reads");
    let db = roble::open(&roble::DefaultEnv, &dir)
        .await
        .expect("open the database Go wrote");

    // Whatever the fixture's first key is, reached without assuming one.
    let probe = {
        let mut scan = db.range(..).expect("scan");
        scan.seek_ge(b"").await.expect("seek");
        assert!(scan.is_valid(), "the fixture should hold at least one key");
        scan.key().to_vec()
    };

    let mut buf = GetBuf::new();
    // Warm: the buffers reach the sizes this key needs, the tables open, and
    // the blocks enter the cache. None of that is what is being counted.
    for _ in 0..500 {
        assert!(
            db.get_into(&probe, Comparison::Equal, &mut buf)
                .await
                .expect("get_into"),
            "the key a scan handed back should be readable"
        );
    }

    const RUNS: u64 = 2_000;
    let before = allocs();
    for _ in 0..RUNS {
        db.get_into(&probe, Comparison::Equal, &mut buf)
            .await
            .expect("get_into");
    }
    let made = allocs() - before;

    // Zero, not "few". The buffers are the caller's and warm, the tables are
    // open, the blocks are cached, and the block cursor is handed back with
    // them — so there is nothing left for a repeated lookup to ask the
    // allocator for. Anything above zero here is a new allocation on the
    // serving path, and the number says how often.
    assert_eq!(
        made,
        0,
        "{RUNS} warm point lookups allocated {made} times, {:.3} each",
        made as f64 / RUNS as f64
    );
}

/// Every key, the key after it, and keys below and above them all: probes
/// that land on a key, between two, and past either end.
fn probes_around(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut probes = vec![Vec::new(), vec![0xff; 8]];
    for key in keys {
        probes.push(key.clone());
        probes.push([key.as_slice(), b"!"].concat());
    }
    probes
}

/// A warm ordered comparison through a kept `GetBuf` allocates nothing
/// either.
///
/// The four ordered comparisons are a scan positioned once and read, and a
/// scan has far more to build than a point lookup: a source for each level
/// and each memtable, a heap over them, its bounds, the internal key it
/// seeks to, and a block cursor for every table it opens. A `GetBuf` keeps
/// one scan parked between calls and rebuilds it in its own allocations, so
/// once the first few calls have grown every buffer to the size the data
/// needs there is nothing left to ask the allocator for — this is what says
/// so. All four, because a backward seek and a forward one reach their
/// answer through different code, and on keys either side of every stored
/// one and past both ends, so a probe lands on a key, between two, and on
/// nothing.
///
/// A `lower` among these steps back past a range deletion the fixture
/// holds, which seeks a level again to where it has no table; the level let
/// the cursor of the table it had been on go with its iterator, and the next
/// scan built itself a new one: nine allocations a round of these probes,
/// which this test missed while it asked for `floor` and `ceiling` alone.
#[compio::test]
async fn a_warm_ordered_lookup_allocates_nothing() {
    let (_tmp, dir) = fixture("db-reads");
    let db = roble::open(&roble::DefaultEnv, &dir)
        .await
        .expect("open the database Go wrote");

    let mut keys = Vec::new();
    {
        let mut scan = db.range(..).expect("scan");
        scan.first().await.expect("first");
        while scan.is_valid() && keys.len() < 32 {
            keys.push(scan.key().to_vec());
            scan.next().await.expect("next");
        }
    }
    assert!(keys.len() > 1, "the fixture should hold keys to probe");
    let probes = probes_around(&keys);

    let mut buf = GetBuf::new();
    let comparisons = [
        Comparison::Floor,
        Comparison::Ceiling,
        Comparison::Lower,
        Comparison::Higher,
    ];
    // Warm, as the point lookup above is: every buffer grown, every table
    // open, every block cached.
    for _ in 0..20 {
        for probe in &probes {
            for how in comparisons {
                db.get_into(probe, how, &mut buf).await.expect("get_into");
            }
        }
    }

    const ROUNDS: u64 = 20;
    let before = allocs();
    for _ in 0..ROUNDS {
        for probe in &probes {
            for how in comparisons {
                db.get_into(probe, how, &mut buf).await.expect("get_into");
            }
        }
    }
    let made = allocs() - before;
    let lookups = ROUNDS * probes.len() as u64 * comparisons.len() as u64;
    assert_eq!(
        made,
        0,
        "{lookups} warm ordered lookups allocated {made} times, {:.3} each",
        made as f64 / lookups as f64
    );
}

/// An empty store of its own in `dir`, which nothing compacts while it is
/// counted.
async fn store_in(dir: &Path) -> roble::Db {
    roble::open_with(
        &roble::DefaultEnv,
        dir,
        roble::Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open")
}

/// Writes `keys` with `value`, flushes them into a table and compacts it
/// down to `level`.
async fn table_at(db: &roble::Db, keys: &[Vec<u8>], value: &[u8], level: u32) {
    let mut batch = roble_format::batch::Batch::new();
    for key in keys {
        batch.put(key, value).expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let mut tables = vec![db.flush().await.expect("flush").expect("a table")];
    for from in 0..level {
        tables = db.compact(from, &tables).await.expect("compact");
    }
}

/// How many times the four ordered comparisons of every probe allocate
/// over twenty rounds through one kept `GetBuf`, after twenty more to warm
/// it, as `a_warm_ordered_lookup_allocates_nothing` counts them; and how
/// many lookups that was.
async fn warm_ordered_lookups(db: &roble::Db, probes: &[Vec<u8>]) -> (u64, u64) {
    const ROUNDS: u64 = 20;
    let comparisons = [
        Comparison::Floor,
        Comparison::Ceiling,
        Comparison::Lower,
        Comparison::Higher,
    ];
    let mut buf = GetBuf::new();
    for _ in 0..ROUNDS {
        for probe in probes {
            for how in comparisons {
                db.get_into(probe, how, &mut buf).await.expect("get_into");
            }
        }
    }
    let before = allocs();
    for _ in 0..ROUNDS {
        for probe in probes {
            for how in comparisons {
                db.get_into(probe, how, &mut buf).await.expect("get_into");
            }
        }
    }
    (
        allocs() - before,
        ROUNDS * probes.len() as u64 * comparisons.len() as u64,
    )
}

/// A warm ordered lookup that seeks into a table past its last point key
/// allocates nothing.
///
/// A table's bounds reach past its last point key when a range deletion in
/// it ends past that key, so a seek forward to a key between the two lands
/// in the table, and past the separator of every block in it. The table's
/// iterator put a new block cursor in place of the one it was built on, to
/// be on no entry, and dropped the one the scan had kept: the next scan
/// rebuilt out of this one was built on the new cursor and grew its buffers
/// again.
///
/// The table stays in L0, where nothing compacts it and its deletion, which
/// has nothing under it to hide, is not dropped.
#[compio::test]
async fn a_warm_ordered_lookup_past_a_tables_last_point_key_allocates_nothing() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let db = store_in(&tmp.path().join("db")).await;
    let mut keys: Vec<Vec<u8>> = (0..10).map(|i| format!("k{i:02}").into_bytes()).collect();
    let mut batch = roble_format::batch::Batch::new();
    for key in &keys {
        batch.put(key, b"v").expect("put");
    }
    batch.delete_range(b"k10", b"k20").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");
    let levels = db.levels().expect("levels");
    let l0: Vec<(&[u8], &[u8])> = levels[0]
        .tables
        .iter()
        .map(|t| (t.smallest.as_slice(), t.largest.as_slice()))
        .collect();
    assert_eq!(
        l0,
        [(b"k00".as_slice(), b"k20".as_slice())],
        "L0 holds one table, whose deletion takes its bounds past its last point key"
    );

    // The deletion's bounds too, for probes inside it as well as before it.
    keys.extend([b"k10".to_vec(), b"k20".to_vec()]);
    let (made, lookups) = warm_ordered_lookups(&db, &probes_around(&keys)).await;
    assert_eq!(
        made,
        0,
        "{lookups} warm ordered lookups allocated {made} times, {:.3} each",
        made as f64 / lookups as f64
    );
}

/// A warm ordered lookup whose scan opens a table holding nothing but a
/// range deletion allocates nothing.
///
/// Such a table has no data blocks. Its iterator was built on a new block
/// cursor rather than the one the scan's level handed it, because
/// positioning it never reaches the cursor, and a kept one would have
/// stayed on the entry of the table it came from. The level then carried
/// the new cursor on to the next table it opened, and the one it had kept
/// was gone. The store is the one `tests/scan.rs` checks the answers of
/// (`a_level_moving_onto_a_table_of_only_a_range_deletion_offers_nothing_from_the_one_it_left`):
/// L1 starts with the deletion's table, and L2 holds a key under the
/// deletion, so that compacting the deletion into L1 does not drop it.
#[compio::test]
async fn a_warm_ordered_lookup_through_a_table_of_only_a_range_deletion_allocates_nothing() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let db = store_in(&tmp.path().join("db")).await;
    let keys: Vec<Vec<u8>> = (0..10).map(|i| format!("k{i:02}").into_bytes()).collect();
    let mut under = vec![b"a5".to_vec()];
    under.extend(keys.iter().cloned());
    table_at(&db, &under, b"old", 2).await;
    table_at(&db, &keys, b"new", 1).await;
    let mut batch = roble_format::batch::Batch::new();
    batch.delete_range(b"a", b"b").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    let lone = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[lone]).await.expect("compact into L1");
    let levels = db.levels().expect("levels");
    let l1: Vec<(&[u8], &[u8])> = levels[1]
        .tables
        .iter()
        .map(|t| (t.smallest.as_slice(), t.largest.as_slice()))
        .collect();
    assert_eq!(
        l1,
        [
            (b"a".as_slice(), b"b".as_slice()),
            (b"k00".as_slice(), b"k09".as_slice())
        ],
        "L1 starts with the range deletion's table"
    );

    // The deletion's bounds and the key it hides too, for probes inside it
    // and either side of it.
    let mut probed = vec![b"a".to_vec(), b"b".to_vec()];
    probed.extend(under);
    let (made, lookups) = warm_ordered_lookups(&db, &probes_around(&probed)).await;
    assert_eq!(
        made,
        0,
        "{lookups} warm ordered lookups allocated {made} times, {:.3} each",
        made as f64 / lookups as f64
    );
}

/// The `i`th key of the Pebblev2 table in `format/tests/golden`, which holds
/// the first twenty at sequence numbers 300 to 319, the `i`th valued `old-i`
/// (`pebblev2.dump` beside it).
fn pebblev2_key(i: u32) -> Vec<u8> {
    format!("/oxia/default/shard-0001/users/{i:08}").into_bytes()
}

/// A store in `dir` whose one table is that Pebblev2 table, at L6, which
/// nothing compacts while it is counted.
///
/// roble writes only Pebblev4, so a table of an older format has to be one
/// Pebble wrote: the fixture is copied in and named at L6 in a MANIFEST
/// written by hand, as `tests/lsm` writes one, beside an empty log.
async fn store_over_pebblev2(dir: &Path) -> roble::Db {
    use roble_format::files::{MARKER_FORMAT_VERSION, MARKER_MANIFEST, marker_filename};
    use roble_format::key::{self, Kind};
    use roble_format::manifest::{NewTable, VersionEdit};
    use roble_format::record::RecordWriter;

    let sst = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("format/tests/golden/pebblev2.sst"),
    )
    .expect("read the fixture");
    std::fs::create_dir(dir).expect("create");
    std::fs::write(dir.join("000004.sst"), &sst).expect("write the table");
    std::fs::write(dir.join("000002.log"), RecordWriter::recyclable(2).finish())
        .expect("write the log");
    let edit = VersionEdit {
        comparer_name: Some("leveldb.BytewiseComparator".to_string()),
        min_unflushed_log_num: Some(2),
        next_file_num: Some(5),
        last_seq_num: Some(319),
        new_tables: vec![NewTable {
            level: 6,
            file_num: 4,
            size: sst.len() as u64,
            smallest: key::encode(&pebblev2_key(0), 300, Kind::Set),
            largest: key::encode(&pebblev2_key(19), 319, Kind::Set),
            smallest_seq_num: 300,
            largest_seq_num: 319,
            marked_for_compaction: false,
            creation_time: 0,
        }],
        ..Default::default()
    };
    let mut manifest = RecordWriter::legacy();
    manifest
        .write_record(&edit.encode())
        .expect("frame the edit");
    std::fs::write(dir.join("MANIFEST-000001"), manifest.finish()).expect("write the MANIFEST");
    for marker in [
        marker_filename(MARKER_FORMAT_VERSION, 1, "016"),
        marker_filename(MARKER_MANIFEST, 1, "MANIFEST-000001"),
    ] {
        std::fs::write(dir.join(marker), b"").expect("write a marker");
    }
    roble::open_with(
        &roble::DefaultEnv,
        dir,
        roble::Options::new().disable_automatic_compactions(true),
    )
    .await
    .expect("open")
}

/// A warm lookup allocates nothing in a store whose tables are of more than
/// one format.
///
/// The format decides whether a `SET` value carries a prefix byte, so a
/// block cursor kept from a table of one format was replaced, not reused,
/// on a table of another. A store carried over from Pebble holds its tables
/// at the formats they were written at until each is rewritten, and roble
/// writes Pebblev4 alone. Here L6 holds a Pebblev2 table Go Pebble wrote and
/// a Pebblev4 one beside it, and L0 a Pebblev4 table over the first.
/// `Equal` made a new cursor whenever it searched a table of the other
/// format from the last one: 400 times in the 600 lookups counted. A scan
/// made one whenever a level was handed a cursor of the other format: as it
/// moved between its own tables, and, since a rebuilt scan hands its levels
/// the cursors back in reverse order, on every lookup where its two levels'
/// formats differed: 28,720 times in the 4,960 ordered lookups.
///
/// The answers are checked too, after the counted rounds and for all five
/// comparisons: a cursor reading a table as another format reads every value
/// a byte off.
#[compio::test]
async fn a_warm_lookup_across_tables_of_two_formats_allocates_nothing() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let db = store_over_pebblev2(&tmp.path().join("db")).await;
    // Past the old table's keys, so compacted down beside it, not into it.
    let beside: Vec<Vec<u8>> = (20..30).map(pebblev2_key).collect();
    table_at(&db, &beside, b"beside", 6).await;
    // Every other key of the old table, written again over it.
    let over: Vec<Vec<u8>> = (1..20).step_by(2).map(pebblev2_key).collect();
    table_at(&db, &over, b"over", 0).await;
    let levels = db.levels().expect("levels");
    let tables: Vec<Vec<u64>> = levels
        .iter()
        .map(|l| l.tables.iter().map(|t| t.file_num).collect())
        .collect();
    assert!(
        tables[0].len() == 1
            && tables[1..6].iter().all(Vec::is_empty)
            && tables[6].len() == 2
            && tables[6][0] == 4,
        "one table in L0, over the Pebblev2 table and one beside it in L6: {tables:?}"
    );

    let mut model = std::collections::BTreeMap::new();
    for i in 0..20 {
        model.insert(pebblev2_key(i), format!("old-{i}").into_bytes());
    }
    for key in &over {
        model.insert(key.clone(), b"over".to_vec());
    }
    for key in &beside {
        model.insert(key.clone(), b"beside".to_vec());
    }
    let keys: Vec<Vec<u8>> = model.keys().cloned().collect();

    // `Equal` on every key in order, whose first twenty alternate between the
    // old table and the one over it; and the four ordered comparisons, as
    // the tests above count them.
    const ROUNDS: u64 = 20;
    let mut buf = GetBuf::new();
    for _ in 0..ROUNDS {
        for key in &keys {
            db.get_into(key, Comparison::Equal, &mut buf)
                .await
                .expect("get_into");
        }
    }
    let before = allocs();
    for _ in 0..ROUNDS {
        for key in &keys {
            db.get_into(key, Comparison::Equal, &mut buf)
                .await
                .expect("get_into");
        }
    }
    let point = allocs() - before;
    let points = ROUNDS * keys.len() as u64;
    let probes = probes_around(&keys);
    let (ordered, lookups) = warm_ordered_lookups(&db, &probes).await;
    assert_eq!(
        (point, ordered),
        (0, 0),
        "{points} warm point lookups allocated {point} times, {:.3} each, and \
         {lookups} warm ordered lookups {ordered} times, {:.3} each",
        point as f64 / points as f64,
        ordered as f64 / lookups as f64
    );

    use std::ops::Bound::{Excluded, Unbounded};
    for probe in &probes {
        for how in [
            Comparison::Equal,
            Comparison::Floor,
            Comparison::Ceiling,
            Comparison::Lower,
            Comparison::Higher,
        ] {
            let want = match how {
                Comparison::Equal => model.get_key_value(probe),
                Comparison::Floor => model.range(..=probe.clone()).next_back(),
                Comparison::Ceiling => model.range(probe.clone()..).next(),
                Comparison::Lower => model.range(..probe.clone()).next_back(),
                Comparison::Higher => model.range((Excluded(probe.clone()), Unbounded)).next(),
            };
            let found = db.get_into(probe, how, &mut buf).await.expect("get_into");
            assert_eq!(
                found.then(|| (buf.key(), buf.value())),
                want.map(|(k, v)| (k.as_slice(), v.as_slice())),
                "{how:?} of {probe:?}"
            );
        }
    }
}

/// A store holding the fixture, and a snapshot of it whose memtable goes on
/// being written to: the keys the snapshot reads in the fixture's tables and
/// in its own memtable, and the snapshot.
///
/// Its own keys in the memtable are rewritten after it and every other one
/// deleted, and the fixture's keys rewritten and most of them range-deleted,
/// so its lookups have versions and tombstones to pass over that they must
/// not see.
async fn shared_snapshot(dir: &Path) -> (roble::Db, Vec<Vec<u8>>, roble::Snapshot) {
    let db = roble::open_with(
        &roble::DefaultEnv,
        dir,
        // Nothing merged in the background while the reads are counted.
        roble::Options::new().disable_automatic_compactions(true),
    )
    .await
    .expect("open the database Go wrote");

    let mut keys = Vec::new();
    {
        let mut scan = db.range(..).expect("scan");
        scan.first().await.expect("first");
        while scan.is_valid() && keys.len() < 32 {
            keys.push(scan.key().to_vec());
            scan.next().await.expect("next");
        }
    }
    assert!(keys.len() > 2, "the fixture should hold keys to probe");
    let own: Vec<Vec<u8>> = (0..8).map(|i| format!("m{i}").into_bytes()).collect();

    let mut batch = roble_format::batch::Batch::new();
    for key in &own {
        batch.put(key, b"before").expect("put");
    }
    db.write_raw(&mut batch, false).await.expect("write");

    let snap = db.snapshot().expect("snapshot");

    batch.clear();
    for key in keys.iter().chain(&own) {
        batch.put(key, b"after").expect("put");
    }
    for key in own.iter().step_by(2) {
        batch.delete(key).expect("delete");
    }
    batch
        .delete_range(&keys[1], &keys[keys.len() - 1])
        .expect("delete range");
    db.write_raw(&mut batch, false).await.expect("write");

    keys.extend(own);
    (db, keys, snap)
}

/// A warm `get_into` through a snapshot allocates nothing either, under
/// every comparison, whether it finds a key or not.
///
/// A snapshot's read is the store's, at the snapshot's sequence number, so
/// this is the two tests above again with what only a snapshot meets: a
/// memtable written to after it, whose newer versions and tombstones its
/// lookups pass over. Its `get` allocated for that — the key it sought, a
/// copy of every memtable version it stepped over, the list of tables to
/// search and an iterator for each, and a scan for each ordered comparison:
/// some ten allocations for a key it found and three or four for one it did
/// not, twenty to thirty-six for an ordered comparison that found one.
#[compio::test]
async fn a_warm_snapshot_lookup_allocates_nothing() {
    let (_tmp, dir) = fixture("db-reads");
    let (_db, keys, snap) = shared_snapshot(&dir).await;
    let probes = probes_around(&keys);
    let comparisons = [
        Comparison::Equal,
        Comparison::Floor,
        Comparison::Ceiling,
        Comparison::Lower,
        Comparison::Higher,
    ];

    let mut buf = GetBuf::new();
    // Warm, as the lookups above are: every buffer grown, every table open,
    // every block cached.
    for _ in 0..20 {
        for probe in &probes {
            for how in comparisons {
                snap.get_into(probe, how, &mut buf).await.expect("get_into");
            }
        }
    }

    const ROUNDS: u64 = 20;
    let (mut found, mut missed) = ([0u64; 5], [0u64; 5]);
    let before = allocs();
    for _ in 0..ROUNDS {
        for probe in &probes {
            for (i, how) in comparisons.into_iter().enumerate() {
                if snap.get_into(probe, how, &mut buf).await.expect("get_into") {
                    found[i] += 1;
                } else {
                    missed[i] += 1;
                }
            }
        }
    }
    let made = allocs() - before;
    let lookups = ROUNDS * probes.len() as u64 * comparisons.len() as u64;
    assert_eq!(
        made,
        0,
        "{lookups} warm lookups through a snapshot allocated {made} times, {:.3} each",
        made as f64 / lookups as f64
    );
    assert!(
        found.iter().chain(&missed).all(|&n| n > 0),
        "each of {comparisons:?} should have found a key and missed one: found {found:?}, \
         missed {missed:?}"
    );
}

/// A warm write into a memtable with room allocates **nothing** either, with
/// the WAL off and nothing recording — Oxia's configuration.
///
/// Its bytes go into the memtable's arena, which past its first megabyte has
/// the whole budget (`crate::memtable`), and everything else a write does is
/// bookkeeping: whether there is room, whether L0 is too deep to accept more,
/// what the metrics would count. None of that has anything to keep, and two
/// pieces of it allocated every time — L0's depth was counted by building
/// and sorting a list of its tables, and the batch was read a second time
/// into a list for counters nothing was recording. The fixture's L0 holds
/// tables, so the first would show here.
#[compio::test]
async fn a_warm_write_allocates_nothing() {
    let (_tmp, dir) = fixture("db-reads");
    let db = roble::open_with(
        &roble::DefaultEnv,
        &dir,
        // Compactions left on, which is what makes a write look at L0's
        // depth at all; nothing here spawns one, and L0 is far from the line.
        roble::Options::new()
            .wal(roble::Wal::Off)
            .memtable_size(4 << 20),
    )
    .await
    .expect("open the database Go wrote");
    assert!(
        !db.versions().version.level(0).is_empty(),
        "the fixture should hold tables in L0, for a write to count their depth"
    );

    const RUNS: usize = 2_000;
    let keys: Vec<Vec<u8>> = (0..1_000 + RUNS)
        .map(|i| format!("w{i:06}").into_bytes())
        .collect();
    let value = [b'v'; 100];
    let mut batch = roble_format::batch::Batch::new();

    // Warm: past the megabyte at which the arena takes its budget, and the
    // batch's buffer at its size.
    for _ in 0..12 {
        for key in &keys[..1_000] {
            batch.clear();
            batch.put(key, &value).expect("put");
            db.write_raw(&mut batch, false).await.expect("write");
        }
    }

    let before = allocs();
    for key in &keys[1_000..] {
        batch.clear();
        batch.put(key, &value).expect("put");
        db.write_raw(&mut batch, false).await.expect("write");
    }
    let made = allocs() - before;
    assert_eq!(
        made,
        0,
        "{RUNS} warm writes allocated {made} times, {:.3} each",
        made as f64 / RUNS as f64
    );
}
