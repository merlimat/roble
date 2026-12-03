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

//! Scanning, judged against Pebble's iterator.
//!
//! `harness/read-probes` walks the same database end to end in both
//! directions, bounded and unbounded, and then — the part a seek corpus
//! cannot reach — seeks and *steps*: three forward, three back, and a turn
//! that goes one step forward and one back again. A merging iterator's real
//! failure is a seek that lands correctly and then cannot be stepped away
//! from, or a direction change that loses its place.
//!
//! This reproduces that file from roble's own scan and compares the whole
//! text.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::path::{Path, PathBuf};

use roble::sim::{SimEnv, SimFs};
use roble::{Caches, Comparison, Disk, Fs, GetBuf, Options, Scan, WriteBuf};
use roble_format::batch::Batch;
use roble_format::sst::WriterOptions;

mod common;
use common::land_during;
mod datadriven;
use datadriven::cases;
mod lsm;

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
        disk.close().await.expect("close");
    }
    (env, dir)
}

fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd-length hex {s:?}");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A small, reproducible generator: the same seed gives the same walk.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

/// The keys the many-source walk below writes.
fn probe_key(n: u64) -> Vec<u8> {
    format!("s{n:04}").into_bytes()
}

/// Everything a scan returns, which is also the model's starting point.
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

/// One source's worth of writes, into `batch` and into the model alike.
///
/// An eighth of the keyspace of its own, so that the extreme key sits in a
/// different source at nearly every step and the heap's top keeps moving; and
/// then the keys *every* source writes, so those user keys reach the merge in
/// as many versions as there are sources, each value naming the round that
/// wrote it. A deletion on top of a key another source still holds, so a step
/// has to walk past a live older version to find the key gone, and on one
/// round a range deletion that a later round writes back into — which only
/// the sequence numbers can settle.
fn write_round(batch: &mut Batch, model: &mut Model, round: u64) {
    let mut keys: Vec<u64> = (0..256).filter(|i| i % 8 == round % 8).collect();
    keys.extend((0..256).step_by(32));
    keys.sort_unstable();
    keys.dedup();
    for i in keys {
        let key = probe_key(i);
        let value = format!("r{round}-s{i:04}").into_bytes();
        batch.put(&key, &value).expect("put");
        model.insert(key, value);
    }
    let gone = probe_key(round * 8 + 3);
    batch.delete(&gone).expect("delete");
    model.remove(&gone);
    if round == 7 {
        let (lo, hi) = (probe_key(100), probe_key(112));
        batch.delete_range(&lo, &hi).expect("delete range");
        model.retain(|k, _| *k < lo || *k >= hi);
    }
}

/// What the scan is on, spelled so that a failure reads.
fn on_key<F: Fs>(scan: &Scan<F>) -> Option<(String, String)> {
    scan.is_valid().then(|| {
        (
            String::from_utf8_lossy(scan.key()).into_owned(),
            String::from_utf8_lossy(scan.value()).into_owned(),
        )
    })
}

/// The same, from the model.
fn model_at(entries: &[(Vec<u8>, Vec<u8>)], place: Option<usize>) -> Option<(String, String)> {
    place.map(|p| {
        (
            String::from_utf8_lossy(&entries[p].0).into_owned(),
            String::from_utf8_lossy(&entries[p].1).into_owned(),
        )
    })
}

/// Where a scan is, as the harness spells it.
fn where_it_is<F: Fs>(scan: &Scan<F>) -> String {
    if !scan.is_valid() {
        return "none".to_string();
    }
    format!("{} {}", hex(scan.key()), hex(scan.value()))
}

#[compio::test]
async fn roble_scans_where_go_pebble_scans() {
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
    let path = golden.join("db-reads.scans");
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "{}: {e}; regenerate with 'cd harness && go run ./read-probes ../tests/golden'",
            path.display()
        )
    });

    let (env, dir) = load("db-reads").await;
    let db = roble::open(&env, &dir).await.expect("open");
    let mut out = String::new();

    // The four whole-database walks.
    for (name, lower, upper, forward) in [
        ("forward", Unbounded, Unbounded, true),
        ("reverse", Unbounded, Unbounded, false),
        (
            "bounded-forward",
            Included(&b"b2"[..]),
            Excluded(&b"d3"[..]),
            true,
        ),
        (
            "bounded-reverse",
            Included(&b"b2"[..]),
            Excluded(&b"d3"[..]),
            false,
        ),
    ] {
        out.push_str(&format!("{name}\n"));
        let mut scan = db.range((lower, upper)).expect("scan");
        if forward {
            scan.first().await.expect("first");
        } else {
            scan.last().await.expect("last");
        }
        while scan.is_valid() {
            out.push_str(&format!("  {} {}\n", hex(scan.key()), hex(scan.value())));
            if forward {
                scan.next().await.expect("next");
            } else {
                scan.prev().await.expect("prev");
            }
        }
    }

    // Seeks that fall outside the bounds, which a walk never makes.
    {
        let mut scan = db.range(&b"b2"[..]..&b"d3"[..]).expect("scan");
        out.push_str("bounded-seeks\n");
        for (name, seek_ge, key) in [
            ("below", true, &b"a0"[..]),
            ("above", false, &b"zz"[..]),
            ("at-lower", true, &b"b2"[..]),
            ("at-upper", false, &b"d3"[..]),
        ] {
            if seek_ge {
                scan.seek_ge(key).await.expect("seek_ge");
            } else {
                scan.seek_lt(key).await.expect("seek_lt");
            }
            out.push_str(&format!("  {name} {}\n", where_it_is(&scan)));
        }
    }

    // Seek, then step. The probe list is taken from the file itself.
    let probes: Vec<Vec<u8>> = expected
        .lines()
        .filter_map(|l| l.strip_prefix("from "))
        .map(unhex)
        .collect();
    assert!(!probes.is_empty(), "no probes in {}", path.display());

    let mut scan = db.range(..).expect("scan");
    for probe in &probes {
        out.push_str(&format!("from {}\n", hex(probe)));

        scan.seek_ge(probe).await.expect("seek_ge");
        for _ in 0..3 {
            out.push_str(&format!("  fwd {}\n", where_it_is(&scan)));
            if !scan.is_valid() {
                break;
            }
            scan.next().await.expect("next");
        }

        scan.seek_lt(probe).await.expect("seek_lt");
        for _ in 0..3 {
            out.push_str(&format!("  rev {}\n", where_it_is(&scan)));
            if !scan.is_valid() {
                break;
            }
            scan.prev().await.expect("prev");
        }

        // One forward, then back again: the direction change.
        scan.seek_ge(probe).await.expect("seek_ge");
        if scan.is_valid() {
            scan.next().await.expect("next");
        }
        if scan.is_valid() {
            scan.prev().await.expect("prev");
        }
        out.push_str(&format!("  turn {}\n", where_it_is(&scan)));

        // And the other way round, which is the only path through the
        // re-seek `next` does after a reverse step.
        scan.seek_lt(probe).await.expect("seek_lt");
        if scan.is_valid() {
            scan.prev().await.expect("prev");
        }
        if scan.is_valid() {
            scan.next().await.expect("next");
        }
        out.push_str(&format!("  turn-back {}\n", where_it_is(&scan)));
    }

    if out != expected {
        let (a, b) = (
            out.lines().collect::<Vec<_>>(),
            expected.lines().collect::<Vec<_>>(),
        );
        let at = a
            .iter()
            .zip(&b)
            .position(|(x, y)| x != y)
            .unwrap_or(a.len().min(b.len()));
        let from = at.saturating_sub(8);
        panic!(
            "scans differ at line {}:\n  roble:  {:?}\n  pebble: {:?}\ncontext:\n{}",
            at + 1,
            a.get(at),
            b.get(at),
            b[from..(at + 2).min(b.len())].join("\n")
        );
    }
}

/// A scan over many sources, walked forward, backward and through turns,
/// against a `BTreeMap` of what was written.
///
/// The merge picks its next key with a heap (`scan::Heap`) and the heap turns
/// round rather than being replaced, as Pebble's `mergingIterHeap.reverse`
/// does. Three things can go wrong there that nothing about key order alone
/// would catch.
///
/// **A heap is not stable**, where the two linear scans it replaces were: each
/// only ever took a strictly more extreme key, so the *first* source holding
/// the extreme one was the answer. The order among equal keys decides which
/// source's value a step reads, so every source here writes the same shared
/// keys with a value naming the batch that wrote it — a merge that ordered
/// two versions of a key the other way round answers with the wrong batch's
/// value while keeping every key in its place.
///
/// **A flipped comparator is half right.** Reversing the user keys and not
/// the trailers, or the other way about, still walks the keys in the right
/// order and still picks the newest version of most of them; it picks the
/// wrong one exactly where a user key has several versions, which is why the
/// shared keys are written nine times over.
///
/// **A turn re-seeks and re-heapifies** (`Scan::sought_ge`, `Scan::sought_lt`).
/// A heap left in its old order, or rebuilt over sources that were not sought
/// first, is wrong only at the step after the turn — so the walk turns round
/// constantly, and the loop after it turns at *every* key in both directions.
///
/// L0 is where the sources are: its tables overlap, so each stays a source of
/// its own, where a level below L0 is read as one source (`Scan::rebuild`).
/// Compaction is off so they stay there, and the last round is left in the
/// memtable, which is a source whose contents are not fixed and which holds
/// the newest version of nearly every shared key.
#[compio::test]
async fn a_scan_over_many_sources_walks_where_a_btreemap_would() {
    let (env, dir) = load("db-simple").await;
    let db = roble::open_with(
        &env,
        &dir,
        Options::new().disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    let mut model: Model = contents(&db).await;
    for round in 0..8u64 {
        let mut batch = Batch::new();
        write_round(&mut batch, &mut model, round);
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
    }
    // The ninth round stays in the memtable rather than becoming a table.
    let mut batch = Batch::new();
    write_round(&mut batch, &mut model, 8);
    db.write_raw(&mut batch, true).await.expect("write");

    let l0 = db.versions().version.level(0).len();
    assert!(
        l0 >= 8,
        "the merge has to be wide to be testing a heap: L0 holds {l0} tables"
    );

    let entries: Vec<(Vec<u8>, Vec<u8>)> =
        model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    // Every stored key, a key just past each one, and one either side of the
    // whole store, so a seek lands on a key, between two, and off both ends.
    let mut probes: Vec<Vec<u8>> = Vec::with_capacity(2 * entries.len() + 2);
    for (k, _) in &entries {
        probes.push(k.clone());
        probes.push([k.as_slice(), b"!"].concat());
    }
    probes.push(Vec::new());
    probes.push(vec![0xff]);

    let mut scan = db.range(..).expect("scan");
    let mut rng = Rng(20_261_113);
    let mut place: Option<usize> = None;
    let mut forward = true;
    // Counted because a walk that never turned round would pass every
    // assertion below without testing the thing this is here for. A step
    // against the way the scan went from no key is the other turn there is.
    let (mut turns, mut turns_from_no_key) = (0usize, 0usize);
    for step in 0..4000usize {
        let what = rng.below(10);
        let was = place;
        let now_forward = match what {
            0 => {
                scan.first().await.expect("first");
                place = (!entries.is_empty()).then_some(0);
                true
            }
            1 => {
                scan.last().await.expect("last");
                place = entries.len().checked_sub(1);
                false
            }
            2..=3 => {
                let probe = &probes[rng.below(probes.len() as u64) as usize];
                scan.seek_ge(probe).await.expect("seek_ge");
                place = entries.iter().position(|(k, _)| k >= probe);
                true
            }
            4..=5 => {
                let probe = &probes[rng.below(probes.len() as u64) as usize];
                scan.seek_lt(probe).await.expect("seek_lt");
                place = entries
                    .iter()
                    .rposition(|(k, _)| k.as_slice() < probe.as_slice());
                false
            }
            6..=7 => {
                scan.next().await.expect("next");
                // A scan on no key turns round as Pebble's iterator does:
                // off the start, a step forward lands on the first key, and
                // off the end it stays off. `forward` is which way the last
                // move went, which is all the scan knows of where it is.
                place = match place {
                    Some(p) => (p + 1 < entries.len()).then_some(p + 1),
                    None if !forward => (!entries.is_empty()).then_some(0),
                    None => None,
                };
                true
            }
            _ => {
                scan.prev().await.expect("prev");
                // Off the end, or made and not yet moved, a step back lands
                // on the last key; off the start it stays off.
                place = match place {
                    Some(p) => p.checked_sub(1),
                    None if forward => entries.len().checked_sub(1),
                    None => None,
                };
                false
            }
        };
        if what >= 6 && now_forward != forward {
            if was.is_some() {
                turns += 1;
            } else {
                turns_from_no_key += 1;
            }
        }
        forward = now_forward;

        assert_eq!(
            on_key(&scan),
            model_at(&entries, place),
            "step {step}: op {what} left the scan somewhere the model did not"
        );
    }
    assert!(
        turns > 100,
        "a walk that barely turns round is not testing a direction change, turned {turns} times"
    );
    assert!(
        turns_from_no_key > 20,
        "a walk that barely turns round from no key is not testing it, turned \
         {turns_from_no_key} times"
    );

    // And a turn at every key, in both directions, which the random walk
    // reaches only where it happens to.
    for p in 0..entries.len() {
        if p + 1 < entries.len() {
            scan.seek_ge(&entries[p].0).await.expect("seek_ge");
            assert_eq!(on_key(&scan), model_at(&entries, Some(p)), "seek to {p}");
            scan.next().await.expect("next");
            assert_eq!(
                on_key(&scan),
                model_at(&entries, Some(p + 1)),
                "a step forward from {p}"
            );
            scan.prev().await.expect("prev");
            assert_eq!(
                on_key(&scan),
                model_at(&entries, Some(p)),
                "a turn back to {p}"
            );
        }
        if p > 0 {
            scan.seek_ge(&entries[p].0).await.expect("seek_ge");
            scan.prev().await.expect("prev");
            assert_eq!(
                on_key(&scan),
                model_at(&entries, Some(p - 1)),
                "a step back from {p}"
            );
            scan.next().await.expect("next");
            assert_eq!(
                on_key(&scan),
                model_at(&entries, Some(p)),
                "a turn forward to {p}"
            );
        }
    }
}

/// A step from no key turns round onto the end of the range the scan ran
/// off, as Pebble's iterator does, and a step the way the scan went stays
/// off. A scan made and not yet positioned is going forward.
///
/// The walk above reaches these from wherever it happens to be; this names
/// each once, over the whole store, under bounds, and over a range holding
/// nothing, where every turn lands on nothing too.
#[compio::test]
async fn a_step_from_no_key_turns_round_onto_the_end_it_ran_off() {
    let env = SimEnv::new();
    let db = roble::open_with(&env, "/db", Options::new().create_if_missing(true))
        .await
        .expect("open");
    for key in [&b"a"[..], b"b", b"c", b"d", b"e"] {
        db.put(key, b"v").await.expect("put");
    }
    let on = |scan: &Scan<SimFs>| scan.is_valid().then(|| scan.key().to_vec());
    let key = |k: Option<&str>| k.map(|k| k.as_bytes().to_vec());

    for (lower, upper, first, last) in [
        (Unbounded, Unbounded, Some("a"), Some("e")),
        (
            Included(&b"b"[..]),
            Excluded(&b"e"[..]),
            Some("b"),
            Some("d"),
        ),
        (Included(&b"c0"[..]), Excluded(&b"c1"[..]), None, None),
    ] {
        let range = format!("{lower:?}..{upper:?}");
        let (first, last) = (key(first), key(last));

        let mut scan = db.range((lower, upper)).expect("scan");
        scan.next().await.expect("next");
        assert_eq!(on(&scan), None, "{range}: a new scan's next");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), last, "{range}: a prev after it");
        let mut scan = db.range((lower, upper)).expect("scan");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), last, "{range}: a new scan's prev");

        // Off the end, by a step and by a seek past every key.
        scan.last().await.expect("last");
        scan.next().await.expect("next");
        assert_eq!(on(&scan), None, "{range}: a next off the end");
        scan.next().await.expect("next");
        assert_eq!(on(&scan), None, "{range}: another next, the same way");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), last, "{range}: a prev from off the end");
        scan.seek_ge(b"f").await.expect("seek_ge");
        assert_eq!(on(&scan), None, "{range}: a seek past every key");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), last, "{range}: a prev from past every key");

        // Off the start, the same.
        scan.first().await.expect("first");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), None, "{range}: a prev off the start");
        scan.prev().await.expect("prev");
        assert_eq!(on(&scan), None, "{range}: another prev, the same way");
        scan.next().await.expect("next");
        assert_eq!(on(&scan), first, "{range}: a next from off the start");
        scan.seek_lt(b"a").await.expect("seek_lt");
        assert_eq!(on(&scan), None, "{range}: a seek below every key");
        scan.next().await.expect("next");
        assert_eq!(on(&scan), first, "{range}: a next from below every key");
    }
}

/// A range deletion reaching past the last point key of its table still
/// hides what lies under it once the level has stepped into the next table,
/// in both directions, and after a seek that lands back in the same table.
///
/// A level below L0 reads one table at a time, and its range deletions are
/// those of the table it last opened (`roble::scan`). That is only enough if
/// the level does not open its next table while the merge is still deciding
/// keys the last one's tombstones cover. Pebble keeps it from doing so by
/// interleaving the tombstones' bounds among the point keys; roble leaves the
/// next table unopened until the merge reaches its bound. A level that opened
/// it as soon as it ran out of point keys would answer with keys a range
/// deletion hides, and only where a table's tombstone reaches past its last
/// point key — forward — or starts before its first — backward — which is
/// the shape built here.
///
/// L1 holds two tables, each the output of compacting one flush on its own:
/// `a` ends in a range deletion past its last point key and `b` starts with
/// one before its first, and L2 below them holds a key under each deletion
/// and a key beside it.
#[compio::test]
async fn a_tombstone_past_its_tables_last_key_hides_what_is_below_it() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    // L2: a key under each deletion to come, and one beside each.
    let mut below = Batch::new();
    for key in ["k25", "k35", "k65", "k75"] {
        below.put(key.as_bytes(), b"old").expect("put");
    }
    db.write_raw(&mut below, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[table]).await.expect("compact into L1");
    let l1: Vec<u64> = db
        .versions()
        .version
        .level(1)
        .iter()
        .map(|t| t.file_num)
        .collect();
    db.compact(1, &l1).await.expect("compact into L2");

    // L1: `a`, ending in a deletion past its last point key, and `b`, starting
    // with one before its first. Compacted one at a time, so each is a table
    // of its own and both deletions stay, with L2 under them.
    let builds: [fn(&mut Batch); 2] = [
        |b: &mut Batch| {
            for key in ["k00", "k05", "k10"] {
                b.put(key.as_bytes(), b"a").expect("put");
            }
            b.delete_range(b"k20", b"k30").expect("delete range");
        },
        |b: &mut Batch| {
            b.delete_range(b"k60", b"k70").expect("delete range");
            for key in ["k80", "k90"] {
                b.put(key.as_bytes(), b"b").expect("put");
            }
        },
    ];
    for build in builds {
        let mut batch = Batch::new();
        build(&mut batch);
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[table]).await.expect("compact into L1");
    }
    {
        let versions = db.versions();
        let (l1, l2) = (versions.version.level(1), versions.version.level(2));
        assert_eq!(l1.len(), 2, "two tables in L1");
        assert_eq!(l2.len(), 1, "one table in L2");
        assert!(
            l1[0].largest_user_key().expect("largest") == b"k30".as_slice()
                && l1[1].smallest_user_key().expect("smallest") == b"k60".as_slice(),
            "each L1 table's bounds should reach past its point keys to its deletion"
        );
    }

    let visible: Vec<&str> = vec!["k00", "k05", "k10", "k35", "k75", "k80", "k90"];

    let mut scan = db.range(..).expect("scan");
    let mut forward = Vec::new();
    scan.first().await.expect("first");
    while scan.is_valid() {
        forward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
        scan.next().await.expect("next");
    }
    assert_eq!(forward, visible, "forward");

    let mut backward = Vec::new();
    scan.last().await.expect("last");
    while scan.is_valid() {
        backward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
        scan.prev().await.expect("prev");
    }
    backward.reverse();
    assert_eq!(backward, visible, "backward");

    // A seek into the first table, and then one that lands in it again: the
    // level reuses the table it is on rather than opening it twice, and has
    // to gather its tombstones all the same.
    scan.seek_ge(b"k00").await.expect("seek");
    scan.seek_ge(b"k20").await.expect("seek again");
    assert_eq!(
        scan.is_valid().then(|| scan.key().to_vec()),
        Some(b"k35".to_vec()),
        "k25 is under the first table's deletion"
    );
    // And the same backward, in the second.
    scan.seek_lt(b"k99").await.expect("seek");
    scan.seek_lt(b"k70").await.expect("seek again");
    assert_eq!(
        scan.is_valid().then(|| scan.key().to_vec()),
        Some(b"k35".to_vec()),
        "k65 is under the second table's deletion"
    );
}

/// Every kind of bound `range` takes, on either side, reads what
/// `BTreeMap::range` reads, forwards and backwards.
///
/// A scan is built with Pebble's bounds, an included lower and an excluded
/// upper, so an excluded lower and an included upper are each turned into the
/// key's successor. The keys `b\0` and `d\0` are the ones that successor
/// lands on: the first is the least key after `b`, and so inside a range that
/// excludes `b`; the second is the least key after `d`, and so outside one
/// that includes `d`.
#[compio::test]
async fn a_range_reads_what_a_btreemap_range_reads_for_every_kind_of_bound() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let db = roble::open_with(&env, &dir, Options::new().create_if_missing(true))
        .await
        .expect("open");
    let mut model = Model::new();
    let mut batch = db.indexed_batch();
    for key in [&b"a"[..], b"b", b"b\0", b"c", b"d", b"d\0", b"e"] {
        batch.put(key, b"v").expect("put");
        model.insert(key.to_vec(), b"v".to_vec());
    }
    batch.commit().await.expect("commit");

    let (b, d) = (&b"b"[..], &b"d"[..]);
    for lower in [Unbounded, Included(b), Excluded(b)] {
        for upper in [Unbounded, Included(d), Excluded(d)] {
            let expected: Vec<Vec<u8>> = model
                .range::<[u8], _>((lower, upper))
                .map(|(k, _)| k.clone())
                .collect();

            let mut scan = db.range((lower, upper)).expect("range");
            let mut forward = Vec::new();
            scan.first().await.expect("first");
            while scan.is_valid() {
                forward.push(scan.key().to_vec());
                scan.next().await.expect("next");
            }
            assert_eq!(forward, expected, "forward over {lower:?}..{upper:?}");

            let mut backward = Vec::new();
            scan.last().await.expect("last");
            while scan.is_valid() {
                backward.push(scan.key().to_vec());
                scan.prev().await.expect("prev");
            }
            backward.reverse();
            assert_eq!(backward, expected, "backward over {lower:?}..{upper:?}");
        }
    }
}

/// A scan going backward through versions whose values Pebble put in value
/// blocks, which it reads.
///
/// Pebble moves the value of a key's older version into a value block when
/// a table holds more than one version of it, as one written with a
/// snapshot open does. Going forward a scan takes the newest version first
/// and never reads an older one's value; going backward the versions arrive
/// oldest first, and each is read as it is passed, the newer then replacing
/// it. `db-obsolete`'s two tables each hold one such value, the older
/// version of `overwritten`.
#[compio::test]
async fn a_reverse_scan_reads_the_values_pebble_put_in_value_blocks() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/db-obsolete");
    for name in ["000006.sst", "000007.sst"] {
        let bytes = std::fs::read(fixture.join(name)).expect("read the fixture");
        let table = roble_format::sst::Table::open(&bytes).expect("open the table");
        let value_blocks = table.value_blocks().expect("value blocks");
        assert_eq!(value_blocks.len(), 1, "{name}: the value block this reads");
    }

    let (env, dir) = load("db-obsolete").await;
    let db = roble::open(&env, &dir).await.expect("open");
    let mut scan = db.range(..).expect("scan");
    scan.last().await.expect("last");
    let mut backward = Vec::new();
    while scan.is_valid() {
        backward.push((
            hex(scan.key()),
            String::from_utf8_lossy(scan.value()).into_owned(),
        ));
        scan.prev().await.expect("prev");
    }
    backward.reverse();
    // What Pebble's own reader found when the generator reopened the store.
    let live = [
        ("l0-alive", "old-l0-alive"),
        ("l0-overwritten", "new-l0-overwritten"),
        ("l0-range-3", "old-l0-range-3"),
        ("l6-alive", "old-l6-alive"),
        ("l6-overwritten", "new-l6-overwritten"),
        ("l6-range-3", "old-l6-range-3"),
    ]
    .map(|(k, v)| (hex(k.as_bytes()), v.to_string()));
    assert_eq!(backward, live);
}

/// Opens the store at `dir` with no automatic compactions, so a test decides
/// which level each table ends up in.
async fn open_manual(env: &SimEnv, dir: &Path) -> roble::Db<SimFs> {
    roble::open_with(
        env,
        dir,
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open")
}

/// Writes `keys` with a value of `value`, flushes them and compacts the table
/// down to `level`.
async fn table_at(
    db: &roble::Db<SimFs>,
    keys: impl Iterator<Item = String>,
    value: &[u8],
    level: u32,
) {
    let mut batch = Batch::new();
    for key in keys {
        batch.put(key.as_bytes(), value).expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let mut tables = vec![db.flush().await.expect("flush").expect("a table")];
    for from in 0..level {
        tables = db.compact(from, &tables).await.expect("compact");
    }
}

/// A floor landing inside a deleted tenth-to-nine-tenths of a table, and a
/// ceiling the same, read a block or two and not the whole of what was
/// deleted: the levels the tombstone hides are moved past it at once, rather
/// than stepped through key by key with every block on the way read.
///
/// 4,000 keys of 100 bytes are some 27 blocks of 16 KiB in L2, and the
/// tombstone in L0 covers all but the first and last hundred keys. Before the
/// skip, the floor of `k2000` read the 13 blocks from there down to `k0099`.
/// Measured after a reopen, with the tables opened and the first and last
/// blocks read by two gets, so what is counted is the seek alone.
#[compio::test]
async fn a_floor_or_ceiling_over_a_range_deletion_reads_past_it_not_through_it() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    {
        let db = open_manual(&env, &dir).await;
        table_at(&db, (0..4000).map(|i| format!("k{i:04}")), &[b'v'; 100], 2).await;
        let mut batch = Batch::new();
        batch
            .delete_range(b"k0100", b"k3900")
            .expect("delete range");
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
    }
    let db = open_manual(&env, &dir).await;
    for key in [b"k0000", b"k3999"] {
        db.get(key, Comparison::Equal)
            .await
            .expect("get")
            .expect("there");
    }
    let fs: &SimFs = env.sim();

    let before = fs.bytes_read();
    let floor = db.get(b"k2000", Comparison::Floor).await.expect("floor");
    let floor_read = fs.bytes_read() - before;
    assert_eq!(floor.map(|f| f.key), Some(b"k0099".to_vec()), "floor");

    let before = fs.bytes_read();
    let ceiling = db
        .get(b"k2000", Comparison::Ceiling)
        .await
        .expect("ceiling");
    let ceiling_read = fs.bytes_read() - before;
    assert_eq!(ceiling.map(|f| f.key), Some(b"k3900".to_vec()), "ceiling");

    // The block the seek lands in, and at most one more where the level comes
    // out of the span; the 13 blocks of the span itself are not read.
    for (what, read) in [("floor", floor_read), ("ceiling", ceiling_read)] {
        assert!(
            read <= 2 * 17 * 1024,
            "a {what} through the deleted span read {read} bytes, more than two blocks"
        );
    }
}

/// A floor or ceiling whose probe a range deletion covers reads no block of
/// the span at all, wherever the tombstone is: in the memtable, in L0, or in
/// L1 over the keys it deletes in L2, and in the memtable or in a newer table
/// of L0 over keys in L0. The source is sought straight to the tombstone's
/// edge, where the answer is, instead of to the probe, where it would read
/// the block the probe is in only to find its keys deleted.
///
/// Each seek has a store of its own, so that neither finds a block the other
/// read. The blocks holding the answers, and every table, are read before the
/// count starts, so what is counted is any block the seek reads inside the
/// span. Without the edge seek, each read the block the probe is in: 1,585
/// bytes in L2 and 16,366 in L0. With the edge seek but L0 sought oldest
/// first, the seeks over keys in L0 read theirs still, since the table
/// holding the keys was sought before the newer one holding the tombstone.
#[compio::test]
async fn a_floor_or_ceiling_into_a_range_deletion_reads_no_block_inside_it() {
    let mut read_inside = Vec::new();
    for (at, keys_at) in [
        ("memtable", 2),
        ("L0", 2),
        ("L1", 2),
        ("memtable", 0),
        ("L0", 0),
    ] {
        for (comparison, answer) in [
            (Comparison::Floor, b"k0099"),
            (Comparison::Ceiling, b"k3900"),
        ] {
            let env = SimEnv::new();
            let dir = PathBuf::from("/db");
            {
                let db = open_manual(&env, &dir).await;
                table_at(
                    &db,
                    (0..4000).map(|i| format!("k{i:04}")),
                    &[b'v'; 100],
                    keys_at,
                )
                .await;
                if at != "memtable" {
                    let mut batch = Batch::new();
                    batch
                        .delete_range(b"k0100", b"k3900")
                        .expect("delete range");
                    db.write_raw(&mut batch, true).await.expect("write");
                    let table = db.flush().await.expect("flush").expect("a table");
                    if at == "L1" {
                        db.compact(0, &[table]).await.expect("compact");
                    }
                }
            }
            let db = open_manual(&env, &dir).await;
            if at == "memtable" {
                let mut batch = Batch::new();
                batch
                    .delete_range(b"k0100", b"k3900")
                    .expect("delete range");
                db.write_raw(&mut batch, true).await.expect("write");
            }
            // The answers' blocks, and the tombstone's table, which a lookup
            // of a deleted key opens without reading any block of what it
            // deletes.
            for key in [b"k0099", b"k3900"] {
                db.get(key, Comparison::Equal)
                    .await
                    .expect("get")
                    .expect("there");
            }
            assert_eq!(
                db.get(b"k2000", Comparison::Equal).await.expect("get"),
                None,
                "{at}: deleted"
            );
            let fs: &SimFs = env.sim();

            let before = fs.bytes_read();
            let found = db.get(b"k2000", comparison).await.expect("seek");
            let read = fs.bytes_read() - before;
            assert_eq!(
                found.map(|f| f.key),
                Some(answer.to_vec()),
                "{at}: {comparison:?}"
            );
            if read != 0 {
                read_inside.push(format!(
                    "{at} over L{keys_at}: a {comparison:?} read {read} bytes"
                ));
            }
        }
    }
    assert!(
        read_inside.is_empty(),
        "seeks into the deleted span read inside it: {read_inside:?}"
    );
}

/// A ceiling at the first key a range deletion covers reads no block of what
/// the deletion hides, when the deletion's table starts at that key.
///
/// A level's seek opens a table starting at its target rather than waiting at
/// it, as it waits at one starting past the target (`Level::seek_ge`). Either
/// way the table's first entry is the level's answer, but opened, the table's
/// range deletion is known before the levels below are sought, and they go
/// straight to its end (`Scan::sought`). Waited at, it was found only when the
/// merge reached it, after the level below had read the block at the target,
/// every key in it deleted: 1,584 bytes here.
#[compio::test]
async fn a_ceiling_at_the_start_of_a_range_deletion_reads_no_block_it_hides() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    {
        let db = open_manual(&env, &dir).await;
        table_at(&db, (0..4000).map(|i| format!("k{i:04}")), &[b'v'; 100], 2).await;
        // The deletion in a table of its own in L1, which starts where it does.
        let mut batch = Batch::new();
        batch
            .delete_range(b"k0100", b"k3900")
            .expect("delete range");
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[table]).await.expect("compact");
    }
    let db = open_manual(&env, &dir).await;
    // The answer's block, and the deletion's table, which a lookup of a
    // deleted key opens without reading a block of what it deletes.
    db.get(b"k3900", Comparison::Equal)
        .await
        .expect("get")
        .expect("there");
    assert_eq!(
        db.get(b"k0100", Comparison::Equal).await.expect("get"),
        None,
        "deleted"
    );
    let fs: &SimFs = env.sim();

    let before = fs.bytes_read();
    let found = db
        .get(b"k0100", Comparison::Ceiling)
        .await
        .expect("ceiling");
    let read = fs.bytes_read() - before;
    assert_eq!(found.map(|f| f.key), Some(b"k3900".to_vec()), "ceiling");
    assert_eq!(read, 0, "the ceiling read {read} bytes under the deletion");
}

/// A `Lower` of the first key of a table, in a level below L0, reads nothing
/// of that table: the level is searched for the last table starting below
/// the key, and the table starting at it is not one of them
/// (`version::starting_below`). Counted among them, the table was opened and
/// read, 946 bytes of it here, only for the level to step back to the table
/// before.
#[compio::test]
async fn a_lower_at_the_first_key_of_a_table_reads_nothing_of_that_table() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    {
        let db = open_manual(&env, &dir).await;
        table_at(&db, (0..50).map(|i| format!("k{i:02}")), b"v", 2).await;
        table_at(&db, (50..100).map(|i| format!("k{i:02}")), b"v", 2).await;
        assert_eq!(db.versions().version.level(2).len(), 2, "two tables in L2");
    }
    let db = open_manual(&env, &dir).await;
    // The answer's block, in the first table.
    db.get(b"k49", Comparison::Equal)
        .await
        .expect("get")
        .expect("there");
    let fs: &SimFs = env.sim();

    let before = fs.bytes_read();
    let found = db.get(b"k50", Comparison::Lower).await.expect("lower");
    let read = fs.bytes_read() - before;
    assert_eq!(found.map(|f| f.key), Some(b"k49".to_vec()), "lower");
    assert_eq!(read, 0, "the lower read {read} bytes of the table after");
}

/// A scan going forward through a level carries the read-ahead it built up
/// in one table into the next: each table after the first it reads from its
/// first block through an open of the file the disk may read ahead of
/// ([`Disk::reopen_sequential`]), that block alone and a whole window from
/// the block after it. The first table, which
/// the scan was sought into, starts from a block at a time, and reads through
/// such an open only once it has walked a further window past its first
/// whole one.
///
/// So does a table the scan is sought to afterwards, though the level waits
/// at it with the last table's iterator, which had read ahead the most: a
/// short walk from there reads nothing through one.
///
/// Values a generator's, so that the compression the levels below L0 use
/// leaves each 16 KiB block about that size. The tables of L1 are half a MiB
/// each from twice that. The block cache holds a MiB, so that the walk after
/// the seek reads its blocks again rather than finding them all cached.
#[compio::test]
async fn a_scan_carries_its_read_ahead_from_table_to_table() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let options = || {
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .target_file_size(512 << 10)
    };
    let tables = {
        let db = roble::open_with(&env, &dir, options()).await.expect("open");
        let mut batch = Batch::new();
        let mut value = [0u8; 200];
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for i in 0..40_000 {
            for b in &mut value {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *b = x as u8;
            }
            batch
                .put(format!("k{i:06}").as_bytes(), &value)
                .expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        let flushed = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[flushed]).await.expect("compact")
    };
    assert!(tables.len() >= 4, "{} tables in L1", tables.len());

    let db = roble::open_with(&env, &dir, options().caches(Caches::new(16, 1 << 20)))
        .await
        .expect("open");
    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    let mut walked = 0;
    while scan.is_valid() {
        walked += 1;
        scan.next().await.expect("next");
    }
    assert_eq!(walked, 40_000);

    // The last table holds what was left over, which may be a window or less.
    for (i, &n) in tables[..tables.len() - 1].iter().enumerate() {
        let path = dir.join(roble_format::files::table_filename(n));
        let reads = env.sim().read_sequentially(&path);
        let first = reads.first().map(|&(offset, _)| offset);
        if i == 0 {
            assert!(
                first.is_some_and(|f| f > 256 << 10),
                "the first table read through its own open first at {first:?}"
            );
        } else {
            assert!(
                first.is_some_and(|f| f <= 256 << 10),
                "table {i} read through its own open first at {first:?}, not from its first window"
            );
            let (block, window) = (reads[0], reads[1]);
            assert!(
                window.0 == block.0 + block.1 && window.1 > 2 * block.1,
                "table {i} read {block:?} and then {window:?} through its own open"
            );
        }
    }

    // Between the second table's last key and the third's first, where the
    // level waits at the third.
    let mut target = db.versions().version.level(1)[1]
        .largest_user_key()
        .expect("key")
        .to_vec();
    target.push(0);
    let path = dir.join(roble_format::files::table_filename(tables[2]));
    let read = env.sim().read_sequentially(&path).len();
    scan.seek_ge(&target).await.expect("seek_ge");
    for _ in 0..1_000 {
        assert!(scan.is_valid());
        scan.next().await.expect("next");
    }
    assert_eq!(
        env.sim().read_sequentially(&path).len(),
        read,
        "a short walk from a seek read through an open of its own"
    );
}

/// A step over a range deletion's span leaves alone a level waiting at a
/// table that starts at the span's end, which holds nothing the deletion
/// hides. The skip moves on only the levels whose key is inside the span
/// (`Scan::skip_covered`), and the end is not in it: counted in, the waiting
/// level was sought to the end and its table opened and read, 612 bytes of it
/// here, though the step is answered before the end, by a key written into
/// the span after the deletion.
#[compio::test]
async fn a_skip_past_a_range_deletion_leaves_a_table_starting_at_its_end_unopened() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    {
        let db = open_manual(&env, &dir).await;
        // L2: a key before the deletion to come, and one it will hide.
        table_at(&db, ["k10", "k25"].map(String::from).into_iter(), b"old", 2).await;
        // L1: a table starting where the deletion will end.
        table_at(&db, ["k30", "k40"].map(String::from).into_iter(), b"old", 1).await;
    }
    let db = open_manual(&env, &dir).await;
    // In the memtable: the deletion, and then a key written into its span.
    let mut batch = Batch::new();
    batch.delete_range(b"k20", b"k30").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    let mut batch = Batch::new();
    batch.put(b"k27", b"new").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    let fs: &SimFs = env.sim();

    let mut scan = db.range(..).expect("scan");
    scan.seek_ge(b"k10").await.expect("seek");
    assert_eq!(scan.key(), b"k10", "seek");
    let before = fs.bytes_read();
    scan.next().await.expect("next");
    let read = fs.bytes_read() - before;
    assert_eq!(scan.key(), b"k27", "k25 is under the deletion");
    assert_eq!(
        read, 0,
        "the step read {read} bytes of the table at the deletion's end"
    );
    let mut rest = Vec::new();
    while scan.is_valid() {
        rest.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
        scan.next().await.expect("next");
    }
    assert_eq!(rest, ["k27", "k30", "k40"], "the rest");
}

/// What a skip past a range tombstone must leave alone, in both directions:
/// keys written into the span after the tombstone — in the memtable, and in
/// a table of their own flushed after the one holding it — and a snapshot
/// taken before the tombstone, which does not see it at all.
#[compio::test]
async fn a_skip_past_a_range_deletion_keeps_what_the_deletion_does_not_hide() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let db = open_manual(&env, &dir).await;
    let all: Vec<String> = (0..100).map(|i| format!("k{i:03}")).collect();
    table_at(&db, all.iter().cloned(), b"old", 2).await;
    let before = db.snapshot().expect("snapshot");

    // The tombstone in an L0 table of its own, a rewrite in a newer L0 table,
    // and another in the memtable.
    let mut batch = Batch::new();
    batch.delete_range(b"k010", b"k090").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");
    let mut batch = Batch::new();
    batch.put(b"k050", b"new").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");
    let mut batch = Batch::new();
    batch.put(b"k060", b"new").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");

    let mut visible: Vec<String> = all[..10].to_vec();
    visible.extend(["k050".to_string(), "k060".to_string()]);
    visible.extend(all[90..].iter().cloned());

    async fn walk<F: Fs>(mut scan: Scan<F>) -> (Vec<String>, Vec<String>) {
        let mut forward = Vec::new();
        scan.first().await.expect("first");
        while scan.is_valid() {
            forward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
            scan.next().await.expect("next");
        }
        let mut backward = Vec::new();
        scan.last().await.expect("last");
        while scan.is_valid() {
            backward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
            scan.prev().await.expect("prev");
        }
        backward.reverse();
        (forward, backward)
    }
    let (forward, backward) = walk(db.range(..).expect("scan")).await;
    assert_eq!(forward, visible, "forward");
    assert_eq!(backward, visible, "backward");
    let (forward, backward) = walk(before.range(..).expect("scan")).await;
    assert_eq!(forward, all, "forward, at the snapshot");
    assert_eq!(backward, all, "backward, at the snapshot");

    for (probe, how, want) in [
        ("k080", Comparison::Floor, "k060"),
        ("k055", Comparison::Floor, "k050"),
        ("k049", Comparison::Floor, "k009"),
        ("k011", Comparison::Ceiling, "k050"),
        ("k051", Comparison::Ceiling, "k060"),
        ("k061", Comparison::Ceiling, "k090"),
    ] {
        let found = db.get(probe.as_bytes(), how).await.expect("get");
        assert_eq!(
            found.map(|f| String::from_utf8(f.key).expect("utf8")),
            Some(want.to_string()),
            "{how:?} of {probe}"
        );
        let found = before.get(probe.as_bytes(), how).await.expect("get");
        assert_eq!(
            found.map(|f| String::from_utf8(f.key).expect("utf8")),
            Some(probe.to_string()),
            "{how:?} of {probe} at the snapshot"
        );
    }
}

/// The skip past a tombstone in L1 passes L2 whole, the table at the span's
/// far edge included, although that table also holds a key written after the
/// tombstone: one just past the span, compacted down beside the keys the
/// tombstone hides. Its newest sequence number is above the tombstone's, so
/// only the level order says the keys it holds inside the span are older —
/// and only the level order lets a seek that lands in it, or crosses into it,
/// out without stepping through them.
///
/// Tables of 256 KiB in L2, so that it is several of them and the skip
/// crosses more than one, and the edge table holds well over a thousand of
/// the hidden keys: stepped, a floor from the top of its share of the span
/// reads a dozen blocks.
#[compio::test]
async fn a_skip_past_a_range_deletion_passes_a_deeper_table_holding_a_later_key_beside_it() {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let options = || {
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .target_file_size(64 << 10)
            // Uncompressed: the sizes this test needs are of values of one
            // repeated byte, which compressed would be a fraction of them.
            .compression(roble::Codec::None)
    };
    {
        let db = roble::open_with(&env, &dir, options()).await.expect("open");
        let mut batch = Batch::new();
        for i in 0..8000 {
            batch
                .put(format!("k{i:04}").as_bytes(), &[b'v'; 100])
                .expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        let l1 = db.compact(0, &[table]).await.expect("compact into L1");
        db.compact(1, &l1).await.expect("compact into L2");

        // The tombstone, into L1.
        let mut batch = Batch::new();
        batch
            .delete_range(b"k0100", b"k7900")
            .expect("delete range");
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[table]).await.expect("compact into L1");

        // A later key past the span, into L1 beside the tombstone's table and
        // then down into the L2 table at the span's edge.
        let mut batch = Batch::new();
        batch.put(b"k7950", b"later").expect("put");
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        let beside = db.compact(0, &[table]).await.expect("compact into L1");
        db.compact(1, &beside).await.expect("compact into L2");
    }
    let db = roble::open_with(&env, &dir, options()).await.expect("open");
    {
        let versions = db.versions();
        let (l1, l2) = (versions.version.level(1), versions.version.level(2));
        assert_eq!(l1.len(), 1, "the tombstone's table alone in L1");
        assert!(l2.len() >= 3, "L2 is several tables, not {}", l2.len());
        let edge = l2
            .iter()
            .find(|t| t.largest_seq_num > l1[0].largest_seq_num)
            .expect("an L2 table holding the later key");
        let smallest = edge.smallest_user_key().expect("smallest");
        assert!(
            smallest > b"k0100".as_slice() && smallest < b"k7300".as_slice(),
            "the later key's table reaches well into the span: it starts at {:?}",
            String::from_utf8_lossy(smallest)
        );
    }
    for key in [b"k0000", b"k7999"] {
        db.get(key, Comparison::Equal)
            .await
            .expect("get")
            .expect("there");
    }
    let fs: &SimFs = env.sim();

    // A floor from the top of the edge table's share of the span, and a
    // ceiling that has to cross into it.
    for (key, how, want) in [
        (b"k7899~".as_slice(), Comparison::Floor, b"k0099".as_slice()),
        (
            b"k4000".as_slice(),
            Comparison::Ceiling,
            b"k7900".as_slice(),
        ),
    ] {
        let before = fs.bytes_read();
        let found = db.get(key, how).await.expect("get");
        let read = fs.bytes_read() - before;
        assert_eq!(found.map(|f| f.key), Some(want.to_vec()), "{how:?}");
        // A block or two, and a table the seek lands in opened: 17 and 20
        // KB, against 115 KB for the floor stepped through the edge table.
        assert!(
            read <= 2 * 17 * 1024,
            "a {how:?} through the deleted span read {read} bytes"
        );
    }
}

/// A tombstone cut across several L1 tables, with keys written after it
/// under every part, and the last part compacted down into L2: the later
/// keys there stay in reach of every scan and seek.
///
/// The skip trusts the span of the tombstone the open table holds, so this
/// is the case that would break if a table's part reached past its own
/// bounds — the first part, still in L1, would then send L2 past the later
/// keys under the last. Compaction clips each part to its table (§5), which
/// this pins.
#[compio::test]
async fn a_skip_past_part_of_a_split_range_deletion_keeps_the_later_keys_under_the_rest() {
    part_of_a_split_deletion_sent_down(|l1| &l1[l1.len() - 1..], "the last part").await;
}

/// The same with the first part sent down instead, and then a middle one:
/// RocksDB's `OlderLevelHasNewerData`, which sends down the part after the
/// first, turned round. Going backward the skip moves L2 back to where the
/// part still in L1 starts, so this is the case that would break if a part
/// reached below its table's start: the parts after the first, still in L1,
/// would send L2 back past the later keys under it.
#[compio::test]
async fn a_skip_past_part_of_a_split_range_deletion_keeps_the_later_keys_under_an_earlier_part() {
    part_of_a_split_deletion_sent_down(|l1| &l1[..1], "the first part").await;
    part_of_a_split_deletion_sent_down(|l1| &l1[1..2], "a middle part").await;
}

/// The store of the two tests above, with the parts of the deletion `pick`
/// chooses compacted down into L2, read against a model.
async fn part_of_a_split_deletion_sent_down(pick: fn(&[u64]) -> &[u64], which: &str) {
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let db = roble::open_with(
        &env,
        &dir,
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .target_file_size(16 << 10)
            // Uncompressed: the sizes this test needs are of values of one
            // repeated byte, which compressed would be a fraction of them.
            .compression(roble::Codec::None),
    )
    .await
    .expect("open");
    let mut model = Model::new();
    let mut batch = Batch::new();
    for i in 0..4000 {
        let key = format!("k{i:04}").into_bytes();
        batch.put(&key, &[b'o'; 100]).expect("put");
        model.insert(key, vec![b'o'; 100]);
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    let l1 = db.compact(0, &[table]).await.expect("compact into L1");
    db.compact(1, &l1).await.expect("compact into L2");

    // The tombstone and, after it in the same batch, a key in every four of
    // the span: enough to split the L1 output, with the tombstone cut across
    // the pieces.
    let mut batch = Batch::new();
    batch
        .delete_range(b"k0100", b"k3900")
        .expect("delete range");
    model.retain(|k, _| k.as_slice() < b"k0100".as_slice() || k.as_slice() >= b"k3900".as_slice());
    for i in (101..3900).step_by(4) {
        let key = format!("k{i:04}").into_bytes();
        batch.put(&key, &[b'n'; 100]).expect("put");
        model.insert(key, vec![b'n'; 100]);
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    let l1 = db.compact(0, &[table]).await.expect("compact into L1");
    assert!(
        l1.len() >= 3,
        "the span cut across L1, not {} tables",
        l1.len()
    );
    db.compact(1, pick(&l1))
        .await
        .unwrap_or_else(|e| panic!("compact {which} into L2: {e}"));

    let want: Vec<String> = model
        .keys()
        .map(|k| String::from_utf8(k.clone()).expect("utf8"))
        .collect();
    let mut scan = db.range(..).expect("scan");
    let mut forward = Vec::new();
    scan.first().await.expect("first");
    while scan.is_valid() {
        forward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
        scan.next().await.expect("next");
    }
    assert_eq!(forward, want, "{which} down: forward");
    let mut backward = Vec::new();
    scan.last().await.expect("last");
    while scan.is_valid() {
        backward.push(String::from_utf8(scan.key().to_vec()).expect("utf8"));
        scan.prev().await.expect("prev");
    }
    backward.reverse();
    assert_eq!(backward, want, "{which} down: backward");

    // Every seek a floor or a ceiling makes from inside the span, against
    // the model.
    for i in (100..3900).step_by(7) {
        let probe = format!("k{i:04}~").into_bytes();
        let floor = db.get(&probe, Comparison::Floor).await.expect("floor");
        let want = model
            .range(..probe.clone())
            .next_back()
            .map(|(k, _)| k.clone());
        assert_eq!(
            floor.map(|f| f.key),
            want,
            "{which} down: floor of k{i:04}~"
        );
        let ceiling = db.get(&probe, Comparison::Ceiling).await.expect("ceiling");
        let want = model.range(probe.clone()..).next().map(|(k, _)| k.clone());
        assert_eq!(
            ceiling.map(|f| f.key),
            want,
            "{which} down: ceiling of k{i:04}~"
        );
    }
}

/// A table whose keys are out of order ends a scan that skips a range
/// tombstone over it, with an error or without one, rather than sending it
/// round the same keys forever.
///
/// Found by the `open_corrupt` fuzz target, which skips checksums, as one bit
/// pattern flipped in a key of `db-reads`' L6 table. Reproduced here with the
/// block's checksum computed again, as a table written wrongly would carry
/// one. The flipped key sorts after everything after it in the table, so a
/// skip that seeks past an L0 tombstone lands on it, and the next step goes
/// back into the span the tombstone hides: before the scan noticed it had
/// been there, that was a skip, the same landing and the same step, for good.
#[compio::test]
async fn a_scan_over_keys_out_of_order_ends_rather_than_skipping_round_a_tombstone_forever() {
    let (env, dir) = load("db-reads").await;
    let fs: &SimFs = env.sim();
    let path = dir.join("000019.sst");
    let mut bytes = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/db-reads/000019.sst"),
    )
    .expect("the L6 table");

    // The fuzz case's damage, and the checksum of the data block it lands
    // in, found through the table's index.
    let (at, mask) = (127, 0xd2);
    bytes[at] ^= mask;
    let footer = roble_format::Footer::decode(
        &bytes[bytes.len() - roble_format::FOOTER_LEN..],
        bytes.len() as u64,
    )
    .expect("footer");
    let index = bytes
        [footer.index.offset as usize..(footer.index.offset + footer.index.length) as usize]
        .to_vec();
    let mut entries = roble_format::block::Block::new(&index)
        .expect("index")
        .iter();
    let mut fixed = false;
    while let Some(entry) = entries.next() {
        let (handle, _) =
            roble_format::BlockHandle::decode(entry.expect("index entry").value).expect("handle");
        let (start, end) = (
            handle.offset as usize,
            (handle.offset + handle.length) as usize,
        );
        if (start..end).contains(&at) {
            let sum = footer.checksum.compute(&bytes[start..end], bytes[end]);
            bytes[end + 1..end + 5].copy_from_slice(&sum.to_le_bytes());
            fixed = true;
        }
    }
    assert!(fixed, "byte {at} is in a data block");
    let disk = fs.create(&path).await.expect("create");
    let (result, _) = disk.write(WriteBuf::new(bytes), 0, ()).await;
    result.expect("write");
    disk.close().await.expect("close");

    let db = roble::open_with(
        &env,
        &dir,
        Options::new().disable_automatic_compactions(true),
    )
    .await
    .expect("open");
    let mut scan = db.range(..).expect("scan");
    // Forward and backward, a step at a time, each bounded well past the
    // keys the store holds.
    for forward in [true, false] {
        let mut moved = if forward {
            scan.first().await
        } else {
            scan.last().await
        };
        let mut steps = 0;
        while moved.is_ok() && scan.is_valid() {
            steps += 1;
            assert!(
                steps < 10_000,
                "a {} scan is still going",
                if forward { "forward" } else { "backward" }
            );
            moved = if forward {
                scan.next().await
            } else {
                scan.prev().await
            };
        }
    }
}

/// A level that moves onto a table holding nothing but a range deletion
/// offers nothing from the table it left.
///
/// Such a table has no data blocks, so positioning its iterator never reaches
/// the block cursor. A level opened it on the cursor kept from the table it
/// had been on, and went on offering that table's entry as the new one's. On
/// the second `first` over the store below, L1 offered `k01` from the table
/// it had left, never `k00`, so the merge took L2's older `k00` in its place;
/// taking `k01` from L1 next panicked, since the deletion's table has no
/// block to read a value from. A floor or a ceiling through a kept `GetBuf`
/// is the same seek on the same kept cursor.
///
/// Found by the `model` fuzz target, on `db-reads` with a lone range deletion
/// flushed into a table of its own at the head of L1. A scan's first
/// positioning opens that table on a fresh cursor and is right, so it is
/// every one after it that is checked here. L2 holds an older key under the
/// deletion, `a5`, so that its compaction into L1 does not drop it as having
/// nothing left to hide (`crate::compact`).
#[compio::test]
async fn a_level_moving_onto_a_table_of_only_a_range_deletion_offers_nothing_from_the_one_it_left()
{
    let env = SimEnv::new();
    let db = open_manual(&env, Path::new("/db")).await;
    let keys = || (0..10).map(|i| format!("k{i:02}"));
    table_at(
        &db,
        std::iter::once("a5".to_string()).chain(keys()),
        b"old",
        2,
    )
    .await;
    table_at(&db, keys(), b"new", 1).await;
    let mut batch = Batch::new();
    batch.delete_range(b"a", b"b").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    let lone = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[lone]).await.expect("compact into L1");
    let levels = db.levels().expect("levels");
    let l1 = &levels[1].tables;
    assert_eq!(
        (
            l1.len(),
            l1[0].smallest.as_slice(),
            l1[0].largest.as_slice()
        ),
        (2, b"a".as_slice(), b"b".as_slice()),
        "L1 starts with the range deletion's table"
    );

    let model: BTreeMap<String, String> = keys().map(|k| (k, "new".to_string())).collect();
    let want: Vec<(String, String)> = model.clone().into_iter().collect();
    let mut scan = db.range(..).expect("scan");
    for walk in 0..3 {
        let mut forward = Vec::new();
        scan.first().await.expect("first");
        while let Some(at) = on_key(&scan) {
            forward.push(at);
            scan.next().await.expect("next");
        }
        assert_eq!(forward, want, "forward, walk {walk}");
        let mut backward = Vec::new();
        scan.last().await.expect("last");
        while let Some(at) = on_key(&scan) {
            backward.push(at);
            scan.prev().await.expect("prev");
        }
        backward.reverse();
        assert_eq!(backward, want, "backward, walk {walk}");
        scan.seek_ge(b"a5").await.expect("seek_ge");
        assert_eq!(
            on_key(&scan),
            Some(want[0].clone()),
            "seek_ge into the deletion, walk {walk}"
        );
    }

    let mut buf = GetBuf::new();
    for probe in ["k05", "a5", "k05~", "a5", "a", "k05"] {
        for how in [Comparison::Floor, Comparison::Ceiling] {
            let got = db
                .get_into(probe.as_bytes(), how, &mut buf)
                .await
                .expect("get")
                .then(|| {
                    (
                        String::from_utf8_lossy(buf.key()).into_owned(),
                        String::from_utf8_lossy(buf.value()).into_owned(),
                    )
                });
            let probe = probe.to_string();
            let want = match how {
                Comparison::Floor => model.range(..=probe.clone()).next_back(),
                _ => model.range(probe.clone()..).next(),
            }
            .map(|(k, v)| (k.clone(), v.clone()));
            assert_eq!(got, want, "{how:?} of {probe}");
        }
    }
}

/// RocksDB's `InnerMergeIteratorDataRace1` to `8` (`db/db_iter_test.cc`) and
/// `IterPrevWithNewerSeq2` (`db/db_iterator_test.cc`), swept: writes land
/// while a held scan is suspended in the middle of a step, and the scan has
/// to read on past them as the store was when it was made.
///
/// A step awaits whenever it opens a table or reads a block, and across
/// those awaits it holds its place in the memtable the writes go to, the
/// range deletions it has read from there, and a key half decided among the
/// sources. So what lands is aimed at each: a new key between every two the
/// store holds, wherever the scan is; a newer version of every key, the one
/// being decided among them; a range deletion over the whole keyspace, so
/// over every key ahead in either direction; and new keys and newer versions
/// over half the keyspace followed by a flush, which freezes the memtable the
/// scan reads and writes it out under it.
///
/// The store is reopened before each sweep, so that its seeks and steps open
/// the tables and read the blocks themselves. Its keys are in all of the
/// memtable, two L0 tables, L1 and L2, with point and range deletions. A
/// step does I/O only where it reaches a table it has not opened, since a
/// table's first read takes in the whole of a small one. So the moves are
/// laid across L2's table boundaries: a seek onto one and a step back from
/// it, runs both ways into tables not yet opened, and a seek below one and a
/// step forward. The test requires that a step forwards, a step backwards
/// and the first step after a turn each do I/O to be suspended at. Swept
/// over every operation the moves make, as `tests/obsolete.rs` sweeps a
/// lookup across a compaction.
#[compio::test]
async fn a_scan_suspended_in_the_middle_of_a_step_reads_past_what_lands_meanwhile() {
    #[derive(Clone, Copy, Debug)]
    enum Landing {
        Between,
        Newer,
        Deleted,
        Flushed,
    }

    #[derive(Clone, Debug)]
    enum Move {
        First,
        Last,
        Next,
        Prev,
        SeekGe(String),
        SeekLt(String),
    }

    const KEYS: u64 = 600;
    fn key(i: u64) -> Vec<u8> {
        format!("k{i:04}").into_bytes()
    }
    fn options() -> Options<SimFs> {
        Options::new()
            .create_if_missing(true)
            .disable_automatic_compactions(true)
            .background_tasks(false)
            .target_file_size(1 << 10)
    }

    async fn write(db: &roble::Db<SimFs>, build: impl FnOnce(&mut Batch)) {
        let mut batch = Batch::new();
        build(&mut batch);
        db.write_raw(&mut batch, true).await.expect("write");
    }

    /// The layout, written and closed, and what it holds: the model built as
    /// the writes are made, and the store's own scan required to agree.
    async fn layered() -> (SimEnv, Model) {
        let env = SimEnv::new();
        let db = roble::open_with(&env, Path::new("/db"), options())
            .await
            .expect("open");
        let value = |tag: &str, i: u64| format!("{tag}-{i:04}-{}", "x".repeat(40)).into_bytes();
        let mut model = Model::new();
        let mut batch = Batch::new();
        // Every key, down in L2.
        for i in 0..KEYS {
            batch.put(&key(i), &value("l2", i)).expect("put");
            model.insert(key(i), value("l2", i));
        }
        db.write_raw(&mut batch, true).await.expect("write");
        let mut tables = vec![db.flush().await.expect("flush").expect("a table")];
        for from in 0..2 {
            tables = db.compact(from, &tables).await.expect("compact");
        }
        // Every third key again, and a range deletion, in L1.
        let mut batch = Batch::new();
        for i in (0..KEYS).step_by(3) {
            batch.put(&key(i), &value("l1", i)).expect("put");
            model.insert(key(i), value("l1", i));
        }
        batch
            .delete_range(&key(300), &key(330))
            .expect("delete range");
        model.retain(|k, _| !(key(300) <= *k && *k < key(330)));
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[table]).await.expect("compact");
        // Every fifth key again, then every seventh deleted, in two L0 tables.
        let mut batch = Batch::new();
        for i in (0..KEYS).step_by(5) {
            batch.put(&key(i), &value("l0", i)).expect("put");
            model.insert(key(i), value("l0", i));
        }
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
        let mut batch = Batch::new();
        for i in (0..KEYS).step_by(7) {
            batch.delete(&key(i)).expect("delete");
            model.remove(&key(i));
        }
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
        // Every eleventh key again, and a range deletion, in the memtable,
        // which the log brings back on the reopen.
        let mut batch = Batch::new();
        for i in (0..KEYS).step_by(11) {
            batch.put(&key(i), &value("mem", i)).expect("put");
            model.insert(key(i), value("mem", i));
        }
        batch
            .delete_range(&key(450), &key(460))
            .expect("delete range");
        model.retain(|k, _| !(key(450) <= *k && *k < key(460)));
        db.write_raw(&mut batch, true).await.expect("write");
        assert_eq!(contents(&db).await, model, "the layout as written");
        drop(db);
        (env, model)
    }

    async fn reopened(env: &SimEnv) -> roble::Db<SimFs> {
        roble::open_with(env, Path::new("/db"), options())
            .await
            .expect("reopen")
    }

    async fn land(db: &roble::Db<SimFs>, landing: Landing) {
        write(db, |b| match landing {
            Landing::Between => {
                for i in 0..KEYS {
                    b.put(&[key(i), vec![0]].concat(), b"between").expect("put");
                }
            }
            Landing::Newer => {
                for i in 0..KEYS {
                    b.put(&key(i), b"newer").expect("put");
                }
            }
            Landing::Deleted => b.delete_range(b"k", b"l").expect("delete range"),
            Landing::Flushed => {
                for i in (0..KEYS).step_by(2) {
                    b.put(&[key(i), vec![0]].concat(), b"between").expect("put");
                    b.put(&key(i + 1), b"newer").expect("put");
                }
            }
        })
        .await;
        if let Landing::Flushed = landing {
            db.flush().await.expect("flush").expect("a table");
        }
    }

    /// One move, and where it leaves the scan.
    async fn step(scan: &mut Scan<SimFs>, mv: &Move) -> roble::Result<Option<(Vec<u8>, Vec<u8>)>> {
        match mv {
            Move::First => scan.first().await,
            Move::Last => scan.last().await,
            Move::Next => scan.next().await,
            Move::Prev => scan.prev().await,
            Move::SeekGe(k) => scan.seek_ge(k.as_bytes()).await,
            Move::SeekLt(k) => scan.seek_lt(k.as_bytes()).await,
        }?;
        Ok(scan
            .is_valid()
            .then(|| (scan.key().to_vec(), scan.value().to_vec())))
    }

    async fn walked(
        scan: &mut Scan<SimFs>,
        moves: &[Move],
    ) -> roble::Result<Vec<Option<(Vec<u8>, Vec<u8>)>>> {
        let mut seen = Vec::with_capacity(moves.len());
        for mv in moves {
            seen.push(step(scan, mv).await?);
        }
        Ok(seen)
    }

    /// Where each move leaves a scan over `entries`, none of them stepping
    /// off either end.
    fn wanted(entries: &[(Vec<u8>, Vec<u8>)], moves: &[Move]) -> Vec<Option<(Vec<u8>, Vec<u8>)>> {
        let mut at: Option<usize> = None;
        moves
            .iter()
            .map(|mv| {
                let ge = |k: &[u8]| entries.partition_point(|(e, _)| e.as_slice() < k);
                at = match mv {
                    Move::First => (!entries.is_empty()).then_some(0),
                    Move::Last => entries.len().checked_sub(1),
                    Move::Next => at.and_then(|i| (i + 1 < entries.len()).then_some(i + 1)),
                    Move::Prev => at.and_then(|i| i.checked_sub(1)),
                    Move::SeekGe(k) => Some(ge(k.as_bytes())).filter(|&i| i < entries.len()),
                    Move::SeekLt(k) => ge(k.as_bytes()).checked_sub(1),
                };
                assert!(at.is_some(), "the moves are not to step off an end: {mv:?}");
                at.map(|i| entries[i].clone())
            })
            .collect()
    }

    let (env, model) = layered().await;
    // Where L2's tables start. A seek onto one opens it and no other of its
    // level, so the first step back from there has the level open the table
    // before it, and a run across one has it open the next.
    let starts: Vec<String> = {
        let db = reopened(&env).await;
        db.versions()
            .version
            .level(2)
            .iter()
            .map(|t| {
                String::from_utf8(t.smallest_user_key().expect("smallest").to_vec())
                    .expect("an ASCII key")
            })
            .collect()
    };
    assert!(
        starts.len() >= 8,
        "L2 should hold eight tables or more, holds {}",
        starts.len()
    );
    let mut moves = vec![Move::SeekGe(starts[3].clone()), Move::Prev];
    moves.extend(std::iter::repeat_n(Move::Prev, 100));
    moves.extend(std::iter::repeat_n(Move::Next, 250));
    moves.extend([Move::SeekLt(starts[7].clone()), Move::Next]);
    moves.extend(std::iter::repeat_n(Move::Next, 20));
    moves.push(Move::Last);
    moves.extend(std::iter::repeat_n(Move::Prev, 10));
    moves.push(Move::First);
    moves.extend(std::iter::repeat_n(Move::Next, 10));

    let entries: Vec<(Vec<u8>, Vec<u8>)> = model.into_iter().collect();
    let want = wanted(&entries, &moves);
    // The cold moves once, with nothing landing: how many operations they
    // make, and which move makes each.
    let (total, made_by) = {
        let db = reopened(&env).await;
        let mut scan = db.range(..).expect("scan");
        let start = env.sim().ops();
        let mut made_by = Vec::new();
        let mut seen = Vec::with_capacity(moves.len());
        for (i, mv) in moves.iter().enumerate() {
            let before = env.sim().ops();
            seen.push(step(&mut scan, mv).await.expect("a move"));
            made_by.extend(std::iter::repeat_n(i, (env.sim().ops() - before) as usize));
        }
        assert_eq!(seen, want, "the moves, with nothing landing");
        (env.sim().ops() - start, made_by)
    };
    assert!(
        total >= 8,
        "{total} operations of a cold scan are too few to sweep"
    );
    // Every kind of step suspends somewhere, or the sweep is not testing it:
    // a step forwards, a step backwards, and the first step after a turn,
    // which seeks each level again the other way.
    let forward = |mv: &Move| matches!(mv, Move::First | Move::Next | Move::SeekGe(_));
    let turn = |i: usize| {
        matches!(moves[i], Move::Next | Move::Prev)
            && i > 0
            && forward(&moves[i]) != forward(&moves[i - 1])
    };
    for (what, steps) in [
        (
            "a step forwards",
            made_by.iter().any(|&i| matches!(moves[i], Move::Next)),
        ),
        (
            "a step backwards",
            made_by.iter().any(|&i| matches!(moves[i], Move::Prev)),
        ),
        (
            "the first step after a turn",
            made_by.iter().any(|&i| turn(i)),
        ),
    ] {
        assert!(steps, "no operation of {what} to suspend at");
    }

    for landing in [
        Landing::Between,
        Landing::Newer,
        Landing::Deleted,
        Landing::Flushed,
    ] {
        let mut inside = 0;
        for n in 1..=total {
            let (env, _) = layered().await;
            let db = reopened(&env).await;
            let mut scan = db.range(..).expect("scan");
            env.sim().pause_at(n);
            let (seen, (), landed_inside) =
                land_during(walked(&mut scan, &moves), land(&db, landing));
            let seen = seen.unwrap_or_else(|e| {
                panic!("{landing:?} landing at {n} of {total}: a move failed: {e}")
            });
            for (i, (got, expected)) in seen.iter().zip(&want).enumerate() {
                assert_eq!(
                    got.as_ref()
                        .map(|(k, v)| (String::from_utf8_lossy(k), String::from_utf8_lossy(v))),
                    expected
                        .as_ref()
                        .map(|(k, v)| (String::from_utf8_lossy(k), String::from_utf8_lossy(v))),
                    "{landing:?} landing at {n} of {total}: move {i}, {:?}",
                    moves[i]
                );
            }
            if landed_inside {
                inside += 1;
            }
        }
        assert!(
            inside > 2,
            "{landing:?}: the moves should have been caught part way more than twice, were \
             {inside} times of {total}"
        );
    }
}

/// What Pebble's iterator answers over one source, judged against Pebble's
/// own test cases.
///
/// `tests/pebble/iterator` is Pebble's `testdata/iterator` at the pin,
/// unchanged (`tests/pebble/README.md`). Each `define` gives one source's
/// internal keys: sets, deletions and single deletions of a few keys, several
/// versions each. Each `iter seq=N` steps an iterator over it that sees only
/// what is numbered below N, and Pebble prints where each step leaves it.
/// roble's scan picks a key's newest visible version the same way from any
/// source, so the source is built twice, as a table and as the memtable a log
/// replays into, each without what is numbered N or above (as
/// `tests/range_del.rs` reads at a sequence number), and each step has to
/// leave the scan where Pebble's iterator was.
///
/// Every step is judged, the ones from no key included, where roble's scan
/// turns round as Pebble's iterator does (`Scan::next`).
///
/// Skipped: the defines holding a MERGE, which roble refuses (§3), and the
/// one with a merger; the one holding a batch's own entry, which only a scan
/// of an indexed batch reads; and the cases using a prefix seek or a `-limit`
/// step, which roble's scan does not have.
#[compio::test]
async fn roble_steps_through_one_source_as_pebbles_iterator_does() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pebble/iterator");
    let text = std::fs::read_to_string(&path).expect("Pebble's iterator test data");
    let stepped = |step: &String| {
        matches!(
            step.split_whitespace().next(),
            Some(
                "seek-ge" | "seek-lt" | "first" | "last" | "next" | "prev" | "set-bounds" | "stats"
            )
        )
    };
    let edge = |words: &[&str], name: &str| {
        words
            .iter()
            .find_map(|w| w.strip_prefix(name))
            .map(|k| k.as_bytes().to_vec())
    };

    let mut source: Option<Vec<String>> = None;
    // Cases judged, cases skipped for their define and for their steps, and
    // the steps of the judged ones made, counted once for the two sources.
    let (mut judged, mut unheld, mut unstepped, mut made) = (0, 0, 0, 0);
    for case in cases(&text) {
        if case.command.starts_with("define") {
            // A sequence number spelled `b2` is an indexed batch's own entry,
            // which a store's tables and memtable never hold.
            let batched = |l: &String| {
                l.split(':')
                    .next()
                    .and_then(|k| k.rsplit('.').next())
                    .is_some_and(|seq| seq.starts_with('b'))
            };
            let held = !case.command.contains("merger")
                && !case
                    .input
                    .iter()
                    .any(|l| l.contains(".MERGE.") || batched(l));
            source = held.then(|| case.input.clone());
            continue;
        }
        let words: Vec<&str> = case.command.split_whitespace().collect();
        assert_eq!(words[0], "iter", "line {}: {}", case.line, case.command);
        let Some(entries) = &source else {
            unheld += 1;
            continue;
        };
        if !case.input.iter().all(stepped) {
            unstepped += 1;
            continue;
        }
        // With no `seq`, Pebble's driver reads at 0, which sees nothing.
        let below: u64 = edge(&words, "seq=")
            .map(|s| String::from_utf8(s).expect("text").parse().expect("a seq"))
            .unwrap_or(0);
        let (lower, upper) = (edge(&words, "lower="), edge(&words, "upper="));
        let expected: Vec<&str> = case.expected.lines().collect();
        assert!(
            expected.len() == case.input.len() + 1
                && expected.last().is_some_and(|l| l.starts_with("stats:")),
            "line {}: a line for each step and then the stats",
            case.line
        );

        for place in ["L6", "mem"] {
            let lines: Vec<String> = std::iter::once(place.to_string())
                .chain(entries.iter().cloned())
                .collect();
            let groups = lsm::define(&lines).expect("a source without MERGE");
            let (env, dir) = lsm::build(&groups, below, WriterOptions::default()).await;
            let db = roble::open_with(
                &env,
                &dir,
                Options::new()
                    .disable_automatic_compactions(true)
                    .background_tasks(false),
            )
            .await
            .expect("the source opens");
            let range = |lower: &Option<Vec<u8>>, upper: &Option<Vec<u8>>| {
                db.range((
                    lower.as_deref().map_or(Unbounded, Included),
                    upper.as_deref().map_or(Unbounded, Excluded),
                ))
                .expect("scan")
            };
            let mut scan = range(&lower, &upper);
            // Whether the last move went back, as a new iterator's has not.
            let mut back = false;
            for (step, want) in case.input.iter().zip(&expected) {
                let context = format!("line {}, the source in {place}: {step}", case.line);
                let words: Vec<&str> = step.split_whitespace().collect();
                let result = match words.as_slice() {
                    ["stats"] => {
                        assert!(want.starts_with("stats:"), "{context}");
                        continue;
                    }
                    ["next"] => scan.next().await,
                    ["prev"] => scan.prev().await,
                    ["first"] => scan.first().await,
                    ["last"] => scan.last().await,
                    ["seek-ge", k] => scan.seek_ge(k.as_bytes()).await,
                    ["seek-lt", k] => scan.seek_lt(k.as_bytes()).await,
                    ["set-bounds", ..] => {
                        // A new scan stands in, roble's having no bounds to
                        // set. Pebble's iterator is left on no key and still
                        // facing the way it went (`Iterator.invalidate`),
                        // which is where a step from it turns round from, so
                        // a seek below every key turns the new scan that way.
                        scan = range(&edge(&words, "lower="), &edge(&words, "upper="));
                        if back {
                            scan.seek_lt(&[]).await
                        } else {
                            Ok(())
                        }
                    }
                    other => panic!("{context}: a step this runner does not know: {other:?}"),
                };
                result.unwrap_or_else(|e| panic!("{context}: {e}"));
                match words[0] {
                    "next" | "first" | "seek-ge" => back = false,
                    "prev" | "last" | "seek-lt" => back = true,
                    _ => {}
                }
                let got = if scan.is_valid() {
                    format!(
                        "{}: ({}, .)",
                        String::from_utf8_lossy(scan.key()),
                        String::from_utf8_lossy(scan.value())
                    )
                } else {
                    ".".to_string()
                };
                assert_eq!(got, *want, "{context}");
                made += usize::from(place == "L6");
            }
        }
        judged += 1;
    }
    assert_eq!(
        (judged, unheld, unstepped, made),
        (63, 38, 46, 159),
        "the cases judged and skipped for their define and their steps, and the \
         steps made, in {}",
        path.display()
    );
}
