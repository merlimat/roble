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

//! Writes to a database's log with roble, and says what it wrote.
//!
//! Go Pebble then opens the same directory. Nothing roble wrote has been
//! flushed, so every key Pebble reports can only have come out of the log —
//! which means Pebble replaying roble's framing, roble's batch
//! representation, and roble's sequence numbers.
//!
//! `--no-wal` opens the same database in Oxia's configuration, where a write
//! reaches the memtable and nothing else: what Pebble reads back then came
//! through a table and a MANIFEST edit alone. Nothing is written to the log,
//! and the flush retires it, so Pebble opens a directory with no log at all.
//!
//! `--rotate` flushes and then replaces the MANIFEST, so the file Pebble
//! replays is one roble wrote from nothing — every table at every level,
//! described by roble's snapshot edit and named by roble's marker.
//!
//! `--swept` makes the opposite claim, about what roble *removed*: it opens a
//! database and writes nothing at all, leaving only the obsolete files roble
//! collected on the way in. Pebble then has to open a directory roble has
//! deleted from and still find every key.
//!
//! `--created` starts from an empty directory, so every byte Pebble reads —
//! the MANIFEST, both markers, the log, the tables — was written by roble and
//! none of it by Pebble. The other modes all begin from a fixture Pebble
//! built.
//!
//! `--kinds` is handed `db-reads` and writes no keys at all. It compacts the
//! fixture's scripted tables so that roble's output carries `SINGLEDEL`,
//! `DELSIZED` and `SETWITHDEL`, kinds roble reads but never writes itself.
//! Pebble then has to give its original probe answers over that directory,
//! and again after compacting it (`harness/read-probes check`).
//!
//! `--single-delete` creates a database where roble compacts a SingleDelete
//! over the DEL it buries, with two older values below, and Pebble has to
//! compact it and still find the key deleted
//! (`harness/read-probes stays-deleted`).
//!
//! `--large-keys` creates a database of Pebble's `testdata/large_keys` keys,
//! which share a megabyte of prefix: a block holds one or two of them, every
//! index separator and table bound is a megabyte, and the edit naming the
//! tables spans dozens of the MANIFEST's blocks. roble flushes, deletes,
//! compacts with splits between them and rotates the MANIFEST, and Pebble
//! reads the result (`harness/verify-wal`).

use std::path::PathBuf;

#[compio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next().map(PathBuf::from) else {
        eprintln!(
            "usage: wal-replay <database-dir> \
             [--flush|--rotate|--compact|--settle|--no-wal|--swept|--checkpoint|--created|--kinds|--single-delete|--large-keys]"
        );
        std::process::exit(2);
    };
    // With `--flush` the same writes go through a table and a MANIFEST edit
    // instead of staying in the log, so what Pebble reads back tests the
    // other half of the round trip. With `--swept` roble writes nothing and
    // the only change to the directory is what its open deleted.
    let mode = args.next();
    // Its own path: it writes nothing, and what Pebble is asked afterwards is
    // the fixture's probes rather than a list of keys written here.
    if mode.as_deref() == Some("--kinds") {
        kinds_run(&dir).await;
        return;
    }
    if mode.as_deref() == Some("--single-delete") {
        single_delete_run(&dir).await;
        return;
    }
    if mode.as_deref() == Some("--large-keys") {
        large_keys_run(&dir).await;
        return;
    }
    // Its own flag rather than a seventh place in the tuple below: a
    // checkpoint is not another way of writing to this database, it is a
    // second directory written out of it.
    let checkpoint = mode.as_deref() == Some("--checkpoint");
    // Also its own flag: it changes where the database comes from rather than
    // what is done to it, and it is the only mode whose directory starts
    // empty.
    let created = mode.as_deref() == Some("--created");
    let (flush, rotate, compact, settle, no_wal, swept) = match mode.as_deref() {
        None => (false, false, false, false, false, false),
        Some("--flush") => (true, false, false, false, false, false),
        // `--rotate` goes further than `--flush`: the MANIFEST Pebble reads
        // from afterwards is not one Pebble ever wrote a byte of.
        Some("--rotate") => (true, true, false, false, false, false),
        // `--compact` goes further still: the table Pebble reads is one
        // roble merged out of others, with fragmented range deletions and a
        // version edit that deletes as well as adds.
        Some("--compact") => (true, false, true, false, false, false),
        // `--settle` hands the picker the wheel until nothing is past its
        // allowance, so what Pebble opens is a database roble spread across
        // levels by itself.
        Some("--settle") => (true, false, false, true, false, false),
        // `--no-wal` is Oxia's own configuration: nothing reaches the log, so
        // the flush is the only thing that happened.
        Some("--no-wal") => (true, false, false, false, true, false),
        Some("--swept") => (false, false, false, false, false, true),
        // `--checkpoint` writes a second directory out of this one and
        // hands Pebble *that*: hard links to the tables, a MANIFEST roble
        // wrote from nothing, the two markers, and no OPTIONS file at all.
        // The checkpoint flushes on its way, so everything written here is
        // in a table by the time Pebble sees it.
        Some("--checkpoint") => (false, false, false, false, false, false),
        // Flushed, so that what Pebble reads includes a table roble wrote
        // into a directory roble made, named by a MANIFEST roble made.
        Some("--created") => (true, false, false, false, false, false),
        Some(other) => fail(&format!("unknown mode {other}")),
    };

    // Only the swept run compares before with after, and it is the one mode
    // whose directory is certain to exist: `--created` is handed a path that
    // is not there yet, which is the whole point of it.
    let before = if swept { names_in(&dir) } else { Vec::new() };
    // No background tasks: this program does one thing and hands the
    // directory to Pebble, so its flushes and merges are the ones it asks
    // for and nothing else is writing when it exits.
    let mut options = roble::Options::new()
        .wal(if no_wal {
            roble::Wal::Off
        } else {
            roble::Wal::Synced
        })
        .create_if_missing(created)
        .background_tasks(false);
    if settle {
        // Allowances a test-sized database can actually cross, so the picker
        // has something to do.
        options = options.l0_compaction_threshold(2).lbase_max_bytes(4096);
    }
    if compact {
        // Small enough that the merge below splits its output, which is what
        // puts a range deletion across a boundary.
        options = options.target_file_size(4096);
    }
    let db = roble::open_with(&roble::DefaultEnv, &dir, options)
        .await
        .unwrap_or_else(|e| fail(&format!("open {}: {e}", dir.display())));

    if swept {
        swept_run(&db, &dir, &before).await;
        return;
    }

    // The fixture modes all start from a database holding `alpha`, which the
    // delete further down removes. A created one holds nothing, so it is put
    // there and flushed into a table first — otherwise the delete would be a
    // tombstone over nothing and Pebble would agree with it for free.
    if created {
        let mut batch = db.indexed_batch();
        batch
            .put(b"alpha", b"from-nothing")
            .unwrap_or_else(|e| fail(&format!("put: {e}")));
        batch
            .commit()
            .await
            .unwrap_or_else(|e| fail(&format!("commit: {e}")));
        db.flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"));
        println!(
            "roble created a database in {} holding {:?}",
            dir.display(),
            names_in(&dir)
        );
    }

    // Several batches, so the log holds more than one record, and one large
    // enough to span a 32 KiB block — the case where a chunk has to be split
    // and the second chunk's position depends on the first.
    //
    // Written through *indexed* batches, so what Pebble reads back is the
    // representation one of those produces. The index itself never reaches
    // the disk, which is the point: Go Pebble is what says the repr beneath
    // it is unchanged by having an index over it.
    let mut wrote: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    // What Pebble should find deleted: `alpha`, which every mode deletes
    // below, and in `--compact` the key the range deletion hides.
    let mut deleted: Vec<Vec<u8>> = vec![b"alpha".to_vec()];

    let mut batch = db.indexed_batch();
    for i in 0..8 {
        let k = format!("wal-{i:03}").into_bytes();
        let v = format!("value-{i}").into_bytes();
        batch
            .put(&k, &v)
            .unwrap_or_else(|e| fail(&format!("put: {e}")));
        wrote.push((k, v));
    }
    // Read back through itself before it commits, which is what Oxia does
    // and what an index is for.
    let seen = batch
        .get(b"wal-000", roble::Comparison::Equal)
        .await
        .unwrap_or_else(|e| fail(&format!("get through the batch: {e}")));
    if seen.map(|f| f.value).as_deref() != Some(b"value-0".as_slice()) {
        fail("the batch could not read back its own first key");
    }
    batch
        .commit()
        .await
        .unwrap_or_else(|e| fail(&format!("commit: {e}")));

    let mut batch = db.indexed_batch();
    let big_key = b"wal-big".to_vec();
    let big_value = vec![b'x'; 40 * 1024];
    batch
        .put(&big_key, &big_value)
        .unwrap_or_else(|e| fail(&format!("put: {e}")));
    wrote.push((big_key, big_value));
    batch
        .commit()
        .await
        .unwrap_or_else(|e| fail(&format!("commit: {e}")));

    // A delete of a key the tables hold, so Pebble has to apply roble's
    // tombstone and not merely add keys.
    let mut batch = db.indexed_batch();
    batch
        .delete(b"alpha")
        .unwrap_or_else(|e| fail(&format!("delete: {e}")));
    if batch
        .get(b"alpha", roble::Comparison::Equal)
        .await
        .unwrap_or_else(|e| fail(&format!("get through the batch: {e}")))
        .is_some()
    {
        fail("the batch did not read back its own delete");
    }
    batch
        .commit()
        .await
        .unwrap_or_else(|e| fail(&format!("commit: {e}")));

    if flush {
        let table = db
            .flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"));
        println!("roble flushed the memtable to table {table:06}");
    }

    if compact {
        // A key the range deletion below will hide, older than it and two
        // levels down, so that the deletion has something left to hide and
        // goes on into the merge's output, where the split clips it; and
        // `tail`, past the deletion's end in the same table, so that the
        // table is not dropped whole under the deletion first. Everything
        // goes down with them, so the merge below takes only what follows.
        let mut batch = db.indexed_batch();
        for k in [&b"split-5000"[..], b"tail"] {
            batch
                .put(k, b"buried")
                .unwrap_or_else(|e| fail(&format!("put: {e}")));
        }
        batch
            .commit()
            .await
            .unwrap_or_else(|e| fail(&format!("commit: {e}")));
        db.flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"));
        for level in 0..2 {
            let tables: Vec<u64> = db
                .versions()
                .version
                .level(level)
                .iter()
                .map(|t| t.file_num)
                .collect();
            if !tables.is_empty() {
                db.compact(level, &tables)
                    .await
                    .unwrap_or_else(|e| fail(&format!("compact: {e}")));
            }
        }
        wrote.push((b"tail".to_vec(), b"buried".to_vec()));
        deleted.push(b"split-5000".to_vec());

        // A second table over the same keys, so the merge has versions to
        // drop; a range deletion so the output carries a range-deletion
        // block; and enough bulk after it, inside its range, that the output
        // splits with the tombstone across a boundary.
        let mut batch = db.indexed_batch();
        for i in 0..8 {
            let k = format!("wal-{i:03}").into_bytes();
            batch
                .put(&k, b"compacted")
                .unwrap_or_else(|e| fail(&format!("put: {e}")));
            wrote.retain(|(key, _)| key != &k);
            wrote.push((k, b"compacted".to_vec()));
        }
        batch
            .delete_range(b"split-0000", b"split-9999")
            .unwrap_or_else(|e| fail(&format!("delete_range: {e}")));
        let value = vec![b'v'; 200];
        for i in 0..120 {
            let k = format!("split-{i:04}").into_bytes();
            batch
                .put(&k, &value)
                .unwrap_or_else(|e| fail(&format!("put: {e}")));
            wrote.push((k, value.clone()));
        }
        batch
            .commit()
            .await
            .unwrap_or_else(|e| fail(&format!("commit: {e}")));
        db.flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"));

        let l0: Vec<u64> = db
            .versions()
            .version
            .level(0)
            .iter()
            .map(|t| t.file_num)
            .collect();
        let out = db
            .compact(0, &l0)
            .await
            .unwrap_or_else(|e| fail(&format!("compact: {e}")));
        if out.is_empty() {
            fail("the compaction wrote nothing");
        }
        if out.len() < 2 {
            fail("the compaction did not split, so the touching bounds are untested");
        }

        // The shape the version's overlap rule has to accept, and that
        // Pebble has to accept when it opens this directory: two tables of
        // one level meeting at a single user key, the first ending there
        // exclusively because a range deletion was clipped at the boundary.
        let level: Vec<(u64, Vec<u8>, Vec<u8>, bool)> = db
            .versions()
            .version
            .level(1)
            .iter()
            .map(|t| {
                (
                    t.file_num,
                    t.smallest_user_key().expect("smallest").to_vec(),
                    t.largest_user_key().expect("largest").to_vec(),
                    t.largest_is_exclusive().expect("exclusive"),
                )
            })
            .collect();
        let touching = level
            .windows(2)
            .filter(|p| p[0].2 == p[1].1)
            .inspect(|p| {
                if !p[0].3 {
                    fail("two tables share a bound that is not an exclusive sentinel");
                }
            })
            .count();
        if touching == 0 {
            fail("no two outputs met at a key, so the exclusive bound is untested");
        }
        println!(
            "roble compacted {l0:?} into {out:?} at L1, {touching} pair(s) meeting at an \
             exclusive sentinel"
        );
    }

    if settle {
        // More rounds, so there is enough to spread over several levels.
        for round in 0..6 {
            let mut batch = db.indexed_batch();
            for i in 0..16 {
                let k = format!("settle-{:03}", (round * 7 + i) % 40).into_bytes();
                let v = format!("round-{round}").into_bytes();
                batch
                    .put(&k, &v)
                    .unwrap_or_else(|e| fail(&format!("put: {e}")));
                wrote.retain(|(key, _)| key != &k);
                wrote.push((k, v));
            }
            batch
                .commit()
                .await
                .unwrap_or_else(|e| fail(&format!("commit: {e}")));
            db.flush()
                .await
                .unwrap_or_else(|e| fail(&format!("flush: {e}")));

            let mut ran = 0;
            while db.pick().is_some() {
                db.compact_once()
                    .await
                    .unwrap_or_else(|e| fail(&format!("compact_once: {e}")));
                ran += 1;
                if ran > 50 {
                    fail("the picker never settled");
                }
            }
        }
        let spread: Vec<(u32, usize)> = db
            .versions()
            .version
            .levels()
            .map(|(l, t)| (l, t.len()))
            .filter(|(_, n)| *n > 0)
            .collect();
        if spread.len() < 2 {
            fail("the picker left everything in one level, so this proves nothing");
        }
        println!("roble compacted until it settled; levels are {spread:?}");
    }

    if no_wal {
        let logs = names_in(&dir)
            .into_iter()
            .filter(|n| n.ends_with(".log"))
            .collect::<Vec<_>>();
        println!(
            "roble wrote with the WAL off, and its flush retired the log; the logs left are {logs:?}"
        );
    }

    if rotate {
        let manifest = db
            .rotate_manifest()
            .await
            .unwrap_or_else(|e| fail(&format!("rotate: {e}")));
        db.remove_obsolete_files()
            .await
            .unwrap_or_else(|e| fail(&format!("sweep: {e}")));
        println!("roble rotated the MANIFEST to {manifest}, written from nothing");
    }

    // The directory Pebble is going to be handed, which for `--checkpoint`
    // is not this one.
    let at = if checkpoint {
        let at = dir.with_file_name("checkpointed");
        db.checkpoint(&at)
            .await
            .unwrap_or_else(|e| fail(&format!("checkpoint: {e}")));
        println!(
            "roble checkpointed {} into {}, which holds {:?}",
            dir.display(),
            at.display(),
            names_in(&at)
        );
        at
    } else {
        dir.clone()
    };

    // What Pebble should find, in the format its reader prints.
    let mut out = String::new();
    for (k, v) in &wrote {
        out.push_str(&format!("{} {}\n", hex(k), hex(v)));
    }
    for k in &deleted {
        out.push_str(&format!("deleted {}\n", hex(k)));
    }
    std::fs::write(at.join("roble-wrote.txt"), out)
        .unwrap_or_else(|e| fail(&format!("write the expectation: {e}")));

    println!(
        "roble wrote {} keys and {} deletes to {} ({})",
        wrote.len(),
        deleted.len(),
        dir.display(),
        if flush { "flushed" } else { "log only" }
    );
}

/// Opens and deletes, and nothing else.
///
/// What this hands Pebble is a directory roble has removed files from: a log
/// the MANIFEST has moved past, which Pebble had kept to recycle. The
/// expectation is every key roble can still read, so Pebble reading the same
/// set is the claim — that collecting those files took nothing with them.
async fn swept_run<F: roble::Fs>(db: &roble::Db<F>, dir: &PathBuf, before: &[String]) {
    let after = names_in(dir);
    let gone: Vec<&String> = before.iter().filter(|n| !after.contains(n)).collect();
    if gone.is_empty() {
        fail("roble deleted nothing, so there is nothing for Pebble to miss");
    }

    let mut scan = db.range(..).unwrap_or_else(|e| fail(&format!("scan: {e}")));
    scan.first()
        .await
        .unwrap_or_else(|e| fail(&format!("first: {e}")));
    let mut out = String::new();
    let mut keys = 0;
    while scan.is_valid() {
        out.push_str(&format!("{} {}\n", hex(scan.key()), hex(scan.value())));
        keys += 1;
        scan.next()
            .await
            .unwrap_or_else(|e| fail(&format!("next: {e}")));
    }
    if keys == 0 {
        fail("the database holds no keys, so this proves nothing");
    }
    std::fs::write(dir.join("roble-wrote.txt"), out)
        .unwrap_or_else(|e| fail(&format!("write the expectation: {e}")));

    println!(
        "roble opened {} and collected {gone:?}, leaving {keys} keys",
        dir.display()
    );
}

/// Compacts `db-reads` until roble's own output holds the kinds it never
/// writes itself.
///
/// The steps are `tests/read.rs`'s
/// (`compacting_what_go_pebble_wrote_changes_none_of_its_answers`), which
/// says why each is needed. In short: the Sets go to L2 first, in one table
/// spanning `s0` to `u2`, so that the tables holding `SINGLEDEL s0`,
/// `DELSIZED t0` and `SETWITHDEL t1` compact into L1 with something below
/// each to hide. A compaction keeps such a deletion, so roble writes it.
async fn kinds_run(dir: &PathBuf) {
    let options = roble::Options::new()
        .disable_automatic_compactions(true)
        .background_tasks(false);
    let db = roble::open_with(&roble::DefaultEnv, dir, options)
        .await
        .unwrap_or_else(|e| fail(&format!("open {}: {e}", dir.display())));

    let spanning = |smallest: &[u8], largest: &[u8]| -> Vec<u64> {
        let mut found: Vec<u64> = db
            .versions()
            .version
            .level(0)
            .iter()
            .filter(|t| {
                t.smallest_user_key().ok() == Some(smallest)
                    && t.largest_user_key().ok() == Some(largest)
            })
            .map(|t| t.file_num)
            .collect();
        found.sort_unstable();
        found
    };
    let (s, t, u) = (
        spanning(b"s0", b"s1"),
        spanning(b"s1", b"t1"),
        spanning(b"u0", b"u2"),
    );
    let ([sets, singledels], [kinds], [u_sets, _]) = (&s[..], &t[..], &u[..]) else {
        fail(&format!(
            "{} is not db-reads as this mode knows it: {s:?} {t:?} {u:?}",
            dir.display()
        ));
    };

    let compact = async |level: u32, tables: &[u64]| -> Vec<u64> {
        db.compact(level, tables)
            .await
            .unwrap_or_else(|e| fail(&format!("compact L{level} {tables:?}: {e}")))
    };
    let low = [compact(0, &[*sets]).await, compact(0, &[*u_sets]).await].concat();
    let below = compact(1, &low).await;
    if below.len() != 1 {
        fail(&format!("one L2 table should span s0 to u2, got {below:?}"));
    }
    let out = compact(0, &[*singledels, *kinds]).await;

    let mut written = String::new();
    for n in &out {
        let bytes = std::fs::read(dir.join(format!("{n:06}.sst")))
            .unwrap_or_else(|e| fail(&format!("read table {n:06}: {e}")));
        written.push_str(
            &roble::roble_format::dump_table(&bytes)
                .unwrap_or_else(|e| fail(&format!("dump table {n:06}: {e}"))),
        );
    }
    for (entry, kind) in [
        ("singledel 7330", "SINGLEDEL"),
        ("delsized 7430", "DELSIZED"),
        ("setwithdel 7431", "SETWITHDEL"),
        // s1's Set buried its SINGLEDEL, with the first Set still in L2.
        ("setwithdel 7331", "SETWITHDEL over a buried SINGLEDEL"),
    ] {
        if !written.contains(entry) {
            fail(&format!(
                "roble's output does not carry {kind}, so this proves nothing"
            ));
        }
    }
    println!(
        "roble compacted db-reads so that its tables {out:?} carry SINGLEDEL, DELSIZED and \
         SETWITHDEL over the Sets it moved to L2 ({below:?})"
    );
}

/// Creates a database in which roble compacts a SingleDelete over the DEL it
/// buries, with two older values of the key in deeper levels.
///
/// `k` is Set to `a` (settled to L3), Set to `b` (L2), deleted, Set to `d`,
/// and SingleDeleted — a history Pebble allows a SingleDelete on, since `k`
/// was Set once since its last Delete. roble compacts the last three into
/// one L1 table, and must write `k` there as a DEL: left a SINGLEDEL, Pebble's
/// next compaction would let it cancel `b` alone and bring `a` back.
/// `tests/compact.rs` pins the kind; this hands Pebble the directory
/// (`harness/read-probes stays-deleted`).
async fn single_delete_run(dir: &PathBuf) {
    use roble::roble_format::batch::Batch;

    let options = roble::Options::new()
        .create_if_missing(true)
        .disable_automatic_compactions(true)
        .background_tasks(false);
    let db = roble::open_with(&roble::DefaultEnv, dir, options)
        .await
        .unwrap_or_else(|e| fail(&format!("create {}: {e}", dir.display())));

    let flush = async |batch: &mut Batch| -> u64 {
        db.write_raw(batch, true)
            .await
            .unwrap_or_else(|e| fail(&format!("write: {e}")));
        db.flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"))
    };
    let compact = async |level: u32, tables: &[u64]| -> Vec<u64> {
        db.compact(level, tables)
            .await
            .unwrap_or_else(|e| fail(&format!("compact L{level} {tables:?}: {e}")))
    };
    let put = |key: &[u8], value: &[u8]| -> Batch {
        let mut batch = Batch::new();
        batch
            .put(key, value)
            .unwrap_or_else(|e| fail(&format!("put: {e}")));
        batch
    };

    for (value, level) in [(&b"a"[..], 3), (b"b", 2)] {
        let mut tables = vec![flush(&mut put(b"k", value)).await];
        for from in 0..level {
            tables = compact(from, &tables).await;
        }
    }
    let mut deleted = Batch::new();
    deleted
        .delete(b"k")
        .unwrap_or_else(|e| fail(&format!("delete: {e}")));
    let mut single = Batch::new();
    single
        .single_delete(b"k")
        .unwrap_or_else(|e| fail(&format!("single_delete: {e}")));
    let l0 = vec![
        flush(&mut deleted).await,
        flush(&mut put(b"k", b"d")).await,
        flush(&mut single).await,
    ];
    let out = compact(0, &l0).await;

    let [table] = &out[..] else {
        fail(&format!("one L1 table was expected, got {out:?}"));
    };
    let bytes = std::fs::read(dir.join(format!("{table:06}.sst")))
        .unwrap_or_else(|e| fail(&format!("read table {table:06}: {e}")));
    let dump = roble::roble_format::dump_table(&bytes)
        .unwrap_or_else(|e| fail(&format!("dump table {table:06}: {e}")));
    let entries: Vec<&str> = dump.lines().filter(|l| l.starts_with("entry ")).collect();
    if entries.len() != 1 || !entries[0].contains(" del 6b") {
        fail(&format!(
            "roble should have written k as a DEL over what it buried, wrote {entries:?}"
        ));
    }
    println!(
        "roble compacted a SingleDelete of k over the DEL it buried into table {table:06} as a \
         DEL, with k's first two values below it in L2 and L3"
    );
}

/// Writes Pebble's large keys through every structure they stretch, and says
/// what Pebble should find (`tests/large_keys.rs` holds the same keys to a
/// `BTreeMap`).
async fn large_keys_run(dir: &PathBuf) {
    use roble::roble_format::batch::Batch;

    let mut prefix = vec![b'a'];
    prefix.resize(1_000_001, b'p');
    let large = |word: &str| [prefix.clone(), word.as_bytes().to_vec()].concat();
    let words = [
        "arition",
        "alling",
        "eal",
        "ellate",
        "endectomy",
        "etizers",
        "etizing",
        "laude",
        "lauding",
        "le",
        "les",
        "letini",
        "letinis",
        "lebottomjeans",
        "lication",
        "ly",
        "lying",
        "ollo",
        "raisal",
        "raisals",
        "raiser",
        "raisers",
        "raising",
        "rentice",
        "rentices",
        "renticing",
        "roval",
        "rovals",
        "rove",
    ];

    let options = roble::Options::new()
        .create_if_missing(true)
        .disable_automatic_compactions(true)
        .background_tasks(false)
        .target_file_size(4_000_000);
    let db = roble::open_with(&roble::DefaultEnv, dir, options)
        .await
        .unwrap_or_else(|e| fail(&format!("create {}: {e}", dir.display())));
    let commit = async |batch: &mut Batch| {
        db.write_raw(batch, true)
            .await
            .unwrap_or_else(|e| fail(&format!("write: {e}")));
        db.flush()
            .await
            .unwrap_or_else(|e| fail(&format!("flush: {e}")))
            .unwrap_or_else(|| fail("flush wrote nothing"));
    };

    let mut model = std::collections::BTreeMap::new();
    let mut batch = Batch::new();
    for word in words {
        batch
            .put(&large(word), b"value")
            .unwrap_or_else(|e| fail(&format!("put: {e}")));
        model.insert(large(word), b"value".to_vec());
    }
    commit(&mut batch).await;

    let mut deleted = Vec::new();
    let mut batch = Batch::new();
    batch
        .put(&large("eal"), b"again")
        .unwrap_or_else(|e| fail(&format!("put: {e}")));
    model.insert(large("eal"), b"again".to_vec());
    for word in ["le", "rove", "arition"] {
        batch
            .delete(&large(word))
            .unwrap_or_else(|e| fail(&format!("delete: {e}")));
        model.remove(&large(word));
        deleted.push(large(word));
    }
    batch
        .delete_range(&large("lication"), &large("raisal"))
        .unwrap_or_else(|e| fail(&format!("delete_range: {e}")));
    let (lo, hi) = (large("lication"), large("raisal"));
    deleted.extend(model.keys().filter(|k| lo <= **k && **k < hi).cloned());
    model.retain(|k, _| !(lo <= *k && *k < hi));
    commit(&mut batch).await;

    let l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    let l1 = db
        .compact(0, &l0)
        .await
        .unwrap_or_else(|e| fail(&format!("compact into L1: {e}")));
    if l1.len() < 2 {
        fail(&format!(
            "the merge did not split between megabyte keys: {l1:?}"
        ));
    }
    let l2 = db
        .compact(1, &l1)
        .await
        .unwrap_or_else(|e| fail(&format!("compact into L2: {e}")));
    let manifest = db
        .rotate_manifest()
        .await
        .unwrap_or_else(|e| fail(&format!("rotate: {e}")));
    db.remove_obsolete_files()
        .await
        .unwrap_or_else(|e| fail(&format!("sweep: {e}")));

    let mut out = String::new();
    for (k, v) in &model {
        out.push_str(&format!("{} {}\n", hex(k), hex(v)));
    }
    for k in &deleted {
        out.push_str(&format!("deleted {}\n", hex(k)));
    }
    std::fs::write(dir.join("roble-wrote.txt"), out)
        .unwrap_or_else(|e| fail(&format!("write the expectation: {e}")));
    println!(
        "roble wrote {} megabyte keys and deleted {} into tables {l2:?} at L2, named by {manifest}",
        model.len(),
        deleted.len()
    );
}

/// What the directory holds, by name.
fn names_in(dir: &PathBuf) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| fail(&format!("read {}: {e}", dir.display())))
        .map(|e| {
            e.unwrap_or_else(|e| fail(&format!("entry: {e}")))
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn fail(message: &str) -> ! {
    eprintln!("wal-replay: {message}");
    std::process::exit(1);
}
