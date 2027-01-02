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

//! Removing a database.
//!
//! The thing worth testing is not that files go — one `remove` per name does
//! that — but what is left afterwards: nothing that a later open would try to
//! replay, no reader still holding bytes the filesystem could reclaim, and no
//! table written by a flush nobody asked for.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::task::{Context, Waker};

use roble::sim::{SimEnv, SimFs};
use roble::{Caches, Comparison, Db, Disk, Fs, Options, Wal, WriteBuf};
use roble::{DEFAULT_BLOCK_BYTES, DEFAULT_OPEN_TABLES};
use roble_format::batch::Batch;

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

/// What the directory holds, sorted.
async fn listing(fs: &SimFs, dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs
        .list(dir)
        .await
        .expect("list")
        .iter()
        .map(|e| e.name.to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[compio::test]
async fn destroy_removes_every_file_the_database_had() {
    let (env, dir) = load("db-reads").await;
    let db = roble::open(&env, &dir).await.expect("open");

    let before = listing(env.sim(), &dir).await;
    assert!(
        before.iter().any(|n| n.starts_with("LOCK")),
        "the open store should have taken a lock file: {before:?}"
    );

    let mut removed = db.destroy().await.expect("destroy");
    removed.sort();
    assert_eq!(
        removed, before,
        "destroy should name every file that was there, LOCK included"
    );
    assert!(
        listing(env.sim(), &dir).await.is_empty(),
        "and leave none of them"
    );
}

#[compio::test]
async fn destroy_does_not_flush_what_was_still_in_the_memtable() {
    // Oxia's `Delete` goes through `Close`, which flushes; a table written
    // and then removed in the same call is work for nobody.
    let (env, dir) = load("db-reads").await;
    let db = roble::open(&env, &dir).await.expect("open");

    let mut batch = Batch::new();
    batch.put(b"/unflushed", b"v").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");

    let before = listing(env.sim(), &dir).await;
    let mut removed = db.destroy().await.expect("destroy");
    removed.sort();
    assert_eq!(
        removed, before,
        "nothing should have been written between the listing and the removal"
    );
}

#[compio::test]
async fn a_destroyed_directory_is_not_a_database_any_more() {
    // What a destroy has to leave behind is a directory indistinguishable
    // from one that never held a database: the lock released, and nothing a
    // replay could find. roble cannot create a database from nothing — an
    // `open` reads `marker.format-version.*` and refuses without it (§6) —
    // so the statement is that both directories are refused in the same
    // words, rather than that the empty one opens.
    let (env, dir) = load("db-reads").await;
    let db = roble::open(&env, &dir).await.expect("open");
    db.destroy().await.expect("destroy");

    let destroyed = roble::open(&env, &dir)
        .await
        .expect_err("a destroyed directory is not a database");

    let empty = PathBuf::from("/never-used");
    env.sim().mkdir_all(&empty).await.expect("mkdir");
    let fresh = roble::open(&env, &empty)
        .await
        .expect_err("nor is an empty one");

    assert_eq!(
        destroyed.to_string(),
        fresh.to_string(),
        "a destroyed database should be refused exactly as an empty directory is"
    );
}

#[compio::test]
async fn destroy_lets_go_of_the_table_readers() {
    // A reader is an open file, and no filesystem reclaims the bytes of one.
    // A destroy that left the table cache holding readers would free the
    // names and not the space.
    let (env, dir) = load("db-reads").await;
    let caches: Caches<SimFs> = Caches::new(DEFAULT_OPEN_TABLES, DEFAULT_BLOCK_BYTES);
    let db = roble::open_with(&env, &dir, Options::new().caches(caches.clone()))
        .await
        .expect("open");

    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    drop(scan);
    assert!(
        caches.tables_held() > 0,
        "reading should have left tables in the cache"
    );

    db.destroy().await.expect("destroy");
    assert_eq!(
        caches.tables_held(),
        0,
        "and a destroy should have let go of every one of them"
    );
}

#[compio::test]
async fn destroy_leaves_a_subdirectory_alone() {
    // On a real filesystem, which is the only one that reports directories at
    // all: `SimFs::list` returns files and nothing else, so this is the one
    // place the check can be made. The fixture is copied in with `std::fs`
    // because an `open` cannot make a database, only find one.
    let tmp = tempfile::tempdir().expect("temp dir");
    let dir = tmp.path().join("db");
    std::fs::create_dir(&dir).expect("mkdir");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/db-reads");
    for entry in std::fs::read_dir(&src).expect("read fixture") {
        let entry = entry.expect("entry");
        std::fs::copy(entry.path(), dir.join(entry.file_name())).expect("copy");
    }
    let db = roble::open(&roble::DefaultEnv, &dir).await.expect("open");

    let kept = dir.join("not-a-database-file");
    std::fs::create_dir(&kept).expect("mkdir");
    std::fs::write(kept.join("inside"), b"x").expect("write");

    let removed = db.destroy().await.expect("destroy");
    assert!(
        !removed.iter().any(|n| n == "not-a-database-file"),
        "a directory is not a file this call removes: {removed:?}"
    );
    assert!(kept.join("inside").exists(), "and it should still be there");

    let left: Vec<String> = std::fs::read_dir(&dir)
        .expect("read dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        left,
        vec!["not-a-database-file".to_string()],
        "everything else should be gone, and the directory itself should stay"
    );
}

#[compio::test]
async fn a_destroyed_database_stays_gone_after_a_crash() {
    // A removal lasts once its directory is synced after it, and a crash
    // before that brings the names back. An obsolete file that comes back is
    // swept again, but a database that comes back is a shard the node was
    // told to forget, holding data it would open and serve. So a destroy
    // syncs the directory once its files are gone, and a crash after it finds
    // nothing there.
    let (env, dir) = load("db-reads").await;
    let db = roble::open(&env, &dir).await.expect("open");
    db.destroy().await.expect("destroy");
    env.sim().crash();

    assert!(
        listing(env.sim(), &dir).await.is_empty(),
        "a crash brought back files of the destroyed database: {:?}",
        listing(env.sim(), &dir).await
    );
    roble::open(&env, &dir)
        .await
        .expect_err("a destroyed directory is not a database, after a crash either");
}

/// Every file of `fs` under `dir`, with the bytes a crash leaves it.
async fn durable(fs: &SimFs, dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    for name in listing(fs, dir).await {
        let bytes = fs.durable(&dir.join(&name)).expect("a file that is listed");
        files.insert(name, bytes);
    }
    files
}

/// A filesystem holding `files`, all of them durable.
async fn holding(files: &BTreeMap<String, Vec<u8>>, dir: &Path) -> SimEnv {
    let env = SimEnv::new();
    let fs = env.sim();
    fs.mkdir_all(dir).await.expect("mkdir");
    for (name, bytes) in files {
        let disk = fs.create(&dir.join(name)).await.expect("create");
        let (result, _) = disk.write(WriteBuf::new(bytes.clone()), 0, ()).await;
        result.expect("write");
        disk.sync(()).await.expect("sync");
        disk.close().await.expect("close");
    }
    fs.sync_dir(dir).await.expect("sync dir");
    fs.sync_dir(Path::new("/")).await.expect("sync dir");
    env
}

/// The file Oxia keeps of its own beside a database.
const THEIRS: &str = "oxia-key-encoding-format";

/// More operations than any destroy here has.
const MANY: u64 = 60;

/// The store a destroy is called on.
#[derive(Clone, Copy, Debug)]
struct Case {
    wal: Wal,
    /// Whether its first key was flushed to a table.
    flushed: bool,
    since: Since,
}

/// What the store did since its database was created.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Since {
    /// Nothing: its MANIFEST is the one the creation wrote.
    Created,
    /// It was opened again, which moves it to another.
    Reopened,
    /// It was opened again with a `CURRENT` file there.
    ReopenedBesideCurrent,
    /// A rotation failed with its marker in place, perhaps not durably. The
    /// store goes on counting from before it.
    RotationFailed,
}

fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for wal in [Wal::Synced, Wal::Off] {
        for flushed in [true, false] {
            for since in [
                Since::Created,
                Since::Reopened,
                Since::ReopenedBesideCurrent,
                Since::RotationFailed,
            ] {
                cases.push(Case {
                    wal,
                    flushed,
                    since,
                });
            }
        }
    }
    cases
}

impl Case {
    /// Without background tasks: a destroy waits for them to end, and the one
    /// poll that [`Case::stopped`] gives it would stop there, before any
    /// operation.
    fn options(self) -> Options<SimFs> {
        Options::new()
            .create_if_missing(true)
            .background_tasks(false)
            .wal(self.wal)
    }

    async fn open(self, env: &SimEnv, dir: &Path) -> roble::Result<Db<SimFs>> {
        roble::open_with(env, dir, self.options()).await
    }

    /// The keys of the database that were made durable.
    fn keys(self) -> &'static [&'static [u8]] {
        match (self.wal, self.flushed) {
            (Wal::Off, false) => &[],
            (Wal::Off, true) => &[b"first"],
            _ => &[b"first", b"second"],
        }
    }

    async fn store(self, env: &SimEnv, dir: &Path) -> Db<SimFs> {
        let fs: &SimFs = env.sim();
        let mut db = self.open(env, dir).await.expect("create");
        db.put(b"first", b"v").await.expect("put");
        if self.flushed {
            db.flush().await.expect("flush");
        }
        db.put(b"second", b"v").await.expect("put");
        fs.create(&dir.join(THEIRS)).await.expect("create");
        if self.since == Since::ReopenedBesideCurrent {
            fs.create(&dir.join("CURRENT")).await.expect("create");
        }
        fs.sync_dir(dir).await.expect("sync dir");
        match self.since {
            Since::Created => {}
            Since::Reopened | Since::ReopenedBesideCurrent => {
                drop(db);
                db = self.open(env, dir).await.expect("open");
            }
            Since::RotationFailed => {
                let before = fs.ops();
                db.rotate_manifest().await.expect("rotate");
                // The last is the sync of the directory, after the marker.
                fs.fail_at(fs.ops() - before);
                db.rotate_manifest().await.expect_err("the sync failed");
                fs.stop_failing();
                let names = listing(fs, dir).await;
                assert!(
                    names.contains(&format!(
                        "marker.manifest.000003.MANIFEST-{:06}",
                        db.versions().next_file_num
                    )),
                    "the failed rotation left no marker: {names:?}"
                );
            }
        }
        db
    }

    /// Runs a destroy that stops at operation `n`, and says whether there was
    /// one.
    async fn stopped(self, env: &SimEnv, dir: &Path, stop: Stop, n: u64) -> bool {
        let db = self.store(env, dir).await;
        let fs = env.sim();
        match stop {
            Stop::Failure => {
                fs.fail_at(n);
                let stopped = db.destroy().await.is_err();
                fs.stop_failing();
                stopped
            }
            Stop::Kill => {
                let before = fs.ops();
                fs.pause_at(n);
                let mut destroy = std::pin::pin!(db.destroy());
                let mut cx = Context::from_waker(Waker::noop());
                let stopped = destroy.as_mut().poll(&mut cx).is_pending();
                if stopped {
                    assert_eq!(fs.ops(), before + n - 1, "stopped elsewhere");
                }
                stopped
            }
        }
    }

    /// What is left opens as the whole database or an empty one, takes a write
    /// that the next open finds, and can be destroyed. Says whether the
    /// database's keys were there.
    async fn finishes(self, env: &SimEnv, dir: &Path, when: &str) -> bool {
        let fs = env.sim();
        let theirs = listing(fs, dir).await.iter().any(|n| n == THEIRS);
        let db = self
            .open(env, dir)
            .await
            .unwrap_or_else(|e| panic!("{when}: {e}"));
        let mut found = Vec::new();
        for key in [&b"first"[..], b"second"] {
            if db.get(key, Comparison::Equal).await.expect("get").is_some() {
                found.push(key);
            }
        }
        assert!(
            found.is_empty() || found == self.keys(),
            "{when}: a part of the database is left: {found:?}"
        );
        db.put(b"new", b"v").await.expect("put");
        if self.wal == Wal::Off {
            db.flush().await.expect("flush");
        }
        drop(db);
        assert_eq!(
            listing(fs, dir).await.iter().any(|n| n == THEIRS),
            theirs,
            "{when}: the open took the caller's file"
        );

        let db = self
            .open(env, dir)
            .await
            .unwrap_or_else(|e| panic!("{when}, opened again: {e}"));
        for key in [&b"first"[..], b"second", b"new"] {
            let there = db.get(key, Comparison::Equal).await.expect("get").is_some();
            let expected = key == b"new" || found.contains(&key);
            assert_eq!(there, expected, "{when}: {}", key.escape_ascii());
        }
        db.destroy()
            .await
            .unwrap_or_else(|e| panic!("{when}, destroyed again: {e}"));
        assert!(listing(fs, dir).await.is_empty(), "{when}");
        !found.is_empty()
    }
}

/// How a destroy stops short of an operation.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// The operation fails.
    Failure,
    /// The process dies.
    Kill,
}

#[compio::test]
async fn a_destroy_that_stopped_is_finished_by_the_next() {
    let dir = PathBuf::from("/db");
    for case in cases() {
        for stop in [Stop::Failure, Stop::Kill] {
            let (mut whole, mut empty) = (0, 0);
            for n in 1.. {
                assert!(n < MANY, "{case:?}: the destroy never gets to its end");
                let env = SimEnv::new();
                if !case.stopped(&env, &dir, stop, n).await {
                    break;
                }
                let when = format!("{case:?}, {stop:?} at operation {n}");
                match case.finishes(&env, &dir, &when).await {
                    true => whole += 1,
                    false => empty += 1,
                }
            }
            assert!(empty > 0, "{case:?}, {stop:?}: never empty");
            assert_eq!(whole > 0, !case.keys().is_empty(), "{case:?}, {stop:?}");
        }
    }
}

/// A crash keeps any part of what was not synced, not all of it or none: each
/// name made or removed since the directory's last sync may be there or not.
#[compio::test]
async fn a_destroy_that_a_crash_stopped_is_finished_by_the_next() {
    let dir = PathBuf::from("/db");
    for case in cases() {
        let mut tried = BTreeSet::new();
        let (mut whole, mut empty) = (0, 0);
        for n in 1.. {
            assert!(n < MANY, "{case:?}: the destroy never gets to its end");
            let env = SimEnv::new();
            if !case.stopped(&env, &dir, Stop::Kill, n).await {
                break;
            }
            let after = durable(env.sim(), &dir).await;
            env.sim().crash();
            let before = durable(env.sim(), &dir).await;
            let unsure: Vec<&String> = before
                .keys()
                .filter(|name| !after.contains_key(*name))
                .chain(after.keys().filter(|name| !before.contains_key(*name)))
                .collect();

            assert!(unsure.len() <= 12, "too many to try: {unsure:?}");
            for kept in 0..1u32 << unsure.len() {
                let mut files = before.clone();
                files.extend(after.clone());
                for (i, name) in unsure.iter().enumerate() {
                    if kept & (1 << i) == 0 {
                        files.remove(*name);
                    }
                }
                // A file may be empty at one stop and written at the next.
                if tried.insert(files.clone()) {
                    let env = holding(&files, &dir).await;
                    let names: Vec<&String> = files.keys().collect();
                    let when = format!("{case:?}, crash at operation {n}, {names:?}");
                    match case.finishes(&env, &dir, &when).await {
                        true => whole += 1,
                        false => empty += 1,
                    }
                }
            }
        }
        assert!(empty > 0, "{case:?}: never empty");
        assert_eq!(whole > 0, !case.keys().is_empty(), "{case:?}");
    }
}

/// More operations than an open here has, creation and sweep included.
const LONG: u64 = 4 * MANY;

/// The directory a destroy leaves when it stops once its marker is gone: a
/// MANIFEST that nothing names, beside the lock and the caller's file.
async fn left_without_a_marker(case: Case, dir: &Path) -> BTreeMap<String, Vec<u8>> {
    for n in 1..MANY {
        let env = SimEnv::new();
        assert!(
            case.stopped(&env, dir, Stop::Failure, n).await,
            "the destroy never stops without a marker"
        );
        let left = durable(env.sim(), dir).await;
        if !left.keys().any(|name| name.starts_with("marker.")) {
            assert!(
                left.keys().any(|name| name.starts_with("MANIFEST-")),
                "no MANIFEST is left: {left:?}"
            );
            return left;
        }
    }
    panic!("the destroy never stops without a marker");
}

/// Opens the store with a stop at operation `n`, and says whether the open
/// stopped there.
async fn opened_short(case: Case, env: &SimEnv, dir: &Path, stop: Stop, n: u64) -> bool {
    let fs = env.sim();
    match stop {
        Stop::Failure => {
            fs.fail_at(n);
            let stopped = case.open(env, dir).await.is_err();
            fs.stop_failing();
            stopped
        }
        Stop::Kill => {
            let before = fs.ops();
            fs.pause_at(n);
            let mut open = std::pin::pin!(case.open(env, dir));
            let mut cx = Context::from_waker(Waker::noop());
            let stopped = open.as_mut().poll(&mut cx).is_pending();
            if stopped {
                assert_eq!(fs.ops(), before + n - 1, "stopped elsewhere");
            }
            stopped
        }
    }
}

/// Every directory a crash now may leave: each name made or removed since the
/// directory's last sync is there or is not.
async fn crashed(fs: &SimFs, dir: &Path) -> Vec<BTreeMap<String, Vec<u8>>> {
    let after = durable(fs, dir).await;
    fs.crash();
    let before = durable(fs, dir).await;
    let unsure: Vec<&String> = before
        .keys()
        .filter(|name| !after.contains_key(*name))
        .chain(after.keys().filter(|name| !before.contains_key(*name)))
        .collect();
    assert!(unsure.len() <= 12, "too many to try: {unsure:?}");
    let mut all = before.clone();
    all.extend(after.clone());
    (0..1u32 << unsure.len())
        .map(|kept| {
            let mut files = all.clone();
            for (i, name) in unsure.iter().enumerate() {
                if kept & (1 << i) == 0 {
                    files.remove(*name);
                }
            }
            files
        })
        .collect()
}

/// The open that follows a stopped destroy may stop as well. Where the destroy
/// left no marker, that open is a creation, beside a MANIFEST no creation
/// writes: wherever it stops, the open after it has to take the directory. The
/// same where a creation has stopped there before, with its format marker.
#[compio::test]
async fn a_creation_that_stops_beside_what_a_destroy_left_is_finished_too() {
    let dir = PathBuf::from("/db");
    let case = Case {
        wal: Wal::Synced,
        flushed: false,
        since: Since::Created,
    };
    let left = left_without_a_marker(case, &dir).await;
    let mut marked = left.clone();
    marked.insert("marker.format-version.000001.016".to_string(), Vec::new());

    for left in [left, marked] {
        for n in 1.. {
            assert!(n < LONG, "the open never gets to its end");
            let env = holding(&left, &dir).await;
            if !opened_short(case, &env, &dir, Stop::Failure, n).await {
                break;
            }
            let when = format!("the creation failed at operation {n}");
            case.finishes(&env, &dir, &when).await;
        }

        let mut tried = BTreeSet::new();
        for n in 1.. {
            assert!(n < LONG, "the open never gets to its end");
            let env = holding(&left, &dir).await;
            if !opened_short(case, &env, &dir, Stop::Kill, n).await {
                break;
            }
            for files in crashed(env.sim(), &dir).await {
                if tried.insert(files.clone()) {
                    let env = holding(&files, &dir).await;
                    let names: Vec<&String> = files.keys().collect();
                    let when = format!("the creation crashed at operation {n}, {names:?}");
                    case.finishes(&env, &dir, &when).await;
                }
            }
        }
    }
}

/// A destroy is how a full disk gets room, so one that finds none for the
/// MANIFEST or the marker that empty the database removes the files all the
/// same. No room anywhere else is a failure like any other.
#[compio::test]
async fn a_destroy_with_no_room_to_empty_the_database_removes_it_all_the_same() {
    let dir = PathBuf::from("/db");
    for case in cases() {
        let mut fell_back = 0;
        for n in 1.. {
            assert!(n < MANY, "{case:?}: the destroy never gets to its end");
            let env = SimEnv::new();
            let db = case.store(&env, &dir).await;
            let fs = env.sim();
            let held = listing(fs, &dir).await;
            let before = fs.ops();
            fs.fill_at(n);
            let removed = db.destroy().await;
            fs.stop_failing();
            if fs.ops() - before < n {
                break;
            }
            let when = format!("{case:?}, no room at operation {n}");
            match removed {
                Ok(mut removed) => {
                    removed.sort();
                    assert_eq!(removed, held, "{when}");
                    assert!(listing(fs, &dir).await.is_empty(), "{when}");
                    fell_back += 1;
                }
                Err(_) => {
                    case.finishes(&env, &dir, &when).await;
                }
            }
        }
        assert!(fell_back > 0, "{case:?}: no destroy went on without room");
    }
}
