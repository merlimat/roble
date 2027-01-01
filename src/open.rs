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

//! Opening a database directory: the first code that reads a whole Pebble
//! database rather than one file at a time (DESIGN.md §6).
//!
//! The order matters, and it is Pebble's:
//!
//! 1. Take the directory lock, before reading anything. Two owners of one
//!    database corrupt it, and the window to lose that race is exactly the
//!    time spent reading.
//! 2. List the directory once. Both markers and every refusal are decided from
//!    that one listing, so the open sees a single state of the directory
//!    rather than a different one per question.
//! 3. Write a database, if there is none and the caller asked for one
//!    (`crate::create`). Under the lock, so two opens racing to create one
//!    directory cannot both write it, and before the format version is read,
//!    because a directory with no database has no format version either. The
//!    listing is taken again afterwards: the creation changed what the
//!    directory holds, and every step below still answers from one listing.
//! 4. Read `marker.format-version.*`, and refuse a version above the pin
//!    **before** trusting any structure inside the files. No marker at all is
//!    a creation that stopped short, read at the pin and refused after step 7
//!    if anything was ever written into it.
//! 5. Read `marker.manifest.*`, which names the MANIFEST to replay. No marker
//!    means no database.
//! 6. Replay that MANIFEST into a version, then check the comparer, and move
//!    the next file number past every file the listing holds.
//! 7. Replay the logs the version leaves unflushed, so every acknowledged
//!    write is back in the memtable before anyone can read.
//! 8. Write the version out to a fresh MANIFEST and sync it, before anything
//!    is deleted or appended: the MANIFEST just replayed may end in an edit
//!    the disk does not hold yet, which step 9 would act on. Pebble's open
//!    gets the same from flushing what it replayed, when there is any. A
//!    database step 3 created skips it.
//! 9. Collect what the version no longer refers to, which is where a flush
//!    interrupted between its table and its edit is cleaned up.
//!
//! Step 4 before step 6 is the part worth keeping: a database written above
//! the pin must be refused for being above the pin, not for whatever its
//! MANIFEST happens to trip over first.
//!
//! [`open_read_only`] walks the same steps without 1, 3, 8 and 9: it takes no
//! lock, creates nothing and deletes nothing, so it can read a directory
//! another process is writing to. What that costs is that the writer may
//! retire a file the reader still needs, which the reader reports as
//! [`Error::Stale`] rather than as damage (DESIGN.md §6, "Reading beside a
//! writer").

use std::io;
use std::path::{Path, PathBuf};

use roble_format::files::{
    self, FORMAT_VERSION_MIN, FORMAT_VERSION_PIN, FileType, MARKER_FORMAT_VERSION, MARKER_MANIFEST,
};
use roble_format::manifest::VersionEdit;
use roble_format::record::RecordReader;

use crate::env::{Access, Disk, Env, Fs, read_all};
use crate::error::{Error, Result};
use crate::version::VersionSet;

/// The first sequence number a key may be given, Pebble's `base.SeqNumStart`.
///
/// Zero means "no key below this one", which a compaction may stamp onto a
/// key it has proven to be the last of its kind, and 1 to 9 Pebble reserves
/// for uses it has not found yet. So the first key written to a database
/// Pebble made is numbered 10, and Pebble clamps up to it when it loads a
/// MANIFEST that says less — `version_set.go`:
///
/// ```text
/// if ve.LastSeqNum+1 < base.SeqNumStart {
///     vs.logSeqNum.Store(base.SeqNumStart)
/// ```
///
/// roble clamps in the same place and for the same reason. Without it a
/// database with nothing committed yet — one `crate::create` just wrote, or
/// one Pebble created and never wrote to — would number its first key 1, and
/// roble would be writing keys into the range Pebble has set aside while
/// Pebble, handed the same directory, would not. The number is not
/// importable: `base` is one of Pebble's internal packages, so what pins it
/// is `harness/db-fixture`, whose `db-created` fixture is a database Pebble
/// made and wrote one key to.
const SEQ_NUM_START: u64 = 10;

/// The highest number a store may hand out next when it opens to write: half
/// of what a `u64` holds, so that no number it hands out after can overflow,
/// and nothing that takes one has to check. A store creating a million files
/// a second is 292,000 years short of it.
const MAX_NEXT_FILE_NUM: u64 = u64::MAX / 2;

/// An open database: its directory locked, its MANIFEST and logs replayed.
///
/// Made by [`open`], [`open_with`] or [`open_read_only`]. Close it with
/// [`Db::close`], which waits for the store's background work to stop and
/// then releases the directory; or just drop it, which stops that work and
/// releases the directory at once if none is in flight, or as soon as the
/// flush or merge in flight has finished.
///
/// Generic over the filesystem it was opened in, which is [`crate::FileFs`]
/// unless an [`Env`] says otherwise, and so is written plain `Db` there; the
/// [`Scan`](crate::Scan)s, [`Snapshot`](crate::Snapshot)s and batches it makes
/// carry the same parameter with the same default.
///
/// It is `!Send` and `!Sync`, and not `Clone`: a store belongs to one thread
/// (§10). To share one between tasks, put it in an [`Rc`](std::rc::Rc).
///
/// **It flushes and compacts in the background.** A store opened to write
/// spawns two tasks through [`Env::spawn`]: one writes a memtable out when it
/// is nearly full, so a write rarely waits for a flush, and one runs the
/// merges the picker chooses, so a write never pays for one. They hold the
/// store's state, not this handle, and stop when it is closed or dropped.
pub struct Db<F: Fs = crate::FileFs> {
    /// The state, shared with the background tasks.
    pub(crate) store: std::rc::Rc<Store<F>>,
    /// Whether this is the caller's handle, whose drop shuts the store down,
    /// or one of the handles a background task holds.
    owner: bool,
}

/// What a [`Db`] is a handle on: everything an open store holds.
///
/// Behind an `Rc` so that the background tasks can hold it beyond any borrow
/// of the caller's handle (`Env::spawn` takes a `'static` future).
pub(crate) struct Store<F: Fs> {
    // Held, not used: dropping it, or [`Db::close`], is what releases the
    // directory. None for a store opened read-only, which takes no lock, and
    // taken early by a handle dropped while nothing is in flight ([`Db`]'s
    // `Drop`).
    _lock: std::cell::RefCell<Option<F::Lock>>,
    /// How many background tasks are still running, and who is waiting for
    /// that to reach zero ([`Db::close`]).
    tasks: std::cell::Cell<usize>,
    tasks_done: crate::change::Waiters,
    /// How many background tasks are inside a flush or a merge right now:
    /// what decides whether dropping the caller's handle may release the
    /// directory at once.
    working: std::cell::Cell<usize>,
    /// Whether this store was opened by [`open_read_only`], and so refuses
    /// everything that would change the directory.
    read_only: bool,
    /// The filesystem the database's files are opened in.
    ///
    /// Owned rather than borrowed, so that a store is a `'static` value and
    /// can be put in an `Rc` and handed to a task of its own (§10). An `Fs`
    /// is a handle — `Clone` is part of the trait — so this costs what
    /// cloning that handle costs, which for the two here is nothing.
    fs: F,
    /// The caches this store draws on, shared with every other store on the
    /// thread that was given the same handle (§8).
    pub(crate) caches: crate::cache::Caches<F>,
    /// This store's identity within those caches: file numbers are per
    /// database, so the caches cannot be keyed by file number alone.
    store_id: u64,
    /// Writes that no table holds yet.
    ///
    /// Two cells deep on purpose. A flush replaces the **handle**, so a scan
    /// that cloned the old one keeps reading the memtable it started with —
    /// swapping the contents instead would empty a snapshot out from under
    /// it. The inner cell is what a write needs.
    memtable: std::cell::RefCell<std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>>>,
    /// The memtable a flush is writing out, if there is one.
    ///
    /// Filled at the start of a flush and emptied once the edit naming the
    /// table has landed. What it buys is that a write arriving in the middle
    /// of a flush goes to a different memtable and a different log, and so
    /// is neither left out of the table being built nor retired with the log
    /// that edit replaces (§5, `crate::flush`).
    ///
    /// A flush that fails leaves it filled, and the next flush writes *it*
    /// out rather than freezing again. Everything in it is older than
    /// everything in the memtable in front, so a table built from it holds a
    /// prefix of what this store has been told — which is what makes the log
    /// the edit retires the right one.
    frozen: std::cell::RefCell<Option<std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>>>>,
    /// The log this store appends to, if it has one.
    log: std::cell::RefCell<Option<Log<F::Disk>>>,
    /// Whether this store was opened with the WAL off, so that `flush` is
    /// the only durability point (§4).
    disable_wal: bool,
    /// Whether every write syncs the log before it returns
    /// ([`crate::Wal::Synced`]).
    sync_writes: bool,
    /// Whether a flush has started moving the store off its log and not
    /// finished, so that a later log may already be durable behind it.
    ///
    /// Every write to the log syncs while this is set, whatever the store's
    /// [`crate::Wal`] setting: the log is no longer certain to be the last,
    /// and only the last may end in a torn record (`Db::sync_log`).
    log_followed: std::cell::Cell<bool>,
    /// Whether a flush leaves the picker's compaction for the caller (§9).
    disable_automatic_compactions: bool,
    /// The next sequence number to hand out.
    ///
    /// Starts past the MANIFEST's last, so nothing written here can collide
    /// with what the tables already hold.
    next_seq: std::cell::Cell<u64>,
    /// The directory the database lives in.
    pub(crate) dir: PathBuf,
    /// The format major version it was written in.
    format_version: u64,
    /// The MANIFEST being appended to, and the iteration of the marker that
    /// names it.
    ///
    /// One cell for both, because moving one without the other is exactly
    /// the failure rotation is shaped to avoid (`crate::rotate`).
    manifest: std::cell::RefCell<Manifest>,
    /// Every `marker.` file the directory holds, sorted, current and obsolete
    /// alike. Kept in step with the directory by the two things that change
    /// it: a rotation adds one, and the obsolete sweep removes what it
    /// deleted.
    markers: std::cell::RefCell<Vec<String>>,
    /// How many bytes a memtable holds before a write writes it out (§4).
    memtable_size: u64,
    /// How large the MANIFEST may grow before a flush replaces it.
    max_manifest_bytes: u64,
    /// How many readers are open for each of this store's tables, which is
    /// what keeps the sweep from deleting one out from under a scan (§5,
    /// `crate::obsolete`).
    readers: std::rc::Rc<crate::obsolete::Readers>,
    /// The output tables a compaction has written and no version names yet,
    /// which is what keeps the sweep off a file the edit is about to name
    /// (§5, `crate::obsolete`).
    pending: crate::obsolete::Pending,
    /// The versions a scan or a snapshot still holds after an edit replaced
    /// them, which is what keeps the sweep off the tables they will open
    /// (§5, `crate::obsolete`).
    pinned: crate::obsolete::Pinned,
    /// Whether a change to the MANIFEST has failed — an append, or the move
    /// to a new one — after which this store records nothing more
    /// (`crate::flush`).
    manifest_failed: std::cell::Cell<bool>,
    /// The one change at a time this store makes to what it is made of
    /// (§5, `crate::change`).
    changes: crate::change::Changes,
    /// The writes that have chosen a memtable and not yet applied to it,
    /// which a freeze has to wait for (§5, `crate::change`).
    writers: crate::change::Writers,
    /// The tables the compaction underway is reading, which is what keeps
    /// two compactions off the same ones now that neither holds the permit
    /// across its merge (§9, `crate::change`).
    compacting: crate::change::Compacting,
    /// Who is waiting to be told there is a compaction worth running (§9).
    compaction_waiters: crate::change::Waiters,
    /// Who is waiting to be told there is a memtable worth writing out (§5).
    ///
    /// Apart from the compaction waiters, because the two have to be able to
    /// run at once: a merge is the longest thing a store does, and a flush
    /// that queued behind one would be a write queueing behind it a memtable
    /// later.
    flush_waiters: crate::change::Waiters,
    /// Whether the last flush failed, in which case there is nothing new for
    /// a task to write out until the store has taken another write (§5).
    flush_failed: std::cell::Cell<bool>,
    /// Whether the caller has said it will run nothing more beside this
    /// store, so the tasks waiting above can end and let go of it (§9).
    stopped: std::cell::Cell<bool>,
    /// Whether the last compaction failed, in which case the picker's answer
    /// is not worth asking for again until the version changes (§9).
    compaction_failed: std::cell::Cell<bool>,
    /// What the last compaction out of L0 read, for the picker to tell what
    /// keeping a table in L1 costs (§9, `crate::pick`).
    pub(crate) out_of_l0: std::cell::Cell<crate::pick::OutOfL0>,
    /// What this store records, if anything (`crate::metrics`).
    ///
    /// Shared rather than owned outright because a scan outlives the call
    /// that made it and counts the keys it steps onto as it goes.
    pub(crate) metrics: std::rc::Rc<crate::metrics::Metrics>,
    /// How the store opens its tables, shared with every scan and snapshot
    /// it makes, which open theirs as they reach them (`crate::scan`).
    tables: std::rc::Rc<Tables<F>>,
    /// The total of the entries the tables the version names are known to
    /// hold ([`Tables::entries`]).
    records_in_tables: std::cell::Cell<u64>,
    /// What the picker allows L0 and L1 to hold (`crate::pick`).
    l0_compaction_threshold: u64,
    /// How many tables L0 may hold before a write waits for it to drain.
    l0_stop_writes_threshold: u64,
    lbase_max_bytes: u64,
    target_file_size: u64,
    /// What a compaction's tables are compressed with.
    compression: roble_format::block::Codec,
    compaction_unit: u64,
    /// What replaying the MANIFEST established, and what a flush adds to.
    versions: std::cell::RefCell<VersionSet>,
}

/// Opens the database in `dir` with the defaults.
///
/// A store that shares a thread with others, or that wants any other
/// setting, is opened with [`open_with`] instead (§8, §11).
pub async fn open<E: Env>(env: &E, dir: impl AsRef<Path>) -> Result<Db<E::Fs>> {
    open_with(env, dir, crate::options::Options::default()).await
}

/// Opens the database in `dir` as `options` says.
///
/// The open writes, even when nothing is replayed: it moves the database to
/// a fresh MANIFEST describing what it read, and deletes the files that no
/// longer name anything, so the directory has to be one it can write to.
/// [`open_read_only`] reads one it cannot.
pub async fn open_with<E: Env>(
    env: &E,
    dir: impl AsRef<Path>,
    options: crate::options::Options<E::Fs>,
) -> Result<Db<E::Fs>> {
    open_dir(env, dir.as_ref(), options, false).await
}

/// Opens the database in `dir` to read, beside whatever process may be
/// writing to it.
///
/// It takes no lock, and it creates, writes and deletes nothing in the
/// directory: `create_if_missing` is not acted on, the logs are replayed into
/// a memtable of its own, and nothing obsolete is swept. Everything that
/// would change the directory — a write, a flush, a compaction, a rotation,
/// a checkpoint, a sweep, a destroy — fails with [`Error::ReadOnly`].
///
/// It reads the database as of the open, and does not follow the writer
/// after it. The writer does not know it is there, so it may delete a table
/// or a log this store still needs, or cut a log while this open reads it;
/// the open or the read that finds a file gone or cut fails with
/// [`Error::Stale`], and the answer is to open again (DESIGN.md §6, "Reading
/// beside a writer").
pub async fn open_read_only<E: Env>(
    env: &E,
    dir: impl AsRef<Path>,
    options: crate::options::Options<E::Fs>,
) -> Result<Db<E::Fs>> {
    open_dir(env, dir.as_ref(), options, true).await
}

async fn open_dir<E: Env>(
    env: &E,
    dir: &Path,
    options: crate::options::Options<E::Fs>,
    read_only: bool,
) -> Result<Db<E::Fs>> {
    // Cloned, not borrowed: the store outlives this call and is meant to be
    // ownable by a task of its own (§10).
    let fs = env.fs().clone();
    let create_if_missing = options.create_if_missing && !read_only;

    // The directory itself, when the caller has said it may not be there.
    // Ahead of the lock because the lock is a file inside it; an open that
    // was not asked to create anything is left to fail on the lock, which is
    // what a mistyped path should do.
    if create_if_missing {
        crate::create::make_dir(&fs, dir).await?;
    }

    // 1. The lock comes first, so nothing below races a second owner. A
    //    reader takes none: the owner is exactly who it means to read beside.
    let lock = if read_only {
        None
    } else {
        Some(fs.lock(&dir.join("LOCK")).await?)
    };
    // The lock says that the directory is there, and not that its name is
    // durable. A reader leaves that to the owner, as Pebble's does.
    if !read_only && !create_if_missing {
        crate::create::make_dir(&fs, dir).await?;
    }

    // 2. One listing, and every question answered from it.
    let entries = fs.list(dir).await?;
    let mut names: Vec<String> = entries
        .iter()
        .map(|e| e.name.to_string_lossy().into_owned())
        .collect();

    refuse_unreadable_files(&names)?;

    // 3. A database, if the caller asked for one and there is none to find.
    //    The marker is what says which: it is the same question step 4 asks,
    //    and asking it here rather than acting on step 4's refusal is what
    //    keeps "there is no database" apart from the several other reasons a
    //    directory can be refused.
    let created = create_if_missing
        && files::current_marker(names.iter().map(String::as_str), MARKER_MANIFEST)?.is_none();
    if created {
        crate::create::create(&fs, dir, &names).await?;
        names = fs
            .list(dir)
            .await?
            .iter()
            .map(|e| e.name.to_string_lossy().into_owned())
            .collect();
    }

    // 4. The format version, before anything inside a file is trusted. None
    //    when the creation that made the directory stopped before writing
    //    it, which only the replay below can confirm: that directory is
    //    read at the pin, and refused if it turns out to hold anything.
    let marked = read_format_version(&names)?;
    let unmarked = marked.is_none();
    let format_version = marked.unwrap_or(FORMAT_VERSION_PIN);

    // 5. Which MANIFEST.
    let manifest_marker = files::current_marker(names.iter().map(String::as_str), MARKER_MANIFEST)?
        .ok_or_else(|| {
            Error::NoDatabase(format!(
                "no database in {}: it holds no marker.{MARKER_MANIFEST}.* file",
                dir.display()
            ))
        })?;
    let manifest_marker_iter = manifest_marker.iter;
    let manifest_filename = manifest_marker.value;
    let Some(parsed) = files::parse_filename(&manifest_filename) else {
        return Err(Error::Corrupt(format!(
            "the manifest marker names {manifest_filename:?}, which is not a file name"
        )));
    };
    if parsed.file_type != FileType::Manifest {
        return Err(Error::Corrupt(format!(
            "the manifest marker names {manifest_filename:?}, which is a {} rather than a MANIFEST",
            parsed.file_type.name()
        )));
    }

    // 6. Replay it.
    let edits = read_version_edits(
        &fs,
        &dir.join(&manifest_filename),
        parsed.file_num,
        read_only,
    )
    .await?;
    let mut versions = VersionSet::replay(&edits)?;

    // No number the directory already holds is handed out again. The
    // MANIFEST's counter is only as new as its last edit, and a flush creates
    // its log before that edit lands: a crash in between leaves a log the
    // replay below carries on writing to, under the very number the counter
    // says is next. The next flush would create its log there — over the
    // records it is meant to be flushing.
    //
    // Pebble's `Open` ratchets the same way, past every name it can parse
    // and past `minUnflushedLogNum` (`markFileNumUsed`). From this listing,
    // taken before the sweep, on purpose: an obsolete file is no less a file
    // whose number is spent, and a sweep that fails leaves it behind.
    let spent = names
        .iter()
        .filter_map(|n| files::parse_filename(n))
        .map(|p| p.file_num)
        .chain([versions.min_unflushed_log_num]);
    for file_num in spent {
        versions.next_file_num = versions.next_file_num.max(file_num.saturating_add(1));
    }
    // Pebble lets the counter wrap to zero. Refused here instead, and not
    // passed over as a name that does not parse is: were it a log's, the next
    // log would take a lower number, and no edit would ever retire this one.
    // A reader numbers no file.
    if !read_only && versions.next_file_num > MAX_NEXT_FILE_NUM {
        return Err(Error::Corrupt(format!(
            "{} leaves no numbers for new files: its MANIFEST, or the name of a file in it, \
             puts the next one at {}",
            dir.display(),
            versions.next_file_num
        )));
    }

    // Every table the version names has to be in the directory. A checkpoint
    // that was streamed short, or a file deleted by hand, shows up here rather
    // than as a missing key much later.
    //
    // Not for a reader: the listing was taken before the MANIFEST was read,
    // so a flush in between names a table the listing never saw. A table
    // that really has gone shows up when a read opens it, as stale.
    let present: std::collections::BTreeSet<u64> = names
        .iter()
        .filter_map(|n| files::parse_filename(n))
        .filter(|p| p.file_type == FileType::Table)
        .map(|p| p.file_num)
        .collect();
    for (level, tables) in versions.version.levels() {
        for t in tables {
            if !read_only && !present.contains(&t.file_num) {
                return Err(Error::Corrupt(format!(
                    "L{level} table {} is in the MANIFEST but not in {}",
                    t.file_num,
                    dir.display()
                )));
            }
        }
    }

    // 7. Replay the logs the version edits leave unflushed.
    let mut memtable = crate::memtable::Memtable::with_budget(
        versions.last_seq_num.wrapping_add(1),
        options.memtable_size as usize,
    );
    let replayed = replay_logs(
        &fs,
        dir,
        &names,
        versions.min_unflushed_log_num,
        &mut memtable,
        read_only,
    )
    .await?;

    // A directory with no format marker is the remains of a creation only if
    // nothing was ever written into it: Pebble writes the marker last of its
    // creation (`writeFormatVersionMarker`, after the log), and its own open
    // reads a directory without one as a creation to finish, under
    // `ErrorIfNotPristine`. So no table and no record, or this is a database
    // whose format roble cannot know — refused here, before the sweep, the
    // log cut or the log created below have touched anything.
    if unmarked {
        let has_tables = versions.version.levels().any(|(_, t)| !t.is_empty());
        if has_tables || !memtable.is_empty() || !memtable.tombstones().is_empty() {
            return Err(Error::Unsupported(format!(
                "{} has no marker.{MARKER_FORMAT_VERSION}.* file and holds data, so it is not a \
                 creation that stopped short of writing one; roble cannot tell which format it \
                 was written in",
                dir.display()
            )));
        }
        // Finished as roble's own creation would have written it: the pin,
        // at iteration one (`crate::create`). A reader writes nothing.
        if !read_only {
            let marker = crate::rotate::move_marker(
                &fs,
                dir,
                MARKER_FORMAT_VERSION,
                1,
                &files::format_version_value(FORMAT_VERSION_PIN),
            )
            .await?;
            names.push(marker);
        }
    }

    // The next sequence number never goes backwards: a write replay brought
    // back must not be overwritten by one numbered the same (§6). And never
    // below Pebble's floor, which is the arithmetic below reaching into a
    // range Pebble has set aside.
    let next_seq = versions
        .last_seq_num
        .max(replayed.highest_seq)
        .saturating_add(1)
        .max(SEQ_NUM_START);

    // The log the store carries on writing to, opened where the replay
    // stopped, and cut there before anything is appended. Losing a torn tail
    // is the point: those bytes were never acknowledged.
    //
    // Cut, not only written over. What lies past the replay's end is a torn
    // record, or the bytes of an earlier life when the file is a log Pebble
    // recycled, and the records appended after this need not cover it. That
    // is harmless while this is the newest log, whose end both engines read
    // leniently; but the next flush creates a newer one before its edit
    // retires this, and Pebble replays every log but the newest strictly
    // (`strictWALTail`), as roble does: a kill in between left a directory
    // neither would open (compat/differential). Pebble never appends to a log
    // it replayed, so it never has to cut one; carrying on in it is roble's
    // choice, and the cut is what that choice costs.
    //
    // With the WAL off there is none, which is not the same as having
    // skipped the replay above: the records already in a log were
    // acknowledged when they were written, whatever this store has been
    // asked to do from here (§6).
    //
    // A reader opens it only to read, so that it says which log is current;
    // nothing it does appends to it.
    let log = match replayed.tail.filter(|_| options.wal != crate::Wal::Off) {
        Some((log_num, at)) => {
            let path = dir.join(roble_format::files::log_filename(log_num));
            let access = if read_only {
                Access::ReadOnly
            } else {
                Access::ReadWrite
            };
            let disk = fs
                .open(&path, access)
                .await
                .map_err(retired(read_only, &path))?;
            if !read_only && disk.len().await? > at as u64 {
                disk.set_len(at as u64).await?;
                disk.sync(Default::default()).await?;
            }
            Some(Log {
                disk: std::rc::Rc::new(disk),
                log_num,
                at,
                stray: false,
            })
        }
        // No log at or past the MANIFEST's minimum, which is what Pebble
        // leaves when it is killed between flushing what its open replayed
        // and creating the log it writes to next: its next open creates one,
        // and so does this. Created and its name made durable before anything
        // is appended, as a flush creates one (`crate::flush`), under a number
        // the ratchet above has put past every file in the directory.
        None if !read_only && options.wal != crate::Wal::Off => {
            let log_num = versions.next_file_num;
            let path = dir.join(roble_format::files::log_filename(log_num));
            let disk = fs.create(&path).await?;
            disk.sync(Default::default()).await?;
            fs.sync_dir(dir).await?;
            versions.next_file_num = log_num + 1;
            Some(Log {
                disk: std::rc::Rc::new(disk),
                log_num,
                at: 0,
                stray: false,
            })
        }
        None => None,
    };

    let mut markers: Vec<String> = names
        .iter()
        .filter(|n| n.starts_with("marker."))
        .cloned()
        .collect();
    markers.sort();

    let metrics = std::rc::Rc::new(crate::metrics::Metrics::new(&crate::metrics::Meter::new(
        &options, dir,
    )));
    metrics.saw_version(&versions.version);
    metrics.memtable_size.set(memtable.bytes() as i64);

    let store_id = options.caches.new_store_id();
    let readers = std::rc::Rc::new(crate::obsolete::Readers::default());
    let tables = std::rc::Rc::new(Tables {
        fs: fs.clone(),
        dir: dir.to_path_buf(),
        caches: options.caches.clone(),
        store_id,
        metrics: std::rc::Rc::clone(&metrics),
        readers: std::rc::Rc::clone(&readers),
        entries: Default::default(),
        deletions: Default::default(),
        without_deletions: Default::default(),
        read_only,
    });
    let db = Db {
        store: std::rc::Rc::new(Store {
            _lock: std::cell::RefCell::new(lock),
            tasks: std::cell::Cell::new(0),
            tasks_done: Default::default(),
            working: std::cell::Cell::new(0),
            read_only,
            metrics,
            fs,
            store_id,
            caches: options.caches,
            disable_wal: options.wal == crate::Wal::Off,
            sync_writes: options.wal == crate::Wal::Synced,
            log_followed: std::cell::Cell::new(false),
            disable_automatic_compactions: options.disable_automatic_compactions,
            memtable: std::cell::RefCell::new(std::rc::Rc::new(std::cell::RefCell::new(memtable))),
            frozen: std::cell::RefCell::new(None),
            writers: Default::default(),
            compacting: Default::default(),
            compaction_waiters: Default::default(),
            compaction_failed: std::cell::Cell::new(false),
            out_of_l0: Default::default(),
            flush_waiters: Default::default(),
            flush_failed: std::cell::Cell::new(false),
            stopped: std::cell::Cell::new(false),
            next_seq: std::cell::Cell::new(next_seq),
            log: std::cell::RefCell::new(log),
            dir: dir.to_path_buf(),
            format_version,
            manifest: std::cell::RefCell::new(Manifest {
                filename: manifest_filename,
                marker_iter: manifest_marker_iter,
            }),
            tables,
            records_in_tables: std::cell::Cell::new(0),
            markers: std::cell::RefCell::new(markers),
            memtable_size: options.memtable_size,
            max_manifest_bytes: options.max_manifest_bytes,
            readers,
            pending: Default::default(),
            pinned: Default::default(),
            manifest_failed: std::cell::Cell::new(false),
            changes: crate::change::Changes::default(),
            l0_compaction_threshold: options.l0_compaction_threshold,
            l0_stop_writes_threshold: options.l0_stop_writes_threshold,
            lbase_max_bytes: options.lbase_max_bytes,
            compaction_unit: options.compaction_unit,
            target_file_size: options.target_file_size,
            compression: options.compression,
            versions: std::cell::RefCell::new(versions),
        }),
        owner: true,
    };
    if !read_only {
        let change = db.changes().begin().await;
        // 8. A fresh MANIFEST, holding one edit that describes the version
        //    just replayed, before anything is deleted or appended. What was
        //    read is not known to be on the disk: an edit is written and then
        //    synced, and a store killed between the two, or whose sync
        //    failed, leaves one in the file that a process with the same page
        //    cache reads back here and a crash still takes away. The sweep
        //    below deletes what such an edit retired — the log a flush moved
        //    past, the tables a compaction merged — and after a crash the
        //    MANIFEST would name them again, gone: a database that will not
        //    open, or a write that was synced and is not there. And an edit
        //    appended after one that never reached the disk is lost with it,
        //    as one appended after a torn edit is never read. Writing the
        //    version out afresh and syncing it settles both. Pebble's open
        //    gets there when it has replayed anything, by flushing it before
        //    its sweep, since the first edit after a load starts a new
        //    MANIFEST; roble carries on in the log it replayed, so it starts
        //    the new MANIFEST itself, and does whether or not it replayed.
        //    A database this open created has nothing else in its MANIFEST,
        //    which the creation synced.
        if !created {
            db.rotate_inner(&change).await?;
        }
        // 9. What the version no longer refers to: the logs it has moved
        //    past, the MANIFEST and marker just replaced, and any table a
        //    flush or a compaction wrote whose edit never landed (the output
        //    is written and synced before the edit, so an interruption in
        //    between leaves a file in no version, `crate::obsolete`). After
        //    the replay, so no log it deletes is one the replay still needed.
        //    Its failure is swallowed: a leftover file is no reason to
        //    refuse a database that reads. A reader skips it, as it skips
        //    the rotation: what is obsolete is the writer's to delete.
        let _ = db.sweep(&change).await;
    }
    db.measure_disk().await;
    if !read_only && options.background_tasks {
        db.spawn_background(env);
    }
    Ok(db)
}

/// Refuses the files whose mere presence puts the database above roble's pin.
///
/// Both are decided by name alone, which is the point: a blob file or a
/// failover log says the database used a feature roble does not read, and
/// saying so from the listing is better than discovering it halfway through a
/// MANIFEST.
fn refuse_unreadable_files(names: &[String]) -> Result<()> {
    for name in names {
        let Some(parsed) = files::parse_filename(name) else {
            continue;
        };
        match parsed.file_type {
            FileType::Blob => {
                return Err(Error::Unsupported(format!(
                    "{name} is a blob file, which arrives above roble's pin"
                )));
            }
            FileType::LogFailover => {
                return Err(Error::Unsupported(format!(
                    "{name} is a log written by WAL failover, which roble does not read"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reads the format-version marker and checks it against the pin.
fn read_format_version(names: &[String]) -> Result<Option<u64>> {
    let Some(marker) =
        files::current_marker(names.iter().map(String::as_str), MARKER_FORMAT_VERSION)?
    else {
        // Pebble reads a missing marker as FormatDefault: a directory it is
        // creating, or one whose creation stopped after the manifest marker
        // and before this one, which the open then confirms holds nothing.
        // Only the second is this open's to finish; with no manifest marker
        // either there is no database here at all. Nor with a `CURRENT`
        // file, which is how a database written before markers names its
        // MANIFEST (`checkForLegacyFormatVersion1`).
        let manifest_marker =
            files::current_marker(names.iter().map(String::as_str), MARKER_MANIFEST)?.is_some();
        if manifest_marker && !names.iter().any(|n| n == "CURRENT") {
            return Ok(None);
        }
        return Err(Error::Unsupported(
            "the database has no marker.format-version.* file, so it was written before \
             Pebble recorded the format version"
                .to_string(),
        ));
    };

    let version: u64 = marker.value.parse().map_err(|_| {
        Error::Corrupt(format!(
            "the format-version marker holds {:?}, which is not a version number",
            marker.value
        ))
    })?;

    if version == 0 {
        return Err(Error::Corrupt(
            "the format-version marker holds 0, which Pebble never persists".to_string(),
        ));
    }
    if version < FORMAT_VERSION_MIN {
        return Err(Error::Unsupported(format!(
            "the database is in format major version {version}; Pebble itself supports no \
             version below {FORMAT_VERSION_MIN}"
        )));
    }
    if version > FORMAT_VERSION_PIN {
        return Err(Error::Unsupported(format!(
            "the database is in format major version {version}, above roble's pin of \
             {FORMAT_VERSION_PIN}; reading it would mean guessing at structures roble does \
             not know"
        )));
    }
    Ok(Some(version))
}

/// Turns a file that has gone into [`Error::Stale`], for a reader.
///
/// A store with the lock deletes only what no version it can still read
/// names, so a file it needs and cannot find is damage, and stays an I/O
/// error. A reader holds no lock, and the file it cannot find is one the
/// writer retired after the reader read the version naming it.
pub(crate) fn retired(read_only: bool, path: &Path) -> impl FnOnce(Error) -> Error + '_ {
    move |e| match e {
        Error::Io(e) if read_only && e.kind() == io::ErrorKind::NotFound => Error::Stale(format!(
            "{} is gone: the process writing the database retired it",
            path.display()
        )),
        e => e,
    }
}

/// Turns a log that came up short of the length it was measured at into
/// [`Error::Stale`], for a reader.
///
/// A log is read whole by taking its length and then reading that many
/// bytes, which cannot come up short on a file nothing shrinks. Only a store
/// with the lock shrinks a log, so for it this stays the I/O error it is. A
/// reader holds no lock, and a log that comes up short is one the writer cut
/// between the two: a writable open cuts the log it carries on in back to its
/// last record (`open_dir`), and a write that fails cuts away what it left
/// past it (`Db::cut_log`).
fn shrunk(read_only: bool, path: &Path) -> impl FnOnce(Error) -> Error + '_ {
    move |e| match e {
        Error::Io(e) if read_only && e.kind() == io::ErrorKind::UnexpectedEof => {
            Error::Stale(format!(
                "{} shrank as it was read: the process writing the database cut it",
                path.display()
            ))
        }
        e => e,
    }
}

/// Reads every version edit in a MANIFEST.
///
/// **A torn last edit ends it**, as a torn last record ends the last log. A
/// crash between appending an edit and syncing it can leave the file ending
/// partway through that edit: cut short, or with its tail zero-filled. The
/// edit was never acknowledged, so the version is the one before it, and
/// Pebble opens such a MANIFEST the same way (`versionSet.load` stops at the
/// first record that does not read). The edit is easily dozens of the log's
/// 32 KiB blocks long when its tables' bounds are long keys, which is what
/// `tests/large_keys.rs` tears it across. Nothing is appended after the tear:
/// a writable open moves to a fresh MANIFEST before it writes anything.
///
/// **Damage before the end is still refused**, where Pebble would stop at it
/// too. An edit that fails to read with records after it was not torn by a
/// crash, since nothing is appended after a failed append; and stopping there
/// would drop the edits after it, whose tables the sweep would then delete
/// as obsolete with the logs they replaced already gone. So the edit counts
/// as torn only when the chunk that failed runs to the end of the file, or
/// the record does, or everything from that chunk on is zero.
///
/// A reader may find the writer halfway through appending to it, so for a
/// reader a record that does not read is stale rather than corrupt: opening
/// again reads it whole, or, if it is damage, keeps failing on it. That
/// holds for a torn tail too, which to a reader is an edit still arriving.
async fn read_version_edits<F: Fs>(
    fs: &F,
    path: &Path,
    file_num: u64,
    read_only: bool,
) -> Result<Vec<VersionEdit>> {
    let disk = fs
        .open(path, Access::ReadOnly)
        .await
        .map_err(retired(read_only, path))?;
    let bytes = read_all(&disk, Default::default()).await?;

    // The file number is passed even though a MANIFEST's chunks are legacy and
    // carry none, so that one which turns out to be recyclable is checked
    // rather than waved through.
    let mut reader = RecordReader::new(&bytes, file_num as u32);
    let mut edits = Vec::new();
    while let Some(record) = reader.next() {
        let record = match record {
            Ok(record) => record,
            Err(_) if !read_only && torn_tail(&bytes, reader.offset()) => break,
            Err(e) => {
                let m = format!("{}: record {}: {e}", path.display(), edits.len());
                return Err(if read_only {
                    Error::Stale(m)
                } else {
                    Error::Corrupt(m)
                });
            }
        };
        edits.push(VersionEdit::decode(&record)?);
    }
    if edits.is_empty() {
        return Err(Error::Corrupt(format!(
            "{} holds no version edits",
            path.display()
        )));
    }
    Ok(edits)
}

/// Whether a record that failed to read, at the chunk starting at `at`, is
/// the torn end of the file rather than damage with something after it.
///
/// `at` is where the reader stopped: the chunk it could not read, or the end
/// of the file when the record ran into it. A torn chunk is the last thing
/// in the file that was written. What follows it either is not there at all
/// or is a tail that never received its bytes and reads as zeros, so the
/// written bytes from `at` on — the file less its trailing zeros — fit
/// inside that one chunk: less than its header, or no more than its header
/// and the length the header claims. Bytes written past the chunk are
/// something else, appended after it, and that is damage.
fn torn_tail(bytes: &[u8], at: usize) -> bool {
    use roble_format::record::LEGACY_HEADER_LEN;
    let Some(rest) = bytes.get(at..) else {
        return true;
    };
    let written = &rest[..rest.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1)];
    if written.len() < LEGACY_HEADER_LEN {
        return true;
    }
    // A MANIFEST's chunks are legacy: seven bytes of header, the length at
    // four. One whose header was itself damaged claims an arbitrary length,
    // which is no worse: it is torn only if that length covers what is left.
    let size = u16::from_le_bytes([written[4], written[5]]) as usize;
    LEGACY_HEADER_LEN + size >= written.len()
}

/// The MANIFEST a store appends to, and the marker that names it.
struct Manifest {
    /// Its file name.
    filename: String,
    /// The iteration of `marker.manifest.*` that points at it.
    marker_iter: u64,
}

/// The log a store is writing to.
struct Log<D: Disk> {
    disk: std::rc::Rc<D>,
    log_num: u64,
    /// Where the next record goes: the end of the last record a write
    /// committed to. It moves only once a write has succeeded, so whatever a
    /// write that failed put in the file lies past it.
    at: usize,
    /// Whether the file may hold bytes past `at`: a record whose write or
    /// sync failed, or that was dropped before either returned. Nothing was
    /// applied for it, and it is cut away by the write that failed, before
    /// that write returns; or, if that cut failed too or the write was
    /// dropped, before the log is written to or synced again (`Db::cut_log`).
    stray: bool,
}

/// What replaying the logs established.
struct Replayed {
    /// The log that is still open for writing, and how far into it the valid
    /// records reach.
    tail: Option<(u64, usize)>,
    /// The highest sequence number any replayed batch used.
    highest_seq: u64,
}

/// Replays every log the version edits leave unflushed, in order.
///
/// A torn record at the tail of the **last** log is the ordinary shape of a
/// crash: the replay stops there and the store carries on writing from that
/// point, overwriting what was half-written. A torn record in an earlier log
/// is corruption, because a later log exists only if that one was complete.
///
/// The rule as written tolerates a torn record anywhere in the last log, not
/// only at its tail. Telling a torn tail from damage in the middle of the
/// same file would mean deciding what the bytes after it were meant to be,
/// and the answer that loses no data either way is to stop at the last record
/// that reads (§6).
///
/// A reader is beside a writer that may still be appending to a log that is
/// no longer the last: a flush creates the next log before the writes in
/// flight on the old one have finished. So for a reader a torn record in an
/// earlier log is stale rather than corrupt, and so is an earlier log that
/// grew while the later ones were read — what it gained is older than what
/// they hold, and replaying one without the other would be a hole.
///
/// The writer may also cut a log while a reader replays it: its open cuts
/// the log it carries on in back to its last record, and a write that fails
/// cuts away what it left past it (`Db::cut_log`). A reader that took the
/// log's length before the cut reads past its new end, which is stale too
/// (`shrunk`).
async fn replay_logs<F: Fs>(
    fs: &F,
    dir: &Path,
    names: &[String],
    min_unflushed_log_num: u64,
    memtable: &mut crate::memtable::Memtable,
    read_only: bool,
) -> Result<Replayed> {
    let mut logs: Vec<(u64, &String)> = names
        .iter()
        .filter_map(|n| files::parse_filename(n).map(|p| (p, n)))
        .filter(|(p, _)| p.file_type == FileType::Log && p.file_num >= min_unflushed_log_num)
        .map(|(p, n)| (p.file_num, n))
        .collect();
    logs.sort();

    let mut out = Replayed {
        tail: None,
        highest_seq: 0,
    };
    let last = logs.len().saturating_sub(1);
    // The earlier logs a reader replayed, and how long each was when it did.
    let mut earlier = Vec::new();
    for (i, (log_num, name)) in logs.iter().enumerate() {
        let path = dir.join(name);
        let disk = fs
            .open(&path, Access::ReadOnly)
            .await
            .map_err(retired(read_only, &path))?;
        let bytes = read_all(&disk, Default::default())
            .await
            .map_err(shrunk(read_only, &path))?;
        let mut reader = RecordReader::new(&bytes, *log_num as u32);

        // Where the last record that reads ends, which is where a store
        // carrying on in this log writes next. Not where the reader ended
        // the log: to get there it may have stepped over what lies past that
        // record as a block's padding, zeros or bytes too few for a header,
        // and a record written after those would sit where no reader looks
        // for one.
        let mut good = 0usize;
        loop {
            match reader.next() {
                None => break,
                Some(Ok(record)) => {
                    // A batch's own header says what sequence number it was
                    // committed at; replay must use it rather than inventing
                    // one, or a key would come back with a different age than
                    // it was written with.
                    let base = roble_format::batch::seq_num_of(&record)?;
                    let next = memtable.apply(&record, base)?;
                    out.highest_seq = out.highest_seq.max(next.saturating_sub(1));
                    good = reader.offset();
                }
                Some(Err(e)) => {
                    if i == last {
                        // The tail of the last log: a crash, not corruption.
                        //
                        // Untested here, with a reason rather than a test
                        // (§12). Reaching it needs a log whose final record
                        // was cut mid-write, which is a crash scenario rather
                        // than a malformed directory — the simulated
                        // filesystem can stop a write anywhere, and that is
                        // where this belongs, beside "reopening yields the
                        // state as of the last synced write". Pinning it from
                        // a hand-built log here would check the branch
                        // without checking the claim.
                        break;
                    }
                    if read_only {
                        return Err(Error::Stale(format!(
                            "{name}: {e}, and a later log exists: the process writing the \
                             database may still have been appending to it"
                        )));
                    }
                    return Err(Error::Corrupt(format!(
                        "{name}: {e}. A later log exists, so this one was complete when it \
                         was written, and what it holds cannot be told from what it lost"
                    )));
                }
            }
        }
        if i == last {
            out.tail = Some((*log_num, good));
        } else if read_only {
            earlier.push((name, disk, bytes.len() as u64));
        }
    }
    for (name, disk, read) in earlier {
        if disk.len().await? != read {
            return Err(Error::Stale(format!(
                "{name} grew while the logs after it were read: the process writing the \
                 database was still appending to it"
            )));
        }
    }
    Ok(out)
}

// Written out rather than derived: the lock has no business in a debug line,
// and a `Fs::Lock` is not required to be `Debug` at all.
impl<F: Fs> std::fmt::Debug for Db<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db")
            .field("dir", &self.store.dir)
            .field("format_version", &self.store.format_version)
            .field("manifest_filename", &self.store.manifest.borrow().filename)
            .field("markers", &self.store.markers.borrow())
            .field("versions", &self.store.versions)
            .finish()
    }
}

impl<F: Fs> Db<F> {
    /// Sets `key` to `value`.
    ///
    /// A batch of that one write, appended to the log and then applied to
    /// the memtable, as durable when this returns as the store's
    /// [`Wal`](crate::Wal) setting makes every write.
    ///
    /// Several writes that have to land together, or that are read back
    /// before they do, go in an [`Db::indexed_batch`] instead. This one
    /// builds no index, which is about 90 ns a write cheaper.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut batch = roble_format::batch::Batch::new();
        batch.put(key, value)?;
        self.write(&mut batch).await
    }

    /// Deletes `key`, as [`Db::put`] writes.
    pub async fn delete(&self, key: &[u8]) -> Result<()> {
        let mut batch = roble_format::batch::Batch::new();
        batch.delete(key)?;
        self.write(&mut batch).await
    }

    /// Deletes every key in `start..end`, as [`Db::put`] writes. A range that
    /// ends where it starts, or before, holds no key, and deletes nothing.
    pub async fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<()> {
        let mut batch = roble_format::batch::Batch::new();
        batch.delete_range(start, end)?;
        self.write(&mut batch).await
    }

    /// Writes a batch as the store's [`Wal`](crate::Wal) setting says every
    /// write is made: synced for [`Wal::Synced`](crate::Wal::Synced), and
    /// not otherwise.
    pub(crate) async fn write(&self, batch: &mut roble_format::batch::Batch) -> Result<()> {
        self.write_raw(batch, self.store.sync_writes).await
    }

    /// Appends a batch to the log, syncs it if asked, and then applies it to
    /// the memtable.
    ///
    /// That order is the whole point: **nothing is readable that is not
    /// recoverable** (§6). `sync` decides whether the write is durable when
    /// this returns or merely written — without it the batch survives the
    /// store going away but not the machine.
    ///
    /// A write whose append or sync fails is not applied: its caller is
    /// handed the error, and the next write takes its sequence numbers and
    /// its place in the log. What it put in the file is cut away before the
    /// error is handed back (`Db::cut_log`), so that neither a reopen nor
    /// anything written or synced after it brings any of it back. A cut that
    /// fails as well is made again before the log is next written to or
    /// synced; a store that goes away before then leaves the record for its
    /// next open.
    ///
    /// With the WAL off there is no log step and `sync` is refused rather
    /// than ignored: nothing but `flush` can make a write durable, and
    /// saying otherwise would be the silent half of a data loss.
    ///
    /// What [`IndexedBatch::commit`](crate::IndexedBatch::commit) and
    /// [`Db::put`] go through, with `sync` from the store's
    /// [`Wal`](crate::Wal) setting. It takes the format's own batch, which
    /// roble's tests build directly, and a `sync` of its own, which they
    /// choose per write; a caller builds an [`Db::indexed_batch`].
    #[doc(hidden)]
    pub async fn write_raw(
        &self,
        batch: &mut roble_format::batch::Batch,
        sync: bool,
    ) -> Result<()> {
        let _timer = self.store.metrics.write.start();
        let result = self.write_inner(batch, sync).await;
        self.store.metrics.write_errors.saw(result)
    }

    /// The body of [`Db::write_raw`], so one place counts what it returned.
    async fn write_inner(&self, batch: &mut roble_format::batch::Batch, sync: bool) -> Result<()> {
        self.writable()?;
        // Refused before anything is stamped, so a write that cannot keep
        // its promise changes nothing. Pebble refuses this too, and the
        // reason is the same: with no log there is nowhere for a sync to
        // make the batch durable, and returning `Ok` would be a promise of
        // durability that only `flush` can keep (§4).
        if sync && self.store.disable_wal {
            return Err(Error::Unsupported(format!(
                "{} was opened with the WAL off, so a write cannot be made durable on its \
                 own; flush instead",
                self.store.dir.display()
            )));
        }

        // Room for this batch before it is accepted, which is the only thing
        // that bounds a store's memory: nothing else writes a memtable out
        // unless a caller asks (§4).
        //
        // Before the batch is applied rather than after, and that is the
        // whole of the ordering. A flush that fails here fails a write that
        // has not happened, so a caller handed the error has nothing of its
        // batch in the store and can simply try again. The other way round,
        // the write would be in the log and in the memtable and reported as
        // failed, and a caller doing the obvious thing would write bytes the
        // store already had.
        //
        // And before the count below, which is not a matter of taste: the
        // flush inside here freezes the memtable, and a freeze waits for
        // every write in flight to finish (§5, `crate::change`). A write
        // that had counted itself first would be waiting for itself.
        //
        // Room in the memtable's arena as well as in the budget: the most
        // the batch's records can take has to fit where every offset is a
        // `u32` (`crate::memtable::ARENA_LIMIT`).
        let bound = crate::memtable::arena_bound(batch.len(), batch.count());
        let writing = loop {
            self.make_room(bound).await?;
            self.drain_l0().await?;

            // Room made and L0 shallow enough, this write gives the thread up
            // once to whatever is flushing or merging beside it — which is how
            // the flush this write did *not* have to do gets to happen at all
            // (§9, [`Db::share_the_thread`]).
            self.share_the_thread().await;

            // Held from here to the end of the function, which is the span no
            // other write may share and no freeze may happen in: the sequence
            // number stamped below and the offset the record goes to are both
            // read here and both committed to after the disk has been waited on
            // (§5, `crate::change`). A write the disk fails commits to neither,
            // and the next one takes both again, once what this one left in the
            // log is cut away (`Db::cut_log`).
            let writing = self.store.writers.begin().await;

            // The arena again, now that no other write can take from it: one
            // may have while this write gave the thread up. Then round again,
            // with the permit given back so that the flush making room does
            // not wait for this write (§5). A batch that does not fit even a
            // memtable holding nothing never will, and is refused here,
            // before it is numbered or logged.
            let memtable = self.memtable();
            let memtable = memtable.borrow();
            if memtable.fits(bound) {
                break writing;
            }
            if memtable.is_empty() && memtable.tombstones().is_empty() {
                return Err(Error::InvalidArgument(format!(
                    "a batch of {} bytes in {} entries, whose records could take {bound} \
                     bytes of a memtable, more than the {} one holds",
                    batch.len(),
                    batch.count(),
                    crate::memtable::ARENA_LIMIT
                )));
            }
        };

        let base = self.store.next_seq.get();
        // Every number the batch takes has to fit a key's trailer. Only a
        // database whose files claim some 2^56 writes gets anywhere near
        // this, so it is refused as theirs rather than numbered past the end.
        if base.saturating_add(u64::from(batch.count())) > roble_format::key::SEQ_NUM_MAX + 1 {
            return Err(Error::Corrupt(format!(
                "a batch of {} at sequence number {base} would run past the largest one a key holds",
                batch.count()
            )));
        }
        batch.set_seq_num(base);

        if !self.store.disable_wal {
            let _timer = self.store.metrics.wal.start();
            // This record goes where a write that went wrong began its own.
            // That write cut its record away, unless the cut failed as well
            // or the write was dropped while it waited, so whatever is still
            // there goes first: written over, a shorter record would leave
            // the rest of it behind.
            self.cut_log(&writing).await?;
            // The log, with the borrow released before any waiting: a
            // `RefCell` held across an await is a panic waiting for the
            // first reader that arrives in the middle of a write.
            let (disk, log_num, at) = {
                let log = self.wal_log();
                (std::rc::Rc::clone(&log.disk), log.log_num, log.at)
            };

            let mut writer = roble_format::record::RecordWriter::resuming(log_num as u32, at);
            writer.write_record(batch.as_bytes())?;
            let framed = writer.as_bytes().to_vec();
            let end = writer.position();

            let written = framed.len();
            // Marked before the write is waited on, not when it fails: a
            // write that fails may have put some of its bytes in the file,
            // and one that is dropped while waiting never gets to say.
            self.wal_log().stray = true;
            let appended = async {
                let (result, _) = disk
                    .write(
                        crate::buf::WriteBuf::new(framed),
                        at as u64,
                        Default::default(),
                    )
                    .await;
                result?;
                self.store.metrics.written.add(written);
                // A flush that failed while moving the store to its next
                // log may have left that log durable, which makes this one
                // an earlier log: whatever goes into it has to be complete
                // (`Db::sync_log`).
                if sync || self.store.log_followed.get() {
                    let _timer = self.store.metrics.sync_duration.start();
                    disk.sync(Default::default()).await?;
                }
                Ok::<(), Error>(())
            }
            .await;
            if let Err(e) = appended {
                // Cut now rather than left to the next write or flush: a
                // store dropped or closed before either would leave this
                // record for the next open, which would replay it although
                // the write failed. A cut that fails as well keeps the mark
                // for them, and the error handed back is the write's own
                // either way.
                let _ = self.cut_log(&writing).await;
                return Err(e);
            }
            let mut log = self.wal_log();
            log.at = end;
            log.stray = false;
        }

        let next = self.memtable().borrow_mut().apply(batch.as_bytes(), base)?;
        self.store.next_seq.set(next);
        // The store holds something a flush did not, so a flush that failed
        // is worth asking for again (§5, [`Db::flush_wanted`]). This is
        // the only thing that changes that answer, which is why the retry
        // hangs off a write and not off a clock (§10).
        self.store.flush_failed.set(false);

        // Only when something is recording. Each of these would do nothing
        // with what it was handed otherwise, but the handing was not free: the
        // batch read a second time into a list, and every memtable's bytes
        // summed, on every write of a store nobody was metering.
        if self.store.metrics.recording() {
            for entry in iter_kinds(batch.as_bytes())? {
                self.store.metrics.write_operations[entry].add(1);
            }
            self.store
                .metrics
                .write_size
                .record(batch.as_bytes().len() as u64);
            self.store
                .metrics
                .write_bytes
                .add(batch.as_bytes().len() as u64);
            self.store
                .metrics
                .write_entries
                .record(batch.count() as u64);
            self.store
                .metrics
                .memtable_size
                .set(self.unflushed_bytes() as i64);
            self.saw_records();
        }
        Ok(())
    }

    /// Writes a memtable out if the store has reached its budget, so that
    /// the batch about to be applied has somewhere to go
    /// ([`crate::Options::memtable_size`]).
    ///
    /// **Every** memtable counts, the one a failed flush left frozen
    /// included (§5): the budget is what the store holds, not what one of
    /// its memtables holds. So the first write after a failed flush pays for
    /// the retry, which is the tighter bound and the sooner recovery both —
    /// and a store that cannot shed what it holds refuses writes rather than
    /// growing past the budget, which is where the write stall belongs (§9).
    ///
    /// One flush writes one memtable, and that is enough: what a frozen one
    /// holds arrived while the store was under the budget, so writing it out
    /// puts the store back under it.
    ///
    /// A loop, and not because one flush might not be enough. It is Pebble's
    /// `maybeInduceWriteStall`: a change already underway may be the very
    /// flush this write needs, so the thing to do is wait for it and then
    /// ask again rather than queue up to repeat it. The second look is the
    /// whole point — without it a write would take the permit the moment it
    /// was free and flush a memtable somebody else had just emptied.
    ///
    /// This is a `flush` and not half of one, so it also runs the compaction
    /// the picker chose (§9). A store filled only through `write` would
    /// otherwise pile L0 up for ever, which is the thing a flush was taught
    /// to prevent; a caller who would rather decide when to merge has
    /// [`crate::Options::disable_automatic_compactions`] for it.
    ///
    /// **Reaching the budget is the backstop and not the plan.** A store
    /// with a task waiting on [`Db::flush_wanted`] is told there is a
    /// memtable to write out an eighth of the budget before it fills
    /// ([`Db::share_the_thread`], [`Db::flush_line`]), and that task
    /// freezes it and writes it out while the writes carry on into the fresh
    /// one behind it. Only a store whose flushes have stopped keeping up —
    /// or one with nobody to hand them to — comes down here, and then it is
    /// this loop again.
    ///
    /// **And room in the memtable's arena** for the most the batch's records
    /// can take, `bound` ([`crate::memtable::arena_bound`]). A memtable with
    /// no room for them is written out whatever the budget says. That takes
    /// a batch of gigabytes, or a budget of hundreds of megabytes of small
    /// records: the budget counts keys and values, and a small record's
    /// header and links are several times its size.
    async fn make_room(&self, bound: usize) -> Result<()> {
        loop {
            if (self.unflushed_bytes() as u64) < self.store.memtable_size
                && self.memtable().borrow().fits(bound)
            {
                return Ok(());
            }

            // Somebody else is already changing what the store is made of,
            // and it may be the very flush this write needs (§5). Waiting
            // for them and then looking again is Pebble's loop in
            // `maybeInduceWriteStall`, and it is the difference between a
            // write that waited and a write that waited and then did work
            // nobody needed: without the second look, this would queue for
            // the permit and flush a memtable the other task had just
            // emptied.
            //
            // **This** is the stall §9 names, and the flush below is not: a
            // write doing the work is a write getting on with it, and a
            // write waiting for somebody else's is a write that has stopped.
            if self.changes().underway() {
                self.stalled(crate::metrics::STALL_MEMTABLE).await;
                continue;
            }

            // Nothing to write is nothing this can do about the budget, and
            // saying so rather than trying again is what keeps a store whose
            // budget is smaller than an empty memtable from spinning here.
            if self.flush().await?.is_none() {
                return Ok(());
            }
        }
    }

    /// Tells whoever is waiting that there is a memtable to write out, and
    /// hands the thread back once if there is work on it that this write is
    /// otherwise about to run away from (§9, §10).
    ///
    /// After the room and the depth have been seen to, and not before: a
    /// write that gave the thread away first would come back to a store
    /// somebody else had just made room in, which is the right answer for
    /// the write and the wrong place to decide it — the two waits above
    /// are what §9 names as stalls, and they are what a store reports when
    /// it is behind.
    ///
    /// The second half is the part that is easy to leave out, and without it
    /// the first half does nothing. roble's background work is a task on the
    /// runtime that owns the store, and a task only runs when the thread is
    /// handed back to the executor. A write with the WAL off awaits nothing
    /// that is ever pending — no log append, no disk — so a writer in a loop
    /// polls to completion every time and the flush it asked for never gets
    /// a turn, nor does the merge after it. It would be found out at the
    /// budget, where the write waits for the flush it starved, and at L0's
    /// depth, where it waits for the merge.
    ///
    /// So a write that has work going on beside it gives the thread up once
    /// before taking the write permit — the same bargain a compaction makes
    /// every [`crate::Options::compaction_unit`] entries, from the other
    /// side. It costs a trip through the executor, which is why it is asked
    /// only while something is actually running: a store with nothing going
    /// on adds up what its memtables hold, reads two cells, and carries on.
    async fn share_the_thread(&self) {
        // Waking is what crossing the line *is*: the wait below it is
        // level-triggered, so whoever is parked only looks again when told,
        // and this is the write that has something new to tell them.
        let told = (self.unflushed_bytes() as u64) >= self.flush_line()
            && !self.store.flush_failed.get()
            && self.store.flush_waiters.wake();
        // A change underway is a flush — a compaction holds the permit only
        // to decide and to record (§9) — and a claim is the merge itself.
        if told || self.changes().underway() || self.compacting().underway() {
            crate::work::yield_now().await;
        }
    }

    /// How much a store holds before it starts wanting a memtable written
    /// out, which is an eighth below the budget it stops writing at (§5).
    ///
    /// The eighth is the room the writes that arrive during a flush go into,
    /// and [`crate::memtable::FLUSH_RESERVE`] says why it is an eighth and
    /// not a half. Crossing it does nothing at all unless somebody is
    /// waiting on [`Db::flush_wanted`] to be told: a store on its own
    /// goes on filling the whole budget for the one memtable, and writes the
    /// tables it did before there was anywhere else for a flush to run.
    #[doc(hidden)]
    pub fn flush_line(&self) -> u64 {
        self.store.memtable_size - self.store.memtable_size / crate::memtable::FLUSH_RESERVE
    }

    /// Waits until L0 is shallow enough to accept another table, draining it
    /// if nobody else is ([`crate::Options::l0_stop_writes_threshold`]).
    ///
    /// The other thing a write can be short of room for, and the reason it
    /// is worth waiting over: every read consults the whole of L0, so a
    /// store that let it grow without limit would be trading write latency
    /// it does not have for read latency it cannot bound (§9).
    ///
    /// Nothing happens here for a store told to leave compaction to its
    /// caller. It owns L0's depth as well, and a write that waited for a
    /// merge nobody was going to run would wait for ever — which is what
    /// Pebble does in that configuration, and is a worse answer than letting
    /// the caller have what it asked for.
    async fn drain_l0(&self) -> Result<()> {
        if self.automatic_compactions_disabled() {
            return Ok(());
        }
        loop {
            // A level cannot have more layers than tables, so one with fewer
            // tables than the line is not past it, and counting the layers —
            // a list of L0's tables built, sorted and compared pairwise — is
            // only for the store that might be. This runs on every write.
            if (self.version_set().version.level(0).len() as u64)
                < self.store.l0_stop_writes_threshold
            {
                return Ok(());
            }
            // In layers, which is what the line is counted in: a store
            // holding twelve tables a read crosses in one seek is not deep
            // (§9, `crate::pick::l0_depth`).
            let in_l0 = crate::pick::l0_depth(&self.version_set().version);
            if in_l0 < self.store.l0_stop_writes_threshold {
                return Ok(());
            }
            // Both of the things the merge this needs can be behind: the
            // permit, which a compaction holds to decide and to record, and
            // the claim it holds for the merge itself with no permit at all
            // (§9, `crate::change::Compacting`).
            if self.changes().underway() || self.compacting().underway() {
                self.stalled(crate::metrics::STALL_L0).await;
                continue;
            }
            // The picker prefers L0 at this depth, so the compaction it
            // chooses is the L0 one (`crate::pick`). Nothing to pick is
            // nothing this can do about the depth, and the alternative to
            // saying so is spinning on a version that will not change.
            if self.pick().is_none() {
                return Ok(());
            }
            // One merge and no more: an L0 compaction takes the whole of L0,
            // because its tables overlap each other, so there is nothing
            // left to look at again. The loop above is for the other branch,
            // where somebody else's merge is what this is waiting on.
            return self.compact_once().await.map(|_| ());
        }
    }

    /// Waits for the change already underway, and records that a write
    /// stopped for it (§9).
    ///
    /// Queued for the permit and then let go of again, because what a write
    /// wants here is not the permit but the state whoever holds it leaves
    /// behind. By the time it is handed over, the change that was underway
    /// has finished and the question is worth asking again.
    async fn stalled(&self, why: usize) {
        self.store.metrics.write_stalls[why].add(1);
        let _timer = self.store.metrics.write_stall[why].start();
        if self.changes().underway() {
            drop(self.changes().begin().await);
        } else {
            // A merge, which holds no permit: there is nothing to queue for,
            // only the claim to wait out (§9).
            self.compacting().settled().await;
        }
    }

    /// The highest sequence number any read may see.
    pub(crate) fn last_seq_num(&self) -> u64 {
        self.store.next_seq.get().saturating_sub(1)
    }

    /// The memtable a write goes to, which a flush may replace afterwards.
    pub(crate) fn memtable(&self) -> std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>> {
        std::rc::Rc::clone(&self.store.memtable.borrow())
    }

    /// The memtable a flush is writing out, if there is one.
    pub(crate) fn frozen(
        &self,
    ) -> Option<std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>>> {
        self.store.frozen.borrow().clone()
    }

    /// Every memtable a read has to look in: the one writes go to, and the
    /// one a flush is writing out if there is one.
    ///
    /// The order is for a reader's convenience and not for correctness.
    /// Entries win on the sequence numbers they carry, wherever they are
    /// found (§4) — which is also why a key held by both is not a problem to
    /// resolve here.
    pub(crate) fn memtables(
        &self,
    ) -> Vec<std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>>> {
        self.memtables_each().collect()
    }

    /// The same, without a vector to hold them.
    ///
    /// A read looks in these twice per lookup and wants neither copy, so the
    /// set is an iterator and `memtables` is the one caller that still needs
    /// it collected.
    pub(crate) fn memtables_each(
        &self,
    ) -> impl Iterator<Item = std::rc::Rc<std::cell::RefCell<crate::memtable::Memtable>>> {
        std::iter::once(self.memtable()).chain(self.frozen())
    }

    /// The directory the database lives in.
    pub fn dir(&self) -> &Path {
        &self.store.dir
    }

    /// The format major version the database was written in.
    pub fn format_version(&self) -> u64 {
        self.store.format_version
    }

    /// The log this store is appending to, if it has one.
    ///
    /// Not the same as the MANIFEST's `min_unflushed_log_num`, which can name
    /// a log that was never created — a database Pebble wrote with the WAL
    /// disabled has it at zero. The store writes to the newest log it
    /// replayed.
    #[doc(hidden)]
    pub fn current_log(&self) -> Option<u64> {
        self.store.log.borrow().as_ref().map(|l| l.log_num)
    }

    /// How many bytes of writes no table holds yet.
    ///
    /// What a caller watches to decide when to flush: §8 sizes a memtable at
    /// 4 MiB, Pebble's `MemTableSize`.
    pub fn unflushed_bytes(&self) -> usize {
        self.memtables_each().map(|m| m.borrow().bytes()).sum()
    }

    /// The MANIFEST this store is appending to.
    #[doc(hidden)]
    pub fn manifest_filename(&self) -> String {
        self.store.manifest.borrow().filename.clone()
    }

    /// Every `marker.` file the directory holds, sorted, current and obsolete
    /// alike.
    #[doc(hidden)]
    pub fn markers(&self) -> Vec<String> {
        self.store.markers.borrow().clone()
    }

    /// Which iteration of `marker.manifest.*` names the current MANIFEST.
    pub(crate) fn manifest_marker_iter(&self) -> u64 {
        self.store.manifest.borrow().marker_iter
    }

    /// How many readers this store has open for each of its tables
    /// (`crate::obsolete`).
    pub(crate) fn readers(&self) -> &std::rc::Rc<crate::obsolete::Readers> {
        &self.store.readers
    }

    /// The output tables a compaction is in the middle of writing
    /// (`crate::obsolete`).
    pub(crate) fn pending(&self) -> &crate::obsolete::Pending {
        &self.store.pending
    }

    /// The versions a reader still holds after an edit replaced them
    /// (`crate::obsolete`).
    pub(crate) fn pinned(&self) -> &crate::obsolete::Pinned {
        &self.store.pinned
    }

    /// How this store opens its tables, for a scan or a snapshot to open
    /// theirs with as they reach them.
    pub(crate) fn tables(&self) -> std::rc::Rc<Tables<F>> {
        std::rc::Rc::clone(&self.store.tables)
    }

    /// Lets go of the table cache's reader for one of this store's tables.
    pub(crate) fn forget_reader(&self, file_num: u64) {
        self.store
            .caches
            .forget_table(self.store.store_id, file_num);
    }

    /// The tables the compaction underway is reading (§9).
    pub(crate) fn compacting(&self) -> &crate::change::Compacting {
        &self.store.compacting
    }

    /// Waits until no compaction is underway.
    ///
    /// For a caller waiting for the store's own merge task (§9) to drain
    /// what the picker has chosen: it parks while a merge runs and returns
    /// once none does, whether or not the picker has more, so the caller
    /// asks [`Db::pick`] again rather than polling it. Waiting for the
    /// picker to have work would not do, because once the last merge
    /// finishes there is none and may never be again.
    #[doc(hidden)]
    pub async fn compaction_settled(&self) {
        self.compacting().settled().await
    }

    /// Waits until there is a memtable worth writing out.
    ///
    /// What the store's flush task waits on ([`Db::spawn_background`]), and
    /// the half of its background work that takes the flush off the write
    /// that found the memtable full (§5). A write tells whoever is parked
    /// here an eighth of the budget before it fills; the task freezes that
    /// memtable and writes it out while the writes carry on into the fresh
    /// one, which is what the eighth is kept back for.
    ///
    /// Not part of the API: public only so that a test can stand in for the
    /// task, with the store's own turned off
    /// ([`crate::Options::background_tasks`]).
    ///
    /// Its own wait and not [`Db::compaction_wanted`]'s, because the two
    /// have to be able to run at once. A merge is the longest thing a store
    /// does and it holds no permit while it runs (§9), so a flush can go
    /// through the middle of one — but only if something is there to run it,
    /// and one task cannot be in two places. A caller that runs only the
    /// compaction task gets its flushes back inside its writes a memtable
    /// later.
    ///
    /// Level-triggered and asked again on every poll, as
    /// [`Db::compaction_wanted`] is, so a task that starts after the
    /// line was crossed is told at once. The two exceptions are both
    /// "later with no clock to say when" (§10): a change already underway
    /// may be the very flush this would run, so this waits for it and looks
    /// again rather than queueing to repeat it — Pebble's loop in
    /// `maybeInduceWriteStall`, which `Db::make_room` runs for the same
    /// reason; and a flush that **failed** is not wanted again until the
    /// store has taken another write, because until then it would write out
    /// the same memtable to the same disk and fail the same way.
    #[doc(hidden)]
    pub async fn flush_wanted(&self) {
        std::future::poll_fn(|cx| {
            if self.store.stopped.get() {
                return std::task::Poll::Ready(());
            }
            if self.changes().underway() {
                self.changes().park(cx);
                return std::task::Poll::Pending;
            }
            let held = self.unflushed_bytes() as u64;
            // A reader never flushes, however much its replay brought back.
            if self.store.read_only
                || self.store.flush_failed.get()
                || held == 0
                || held < self.flush_line()
            {
                self.store.flush_waiters.park(cx);
                return std::task::Poll::Pending;
            }
            std::task::Poll::Ready(())
        })
        .await
    }

    /// Tells the tasks waiting beside this store that nothing more is
    /// coming, so they can end and let go of it (§9).
    ///
    /// What closing and dropping the store start with: a parked task has to
    /// be woken by whatever it is parked on. From here both waits return at
    /// once, [`Db::running`] is false, and the last task to let go is what
    /// lets the store's state be freed.
    ///
    /// Nothing else changes, but for one thing: a store that has been
    /// stopped still reads, still writes, and still flushes inside its
    /// writes, but a flush no longer goes on to the merge nobody is waiting
    /// for, since closing waits for the flush in flight and should not wait
    /// for a merge it started.
    #[doc(hidden)]
    pub fn stop(&self) {
        self.store.stopped.set(true);
        self.store.flush_waiters.wake();
        self.store.compaction_waiters.wake();
    }

    /// Waits for the store's background work to stop, then releases the
    /// directory.
    ///
    /// The flush or merge in flight runs to its end first; nothing new is
    /// started. Once this returns, the directory can be opened again at once,
    /// which dropping the store promises only when nothing was in flight.
    ///
    /// It does not flush. With the WAL off ([`crate::Wal::Off`]),
    /// what the memtable holds is gone with the store unless
    /// [`Db::flush`] wrote it out first.
    pub async fn close(self) -> Result<()> {
        self.wind_down().await;
        // Released here rather than by the drop below, which would leave the
        // file's close to finish after this returns.
        let lock = self.store._lock.borrow_mut().take();
        match lock {
            Some(lock) => self.store.fs.unlock(lock).await,
            None => Ok(()),
        }
    }

    /// Stops the background tasks and waits until every one has ended.
    pub(crate) async fn wind_down(&self) {
        self.stop();
        std::future::poll_fn(|cx| {
            if self.store.tasks.get() == 0 {
                return std::task::Poll::Ready(());
            }
            self.store.tasks_done.park(cx);
            std::task::Poll::Pending
        })
        .await
    }

    /// Starts the tasks that flush and compact in the background (§5, §9).
    ///
    /// Each holds a handle of its own on the store's state, and each counts
    /// itself in while it runs, so [`Db::close`] knows when they are gone.
    /// The merge task is left out for a store told to leave compaction to
    /// its caller: it would run exactly the merges that option is there to
    /// hold back.
    pub(crate) fn spawn_background<E: Env<Fs = F>>(&self, env: &E) {
        let flusher = self.task_handle();
        env.spawn(async move {
            while flusher.running() {
                flusher.flush_wanted().await;
                if !flusher.running() {
                    break;
                }
                let _working = Working::of(&flusher.store);
                if let Err(e) = flusher.flush().await {
                    // Nobody to hand it to. The store has taken note
                    // (`saw_flush_failure`) and asks again after the next
                    // write; a failure that lasts reaches a write at the
                    // budget, which flushes inline and gets it itself.
                    tracing::warn!(dir = %flusher.store.dir.display(), error = %e, "background flush failed");
                }
            }
        });
        if self.store.disable_automatic_compactions {
            return;
        }
        let merger = self.task_handle();
        env.spawn(async move {
            while merger.running() {
                merger.compaction_wanted().await;
                if !merger.running() {
                    break;
                }
                let _working = Working::of(&merger.store);
                if let Err(e) = merger.compact_once().await {
                    // Not asked for again until the version changes
                    // (`saw_compaction_failure`), so this is not a spin.
                    tracing::warn!(dir = %merger.store.dir.display(), error = %e, "background compaction failed");
                }
            }
        });
    }

    /// A handle for a background task: the same state, counted in
    /// [`Store::tasks`] until it is dropped, and with no say over the
    /// directory.
    fn task_handle(&self) -> Db<F> {
        self.store.tasks.set(self.store.tasks.get() + 1);
        Db {
            store: std::rc::Rc::clone(&self.store),
            owner: false,
        }
    }

    /// Whether the tasks beside this store should keep going.
    ///
    /// False once [`Db::stop`] has been called: the condition the store's
    /// own loops are written around ([`Db::spawn_background`]).
    #[doc(hidden)]
    pub fn running(&self) -> bool {
        !self.store.stopped.get()
    }

    /// Refuses a change to the directory if this store was opened read-only
    /// ([`open_read_only`]).
    ///
    /// Called first by everything public that writes, flushes, compacts,
    /// rotates, sweeps or destroys, before it has taken anything.
    pub(crate) fn writable(&self) -> Result<()> {
        if self.store.read_only {
            return Err(Error::ReadOnly);
        }
        Ok(())
    }

    /// Takes account of a flush that failed (§5).
    pub(crate) fn saw_flush_failure(&self) {
        self.store.flush_failed.set(true);
    }

    /// Waits until there is a compaction worth running.
    ///
    /// What the store's merge task waits on ([`Db::spawn_background`]). Not
    /// part of the API: public only so that a test can stand in for the
    /// task, with the store's own turned off
    /// ([`crate::Options::background_tasks`]).
    ///
    /// A flush that finds somebody waiting here leaves the merge to them and
    /// returns; a flush that finds nobody runs it where it stands (§9). So a
    /// store with a task like that one stops paying for merges inside its
    /// writes, and a store without one behaves exactly as it did.
    ///
    /// A task is not told while another compaction is underway, because the
    /// picker would name the tables that one has claimed and `compact_once`
    /// would stand down — and then this would say yes again at once, which
    /// is a spin and not a wait.
    ///
    /// Level-triggered, and asked again on every poll, so a task that starts
    /// after the work appeared is told at once rather than waiting for a
    /// flush that may not come. The one exception is a compaction that
    /// **failed**: that is not wanted again until the version changes,
    /// because the picker would give the same answer against the same
    /// version and asking for it again at once is a spin rather than a
    /// retry. The next flush is what makes it a retry.
    #[doc(hidden)]
    pub async fn compaction_wanted(&self) {
        std::future::poll_fn(|cx| {
            // Nothing more is coming, so the task around this is meant to
            // end rather than wait ([`Db::stop`]).
            if self.store.stopped.get() {
                return std::task::Poll::Ready(());
            }
            // Somebody is already on it. Waiting for them is the only answer
            // that does not spin: the picker would name the tables they have
            // claimed, `compact_once` would stand down, and this would say
            // yes again at once (§9, `crate::change::Compacting`).
            if self.store.compacting.underway() {
                self.store.compacting.park(cx);
                return std::task::Poll::Pending;
            }
            // A reader never compacts, whatever the picker would choose. A
            // table a deletion hides whole is work too, which the merge
            // drops before it picks (`Db::compact_once`).
            if self.store.read_only
                || self.store.compaction_failed.get()
                || (self.pick().is_none()
                    && self.hidden_tables().is_ok_and(|hidden| hidden.is_empty()))
            {
                self.store.compaction_waiters.park(cx);
                return std::task::Poll::Pending;
            }
            std::task::Poll::Ready(())
        })
        .await
    }

    /// Takes account of the version having changed: a compaction that failed
    /// is worth trying again, and anybody waiting to be told there is work is
    /// woken.
    ///
    /// Says whether it woke anybody, which is how a flush knows whether the
    /// merge is somebody else's now (§9).
    pub(crate) fn version_changed(&self) -> bool {
        self.store.compaction_failed.set(false);
        self.store.compaction_waiters.wake()
    }

    /// Takes account of a compaction that failed.
    pub(crate) fn saw_compaction_failure(&self) {
        self.store.compaction_failed.set(true);
    }

    /// The permit every operation that changes what the database is made of
    /// takes first (§5, `crate::change`).
    pub(crate) fn changes(&self) -> &crate::change::Changes {
        &self.store.changes
    }

    /// Whether a change to the MANIFEST has failed, which is the end of this
    /// store's writing life (`crate::flush`).
    pub(crate) fn manifest_failed(&self) -> bool {
        self.store.manifest_failed.get()
    }

    /// Refuses, once a change to the MANIFEST has failed, anything that would
    /// write a table or an edit or sweep a file (`crate::flush`).
    pub(crate) fn recording(&self) -> Result<()> {
        if self.manifest_failed() {
            return Err(Error::Corrupt(
                "an earlier change to the MANIFEST failed, so this store records no more; \
                 reopen the database"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Takes account of a change to the MANIFEST that failed: an append, or
    /// the move to a new one (`crate::rotate`).
    pub(crate) fn saw_manifest_failure(&self) {
        self.store.manifest_failed.set(true);
    }

    /// How many bytes a store holds before a write writes a memtable out
    /// itself (§4), as [`crate::Options`] was asked for.
    ///
    /// The backstop, not the line a flush is usually started at: that is
    /// [`Db::flush_line`], an eighth below this (§5).
    #[doc(hidden)]
    pub fn memtable_size(&self) -> u64 {
        self.store.memtable_size
    }

    /// How large the MANIFEST may grow before a flush replaces it
    /// (`crate::rotate`), as [`crate::Options`] was asked for.
    pub(crate) fn max_manifest_bytes(&self) -> u64 {
        self.store.max_manifest_bytes
    }

    /// How many tables L0 may hold before the picker wants it compacted.
    #[doc(hidden)]
    pub fn l0_compaction_threshold(&self) -> u64 {
        self.store.l0_compaction_threshold
    }

    /// How many tables L0 may hold before a write waits for it to drain
    /// (§9).
    #[doc(hidden)]
    pub fn l0_stop_writes_threshold(&self) -> u64 {
        self.store.l0_stop_writes_threshold
    }

    /// How many bytes L1 may hold, each level below it ten times more.
    pub(crate) fn lbase_max_bytes(&self) -> u64 {
        self.store.lbase_max_bytes
    }

    /// How many entries a compaction merges before it hands the thread back.
    pub(crate) fn compaction_unit(&self) -> u64 {
        self.store.compaction_unit
    }

    /// What a compaction's tables are compressed with.
    pub(crate) fn compression(&self) -> roble_format::block::Codec {
        self.store.compression
    }

    /// How large a table a compaction into `level` aims to write.
    ///
    /// Pebble's `TargetFileSizes`: L0's, then twice that for each level
    /// below. Deeper levels hold more and are rewritten less often, so
    /// larger files there cost fewer of them.
    #[doc(hidden)]
    pub fn target_file_size(&self, level: u32) -> u64 {
        self.store
            .target_file_size
            .saturating_mul(1u64.checked_shl(level).unwrap_or(u64::MAX))
    }

    /// Points the store at a MANIFEST the marker now names.
    ///
    /// Called only after the marker has moved, and deliberately infallible:
    /// past that point an append that still went to the old file would be an
    /// append a reopen never sees.
    pub(crate) fn install_manifest(&self, filename: String, marker_iter: u64, marker: String) {
        *self.store.manifest.borrow_mut() = Manifest {
            filename,
            marker_iter,
        };
        let mut markers = self.store.markers.borrow_mut();
        markers.push(marker);
        markers.sort();
    }

    /// Drops names the obsolete sweep removed from the marker list.
    pub(crate) fn forget_markers(&self, removed: &[String]) {
        self.store
            .markers
            .borrow_mut()
            .retain(|m| !removed.contains(m));
    }

    /// Takes note of how many entries a table holds.
    pub(crate) fn saw_table_entries(&self, file_num: u64, entries: u64) {
        if !self.store.metrics.recording() {
            return;
        }
        if self
            .store
            .tables
            .entries
            .borrow_mut()
            .insert(file_num, entries)
            .is_none()
        {
            self.recount_records();
        }
    }

    /// Takes note of the range deletions a table the store wrote holds, once
    /// the version names it.
    pub(crate) fn saw_table_deletions(
        &self,
        file_num: u64,
        deletions: &[roble_format::rangedel::Tombstone],
    ) {
        if let Some(deletions) = crate::pick::Deletions::of(deletions) {
            self.store
                .tables
                .deletions
                .borrow_mut()
                .insert(file_num, deletions);
        }
    }

    /// Takes note that a table the store wrote holds no deletion, once the
    /// version names it.
    pub(crate) fn saw_table_without_deletions(&self, file_num: u64) {
        self.store
            .tables
            .without_deletions
            .borrow_mut()
            .insert(file_num);
    }

    /// Whether a table holds no deletion, of a key or of a range.
    ///
    /// Known of a table the store wrote since it opened, which is then not
    /// opened to be asked. Any other says so in its properties, and one whose
    /// properties do not is taken to hold some.
    pub(crate) async fn holds_no_deletion(&self, file_num: u64) -> Result<bool> {
        if self
            .store
            .tables
            .without_deletions
            .borrow()
            .contains(&file_num)
        {
            return Ok(true);
        }
        Ok(self.open_table(file_num).await?.deletions == Some(0))
    }

    /// Forgets which tables hold no deletion, but for the `live` ones.
    pub(crate) fn forget_tables_except(&self, live: &std::collections::BTreeSet<u64>) {
        self.store
            .tables
            .without_deletions
            .borrow_mut()
            .retain(|file_num| live.contains(file_num));
    }

    /// The tables a range deletion above them hides entirely, which a
    /// compaction can drop without reading them (`crate::pick::hidden`), but
    /// none a compaction underway has claimed.
    ///
    /// Forgets on the way the deletions of tables the version has let go,
    /// and of those in the deepest level holding a table, which have nothing
    /// below them to hide; the next compaction to rewrite them drops them
    /// (`crate::compact`). Nothing is lost by it: a level below gains tables
    /// only from a compaction out of that one, which writes them, and what a
    /// compaction writes is learned again.
    pub(crate) fn hidden_tables(&self) -> Result<Vec<(u32, u64)>> {
        let versions = self.version_set();
        let version = &versions.version;
        let deepest = (0..roble_format::manifest::NUM_LEVELS)
            .rev()
            .find(|&level| !version.level(level).is_empty())
            .unwrap_or(0);
        let above: std::collections::BTreeSet<u64> = (0..deepest)
            .flat_map(|level| version.level(level).iter().map(|t| t.file_num))
            .collect();
        let mut known = self.store.tables.deletions.borrow_mut();
        known.retain(|file_num, _| above.contains(file_num));
        crate::pick::hidden(&versions.version, &known, |table| {
            self.compacting().holds(table)
        })
    }

    /// Re-adds the tables' known counts, dropping those the version has let
    /// go, and restates the estimate.
    ///
    /// Only where the version changes or a table's count is first learned:
    /// the sum walks every table, and a write must not.
    pub(crate) fn recount_records(&self) {
        if !self.store.metrics.recording() {
            return;
        }
        let live = self.version_set().version.table_file_nums();
        let mut known = self.store.tables.entries.borrow_mut();
        known.retain(|file_num, _| live.contains(file_num));
        self.store
            .records_in_tables
            .set(known.values().copied().sum::<u64>());
        drop(known);
        self.saw_records();
    }

    /// Restates the estimate from what the tables and the memtable hold.
    ///
    /// Only while something is recording, which both callers have checked:
    /// a write before its other metrics, and `recount_records`.
    pub(crate) fn saw_records(&self) {
        let in_memory: usize = self.memtables().iter().map(|m| m.borrow().len()).sum();
        self.store
            .metrics
            .records
            .set((self.store.records_in_tables.get() + in_memory as u64) as i64);
    }

    /// Restates how much of the disk the directory takes.
    ///
    /// Called where files appear or disappear — a flush, a compaction — and
    /// only when something is recording, since it costs a walk of the
    /// directory. A failure is dropped rather than reported: a metric that
    /// could not be measured is not a reason to fail the work it describes.
    pub(crate) async fn measure_disk(&self) {
        if !self.store.metrics.recording() {
            return;
        }
        let _ = self.disk_usage().await;
    }

    /// Bytes of every file in this store's directory.
    ///
    /// Measured from the directory rather than summed from the version, so it
    /// takes in the MANIFEST, the logs, the markers and anything obsolete the
    /// sweep has not collected yet — the number `roble.disk.size` reports, and
    /// this is what refreshes it. Pebble answers the same question from the
    /// other side, adding up the sizes it tracks (`Metrics.DiskSpaceUsage`),
    /// which is a sum of what it believes rather than of what is there.
    ///
    /// It walks the directory, so it is a call to make when something asks
    /// and not one to make on a timer.
    pub async fn disk_usage(&self) -> Result<u64> {
        let usage = self.store.fs.disk_usage(&self.store.dir).await?;
        self.store.metrics.disk_size.set(usage.used_bytes as i64);
        Ok(usage.used_bytes)
    }

    /// The filesystem this store's files live in.
    pub(crate) fn fs(&self) -> &F {
        &self.store.fs
    }

    /// The version set, for a flush to add to.
    pub(crate) fn versions_mut(&self) -> std::cell::RefMut<'_, VersionSet> {
        self.store.versions.borrow_mut()
    }

    /// Applies an edit a flush or a compaction has made durable.
    ///
    /// The one place a version stops being current, and so the one place a
    /// reader can be left holding one the store no longer does: noting it
    /// here is what keeps the sweep off the tables that reader has still to
    /// open (`crate::obsolete::Pinned`).
    pub(crate) fn apply_edit(&self, edit: &VersionEdit) -> Result<()> {
        let mut versions = self.store.versions.borrow_mut();
        self.store.pinned.retiring(&versions.version);
        versions.apply(edit)
    }

    /// Freezes the memtable a flush is about to write out, puts a fresh one
    /// in front of it, and — with a WAL — points the store at the log
    /// `log_num` names, which must already exist.
    ///
    /// The memtable and the log move **together**, in one step with nothing
    /// awaited between them. A write that landed in between would be in the
    /// new memtable and the old log, or the old memtable and the new log,
    /// and either way the edit this flush is about to append would retire a
    /// log holding a record no table has.
    ///
    /// Any open scan keeps reading the memtable it started with: a flush
    /// replaces the handle and never the contents (§4).
    ///
    /// Takes the writer permit as proof that no write is under way, and none
    /// can start until the caller lets go of it (§5, `crate::change`).
    pub(crate) async fn freeze_memtable(
        &self,
        log_num: Option<u64>,
        _writing: &crate::change::Writing<'_>,
    ) -> Result<()> {
        // Opened before anything moves, because this is the only part that
        // can fail. A store left pointing at a log it could not open is a
        // store that cannot write, and this is a flush, not a write.
        let log = match log_num {
            Some(log_num) => Some(self.open_log(log_num).await?),
            None => None,
        };
        // It files its keys for reads of one key if the one it replaces did,
        // or was searched by such a read (`Memtable::filing`).
        let filing = self.store.memtable.borrow().borrow().files_next();
        let fresh = std::rc::Rc::new(std::cell::RefCell::new(
            crate::memtable::Memtable::with_budget(
                self.last_seq_num().wrapping_add(1),
                self.store.memtable_size as usize,
            )
            .filing(filing),
        ));
        let old = std::mem::replace(&mut *self.store.memtable.borrow_mut(), fresh);
        *self.store.frozen.borrow_mut() = Some(old);
        if let Some(log) = log {
            // The log's number is spent here rather than taken, because from
            // here the store is writing to it and nothing can put that back.
            // `crate::rotate` draws the same line in the other place a file
            // number outlives the operation that asked for it.
            self.versions_mut().next_file_num = log.log_num + 1;
            *self.store.log.borrow_mut() = Some(log);
            self.store.log_followed.set(false);
        }
        Ok(())
    }

    /// Forgets the frozen memtable, now that a table holds what it held.
    pub(crate) fn thaw(&self) {
        *self.store.frozen.borrow_mut() = None;
    }

    /// Whether this store was opened with the WAL off.
    #[doc(hidden)]
    pub fn wal_disabled(&self) -> bool {
        self.store.disable_wal
    }

    /// Whether this store leaves compaction to its caller (§9).
    pub(crate) fn automatic_compactions_disabled(&self) -> bool {
        self.store.disable_automatic_compactions
    }

    /// Holds off every write, once the one under way has finished, until the
    /// guard is dropped.
    ///
    /// What a flush takes around moving the store to its next log: from the
    /// sync of the log it moves past to the swap in
    /// [`Db::freeze_memtable`], a write would land somewhere this flush has
    /// already decided about.
    pub(crate) async fn hold_writes(&self) -> crate::change::Writing<'_> {
        self.store.writers.begin().await
    }

    /// Syncs the log the store is writing to, which a flush is about to move
    /// past.
    ///
    /// A log a later one follows is replayed strictly, by roble and by Pebble
    /// alike: a bad record in it is corruption rather than a torn tail,
    /// because it was complete when the next one was created. Without a sync
    /// on every write ([`crate::Wal::Buffered`], or `write_raw` asked not to)
    /// that is only so once this has run. Skipped, a machine crash after the
    /// next log's name is durable keeps whatever part of this one's last
    /// page the disk got to, and a record cut there leaves a directory
    /// neither engine opens. Pebble's `rotateWAL` closes the old log, which
    /// syncs it, before it creates the next one, for the same reason.
    ///
    /// Takes the writer permit as proof that nothing lands on the log between
    /// this sync and the swap that moves the store off it. A flush that fails
    /// in between has still perhaps made the next log's name durable — on a
    /// real filesystem even its create can — so from here until a swap moves
    /// the store off this log, every write to it is synced as well.
    ///
    /// Cut first, if a write that went wrong left its record past the log's
    /// end and could not cut it away itself (`Db::cut_log`): synced here,
    /// that record would be durable in a log a later one follows, and
    /// replayed although nothing was applied for it.
    pub(crate) async fn sync_log(&self, writing: &crate::change::Writing<'_>) -> Result<()> {
        self.cut_log(writing).await?;
        let disk = std::rc::Rc::clone(&self.wal_log().disk);
        let _timer = self.store.metrics.sync_duration.start();
        disk.sync(Default::default()).await?;
        self.store.log_followed.set(true);
        Ok(())
    }

    /// Cuts the log back to the end of the last record a write committed to,
    /// if a write that failed, or was dropped part-way, may have left bytes
    /// past it.
    ///
    /// Those bytes are a record nothing was applied for, whose caller was
    /// told it failed or never heard, and whose sequence numbers the next
    /// write takes. Left in the file they are trouble whatever comes next.
    /// The next record is written where they begin, and a shorter one leaves
    /// the rest of them behind it: harmless while this is the newest log,
    /// whose end both engines read leniently, but a flush leaves this log
    /// behind a newer one before its edit retires it, and a crash in between
    /// leaves a log, read strictly, that does not read to its end. A sync
    /// makes them durable — the flush's of the log it moves past among them —
    /// and a replay then brings back the write that failed, at the sequence
    /// number the next write took too: a delete of the same key loses to it.
    /// And with nothing after them, the next open replays them all the same,
    /// as the last record of the last log.
    ///
    /// So a write that fails calls this before it hands back its error, and
    /// the next write and the flush's sync of the log call it again before
    /// they touch the log, for a write whose own cut failed too or that was
    /// dropped while it waited. The open cuts the log it carries on in for
    /// the same reason. Not synced here: [`Disk::sync`] covers a file's
    /// length, so whichever sync of the log comes next, the next record's or
    /// the flush's, makes the cut durable with it. A cut that fails leaves
    /// the mark: a write that was failing anyway hands back its own error,
    /// and the next write or the flush fails before it touches the log.
    ///
    /// Pebble has nothing to cut: its log writer only appends, and once a
    /// sync fails it writes nothing more to that log, failing the writes
    /// after it. roble carries on in the same log, and this is what that
    /// costs.
    ///
    /// Takes the writer permit as proof that no write is in flight: a write
    /// marks the log before it waits on the disk, and a cut in the middle of
    /// one would take its record away.
    async fn cut_log(&self, _writing: &crate::change::Writing<'_>) -> Result<()> {
        let (disk, at) = {
            let log = self.wal_log();
            if !log.stray {
                return Ok(());
            }
            (std::rc::Rc::clone(&log.disk), log.at)
        };
        disk.set_len(at as u64).await?;
        self.wal_log().stray = false;
        Ok(())
    }

    /// The log a write appends to and a flush syncs, for a store that writes
    /// with the WAL on, which always has one: the open carries on in the log
    /// it replayed or creates one, and a flush only ever swaps it for the next.
    fn wal_log(&self) -> std::cell::RefMut<'_, Log<F::Disk>> {
        std::cell::RefMut::map(self.store.log.borrow_mut(), |log| {
            log.as_mut()
                .expect("a store that writes with the WAL on has a log")
        })
    }

    /// Opens an existing log for appending, without pointing the store at
    /// it: that is a step of its own, taken with the memtable.
    async fn open_log(&self, log_num: u64) -> Result<Log<F::Disk>> {
        let path = self
            .store
            .dir
            .join(roble_format::files::log_filename(log_num));
        let disk = self.store.fs.open(&path, Access::ReadWrite).await?;
        Ok(Log {
            disk: std::rc::Rc::new(disk),
            log_num,
            at: 0,
            stray: false,
        })
    }

    /// What the MANIFEST says, as it stands: a copy, for roble's own tests
    /// and tools, which read counters and tables [`Db::levels`] does not show.
    ///
    /// Owned rather than a borrow of the store's own, so that a caller can
    /// hold it across an `.await` while a flush or a compaction applies an
    /// edit. Cheap: the version inside is shared, not copied.
    #[doc(hidden)]
    pub fn versions(&self) -> VersionSet {
        self.store.versions.borrow().clone()
    }

    /// The store's own version set, borrowed.
    ///
    /// Never held across an `.await`: an edit applied meanwhile would find
    /// it borrowed.
    pub(crate) fn version_set(&self) -> std::cell::Ref<'_, VersionSet> {
        self.store.versions.borrow()
    }

    /// The open reader for one table, from the cache or freshly opened.
    ///
    /// Opening one reads its footer, metaindex, properties, index, filter and
    /// tombstones — never the whole file — and the reader keeps the file open
    /// for the data blocks that follow.
    pub(crate) async fn open_table(
        &self,
        file_num: u64,
    ) -> Result<std::rc::Rc<crate::table::OpenTable<F::Disk>>> {
        if let Some(held) = self.store.tables.cached(file_num) {
            return Ok(held);
        }
        let (table, learned) = self.store.tables.opened(file_num).await?;
        if learned {
            self.recount_records();
        }
        Ok(table)
    }

    /// Renders what the directory says, in the text the Go harness's
    /// `db-fixture` prints from Pebble's own reader.
    ///
    /// The two are compared character for character (§12), which is why this
    /// prints only what both can vouch for: the markers, the format version,
    /// and the tables at each level. The MANIFEST's counters are roble's to
    /// report and Pebble exposes no public accessor for them, so they are
    /// asserted separately rather than smuggled into a comparison that would
    /// then only be checking roble against itself.
    #[doc(hidden)]
    pub fn dump(&self) -> Result<String> {
        use std::fmt::Write as _;

        let mut out = String::new();
        for m in self.store.markers.borrow().iter() {
            let _ = writeln!(out, "marker {m}");
        }
        let _ = writeln!(out, "format-version {}", self.store.format_version);
        for (level, tables) in self.store.versions.borrow().version.levels() {
            if tables.is_empty() {
                continue;
            }
            let _ = writeln!(out, "level {level}");
            for t in tables {
                let _ = writeln!(
                    out,
                    "  table {} size={} seq={}..{}",
                    files::file_num(t.file_num),
                    t.size,
                    t.smallest_seq_num,
                    t.largest_seq_num
                );
                let _ = writeln!(out, "    smallest {}", internal_key(&t.smallest)?);
                let _ = writeln!(out, "    largest  {}", internal_key(&t.largest)?);
            }
        }
        Ok(out)
    }
}

/// How a store opens its tables: through the table cache, and from its
/// directory when the cache does not hold one.
///
/// Apart from [`Db`] and shared by `Rc`, because a scan outlives the
/// call that made it and opens tables as it reaches them (`crate::scan`), so
/// it needs everything opening one takes without a borrow of the store. Each
/// field is a handle the store holds as well.
pub(crate) struct Tables<F: Fs> {
    fs: F,
    dir: PathBuf,
    caches: crate::cache::Caches<F>,
    store_id: u64,
    metrics: std::rc::Rc<crate::metrics::Metrics>,
    readers: std::rc::Rc<crate::obsolete::Readers>,
    /// How many entries each table is known to hold, learned when it is
    /// opened.
    ///
    /// The records a store holds is not a number any MANIFEST records: it is
    /// in each table's properties block, which is read when the table is
    /// opened. So rather than opening every table at once — which would make
    /// an open pay for a metric — a store learns a table's count the first
    /// time something has reason to read it, and the estimate climbs to the
    /// truth as the store is used. A flush and a compaction know their own
    /// outputs outright, so a store that writes is exact from the start.
    ///
    /// Here rather than on the store so that a scan's opening teaches it too.
    /// A count a scan learns joins the estimate at the store's next recount,
    /// since a scan cannot reach the version to make one.
    entries: std::cell::RefCell<std::collections::BTreeMap<u64, u64>>,
    /// The range deletions of each table known to hold any, learned the way
    /// `entries` is and for the same reason: from the tables a flush or a
    /// compaction writes, and from every table something opens.
    ///
    /// What the picker weighs a delete-only compaction against
    /// (`crate::pick::hidden`). A store that has just opened knows none of
    /// its tables' deletions, so it drops nothing under a table until
    /// something has opened that table, or written it; Pebble reads every
    /// table's in the background after it opens instead.
    deletions: std::cell::RefCell<std::collections::BTreeMap<u64, crate::pick::Deletions>>,
    /// The tables a compaction wrote since the store opened that hold no
    /// deletion at all, of a key or of a range.
    ///
    /// Such a table can be moved down a level as it is, and this is how the
    /// store knows without opening it (`crate::compact`). Nothing else would
    /// have it open: no read has come to it, and a cache with no bound on its
    /// readers would hold this one until the table is deleted.
    without_deletions: std::cell::RefCell<std::collections::BTreeSet<u64>>,
    /// Whether the store is a reader beside a writer, for which a table that
    /// has gone is stale rather than lost ([`retired`]).
    read_only: bool,
}

impl<F: Fs> Tables<F> {
    /// The table, if the cache holds it.
    fn cached(&self, file_num: u64) -> Option<std::rc::Rc<crate::table::OpenTable<F::Disk>>> {
        let held = self.caches.table(self.store_id, file_num)?;
        self.metrics.cache_lookups[crate::metrics::TABLE_HIT].add(1);
        Some(held)
    }

    /// Opens a table the cache does not hold and holds it there, saying
    /// whether its count of entries is one the store did not know.
    async fn opened(
        &self,
        file_num: u64,
    ) -> Result<(std::rc::Rc<crate::table::OpenTable<F::Disk>>, bool)> {
        self.metrics.cache_lookups[crate::metrics::TABLE_MISS].add(1);
        let path = self.dir.join(roble_format::files::table_filename(file_num));
        let disk = self
            .fs
            .open(&path, Access::ReadOnly)
            .await
            .map_err(retired(self.read_only, &path))?;
        let table = std::rc::Rc::new(
            crate::table::OpenTable::open_metered(
                file_num,
                disk,
                self.caches.blocks(self.store_id),
                Some(std::rc::Rc::clone(&self.metrics)),
                Some(std::rc::Rc::clone(&self.readers)),
            )
            .await?,
        );
        let learned = match table.entries {
            Some(entries) if self.metrics.recording() => self
                .entries
                .borrow_mut()
                .insert(file_num, entries)
                .is_none(),
            _ => false,
        };
        // A reader beside a writer never drops a table, so it has no use
        // for them.
        let known = self.deletions.borrow().contains_key(&file_num);
        if !self.read_only
            && !known
            && let Some(deletions) = crate::pick::Deletions::of(&table.tombstones)
        {
            self.deletions.borrow_mut().insert(file_num, deletions);
        }
        self.caches
            .hold_table(self.store_id, file_num, std::rc::Rc::clone(&table));
        Ok((table, learned))
    }
}

impl<F: Fs> crate::scan::Opener<F::Disk> for Tables<F> {
    fn held(&self, file_num: u64) -> Option<std::rc::Rc<crate::table::OpenTable<F::Disk>>> {
        self.cached(file_num)
    }

    fn open(&self, file_num: u64) -> crate::scan::Opening<'_, F::Disk> {
        Box::pin(async move { Ok(self.opened(file_num).await?.0) })
    }
}

/// Shows an encoded internal key as the Go harness spells it: the user key in
/// hex, because a bound is bytes and a dump is compared rather than read.
fn internal_key(encoded: &[u8]) -> Result<String> {
    let k = roble_format::InternalKey::decode(encoded)?;
    let hex: String = k.user_key.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{hex} #{} {}", k.seq_num, k.kind.name()))
}

/// Which of `write_operations`' three counters each entry of a batch belongs
/// to: put, delete, or range delete.
///
/// Read off the representation rather than counted as the caller builds it,
/// because a batch reaches `write` from several places — an indexed batch, a
/// log replay, a caller's own — and only the bytes are common to all of them.
fn iter_kinds(repr: &[u8]) -> Result<Vec<usize>> {
    use roble_format::key::Kind;
    let reader = roble_format::batch::Batch::read(repr)?;
    let mut out = Vec::new();
    for entry in reader {
        out.push(match entry?.kind {
            Kind::RangeDelete => 2,
            Kind::Delete | Kind::SingleDelete | Kind::DeleteSized => 1,
            _ => 0,
        });
    }
    Ok(out)
}

impl<F: Fs> Drop for Db<F> {
    /// Stops the background tasks; and releases the directory at once if
    /// none of them is in the middle of a flush or a merge.
    ///
    /// A task that is only waiting does nothing more once it is woken: it
    /// sees the store stopped and ends, and what it lets go of is state no
    /// file is open for writing in. A task inside a flush or a merge keeps
    /// the lock until that work has finished and the task has ended, so
    /// nobody else opens the directory while files are still being written
    /// in it. [`Db::close`] is how a caller waits for that.
    fn drop(&mut self) {
        if !self.owner {
            let left = self.store.tasks.get() - 1;
            self.store.tasks.set(left);
            if left == 0 {
                self.store.tasks_done.wake();
            }
            return;
        }
        self.stop();
        if self.store.working.get() == 0 {
            drop(self.store._lock.borrow_mut().take());
        }
    }
}

/// Counts a background task in as working until it is dropped.
struct Working<'a>(&'a std::cell::Cell<usize>);

impl<'a> Working<'a> {
    fn of<F: Fs>(store: &'a Store<F>) -> Self {
        store.working.set(store.working.get() + 1);
        Working(&store.working)
    }
}

impl Drop for Working<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

#[cfg(test)]
mod tests {
    use roble_format::batch::Batch;

    use crate::memtable::ARENA_LIMIT;
    use crate::sim::{SimEnv, SimFs};
    use crate::{Comparison, Db, Error, Options};

    /// A new store, with compaction left to the caller.
    async fn create(env: &SimEnv) -> Db<SimFs> {
        crate::open_with(
            env,
            "/db",
            Options::new()
                .create_if_missing(true)
                .disable_automatic_compactions(true),
        )
        .await
        .expect("create")
    }

    fn put(key: &[u8]) -> Batch {
        let mut b = Batch::new();
        b.put(key, b"v").expect("put");
        b
    }

    #[compio::test]
    async fn a_write_the_arena_has_no_room_for_writes_the_memtable_out_first() {
        let env = SimEnv::new();
        let db = create(&env).await;
        db.write_raw(&mut put(b"a"), false).await.expect("write");
        // No room left, though the budget is nowhere near: where a memtable
        // of gigabytes, or a batch of them, comes to.
        db.memtable().borrow_mut().reserve(ARENA_LIMIT);

        db.write_raw(&mut put(b"b"), false).await.expect("write");
        assert_eq!(
            db.versions().version.level(0).len(),
            1,
            "the full memtable should have been written out"
        );
        for key in [&b"a"[..], b"b"] {
            assert!(
                db.get(key, Comparison::Equal).await.expect("get").is_some(),
                "{} is lost",
                key.escape_ascii()
            );
        }
    }

    #[compio::test]
    async fn a_store_that_reads_single_keys_files_them_from_its_next_memtable_on() {
        let env = SimEnv::new();
        let db = create(&env).await;
        db.write_raw(&mut put(b"a"), false).await.expect("write");
        db.flush().await.expect("flush");
        assert!(
            !db.memtable().borrow().files_next(),
            "a store that has only been written to"
        );

        // A read of one key that finds the memtable holding something.
        db.write_raw(&mut put(b"b"), false).await.expect("write");
        assert!(
            db.get(b"b", Comparison::Equal)
                .await
                .expect("get")
                .is_some()
        );
        assert!(db.memtable().borrow().files_next());

        // From the next memtable on, and for good: each one is told by the
        // one before it.
        for key in [&b"c"[..], b"d"] {
            db.flush().await.expect("flush");
            db.write_raw(&mut put(key), false).await.expect("write");
            assert!(db.memtable().borrow().files_next());
            assert!(db.get(key, Comparison::Equal).await.expect("get").is_some());
        }
        for key in [&b"a"[..], b"b", b"c", b"d"] {
            assert!(db.get(key, Comparison::Equal).await.expect("get").is_some());
        }
        assert_eq!(db.get(b"e", Comparison::Equal).await.expect("get"), None);
    }

    #[compio::test]
    async fn a_batch_no_memtable_could_take_is_refused_before_it_is_numbered_or_logged() {
        let env = SimEnv::new();
        let db = create(&env).await;
        // A memtable holding nothing that has no room stands in for a batch
        // whose records could take more than a memtable holds. The write
        // weighs both the same way.
        db.memtable().borrow_mut().reserve(ARENA_LIMIT);
        let (at, next) = (db.wal_log().at, db.store.next_seq.get());

        let err = db
            .write_raw(&mut put(b"a"), false)
            .await
            .expect_err("no room in a memtable holding nothing");
        assert!(matches!(err, Error::InvalidArgument(_)), "got {err:?}");
        assert_eq!(db.wal_log().at, at, "nothing should have been logged");
        assert_eq!(db.store.next_seq.get(), next, "nor numbered");
        assert_eq!(db.get(b"a", Comparison::Equal).await.expect("get"), None);
    }

    #[compio::test]
    async fn a_write_whose_room_was_taken_while_it_waited_makes_room_again() {
        let env = SimEnv::new();
        let db = create(&env).await;
        db.write_raw(&mut put(b"a"), false).await.expect("write");

        // Another write in flight: this one makes room, then waits for the
        // permit.
        let held = db.store.writers.begin().await;
        let mut batch = put(b"b");
        let mut write = std::pin::pin!(db.write_raw(&mut batch, false));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(write.as_mut().poll(&mut cx).is_pending());
        // What the other write took: all the room there was.
        db.memtable().borrow_mut().reserve(ARENA_LIMIT);
        drop(held);

        // Without the second look the batch would be logged and applied to a
        // memtable with no room left, where records past the arena's end are
        // refused after the log already holds them.
        write.await.expect("write");
        assert_eq!(
            db.versions().version.level(0).len(),
            1,
            "the memtable it no longer fit should have been written out"
        );
        for key in [&b"a"[..], b"b"] {
            assert!(db.get(key, Comparison::Equal).await.expect("get").is_some());
        }
    }
}
