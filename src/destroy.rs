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

//! Removing a database: Oxia's `KV.Delete` (§6, §11).
//!
//! Oxia deletes a shard's store when the shard leaves the node, and its
//! `Delete` is `Close()` followed by `os.RemoveAll`. The order here is the
//! whole content of this module, and it is chosen so that there is never a
//! moment at which the database is both half gone and unowned.
//!
//! **No permit, because ownership has already said it.** A flush or a
//! compaction still running while the files went would write a table into a
//! directory with no MANIFEST left to name it, and then fail in the middle of
//! its own edit — which is what §5's one-change permit exists to prevent. A
//! destroy needs none of it: every other operation on a store takes `&self`
//! and this one takes `self`, so an outstanding borrow anywhere forbids the
//! move, and the store's own background tasks are wound down — the flush or
//! merge in flight finished, both tasks ended — before the first file goes.
//! There is no way to ask for a destroy while the store is busy.
//!
//! What may still be alive is a [`Scan`](crate::Scan) or a
//! [`Snapshot`](crate::Snapshot): those hold open readers and no borrow of
//! the store. They read tables they opened already and write nothing, so they
//! have no quarrel with the removal — their files keep their bytes until the
//! last reader goes, exactly as under the obsolete sweep.
//!
//! **Emptied before it is removed, so that a destroy can stop anywhere.** The
//! files go one at a time, and a process can die between two of them. Left
//! with a part of them, a database looks like one that was damaged, and no
//! open would take it again. So the first step says that it holds nothing: a
//! MANIFEST with no table in it and every log retired, made current as a
//! rotation makes one, by its marker. Each step leaves a directory an open
//! took before there was any of this:
//!
//! 1. Before the marker is durable, the whole database. Nothing it consists of
//!    is written over: the MANIFEST's number and the marker's iteration are
//!    past every one in the directory. The store's own counters are not enough
//!    for that, as a rotation that failed at its last step leaves both files
//!    there and the counters where they were.
//! 2. After it, an empty one. What is left of the old files is obsolete, and
//!    an open sweeps it. They go now, with the format marker, which an open
//!    writes again for a database that holds nothing.
//! 3. Once they are durably gone, the manifest marker. An older one that a
//!    crash brought back would be current again. Without a marker there is no
//!    database, and a creation goes ahead beside the MANIFEST that stays
//!    (`crate::create`), which the open sweeps.
//! 4. Once that is durable, the rest: that MANIFEST, the caller's own files
//!    and `LOCK`.
//!
//! A `CURRENT` file goes before all of it. Nothing reads one beside the
//! markers, but a database with no format marker is refused for it.
//!
//! So an open with [`create_if_missing`](crate::Options::create_if_missing)
//! finds the whole database, as far as it was durable, or an empty one, and
//! can destroy it again. Pebble reads each of them the same way. What an open
//! refuses does not change.
//!
//! **Except on a full disk.** The MANIFEST and the marker need room, and a
//! destroy is how room is made. One that failed for the lack of it could not
//! be tried again either: the open before it writes a MANIFEST too. So when
//! that first step finds no room, the files go as they did before there was
//! one, and a stop among them leaves what it left then, a part of a database
//! that no open takes.
//!
//! **The lock last.** `destroy` takes the store by value, so the directory's
//! lock is held until the last file is gone and released on the way out. For
//! as long as anything is left there is still an owner, so nothing can open
//! the remains. Oxia's closes first and removes afterwards, which leaves that
//! window open; roble does not need to, because the two halves are one call.
//!
//! **No flush.** Oxia's `Delete` goes through `Close`, which flushes on its
//! way out — a memtable written into a table that is removed a moment later.
//! roble does not copy that: the point of a destroy is that none of it
//! survives.
//!
//! **The readers go before the names.** A reader is an open file, and a
//! filesystem reclaims nothing while one is open, so a destroy that left the
//! table cache holding readers would free the names and not the space.
//! `crate::obsolete` lets go at exactly this point and for this reason.
//!
//! **The directory itself stays**, empty. roble was handed a path, and `Fs`
//! has no way to remove a directory — Pebble's `vfs.FS` has one, but a method
//! on roble's is a method every embedder has to write (§10). An `open` makes
//! what it needs again, and what matters is that every file the database
//! consisted of, `LOCK` included, is gone.

use std::rc::Rc;

use roble_format::files::{self, MARKER_MANIFEST};

use crate::env::Fs;
use crate::error::{Error, Result};
use crate::open::Db;
use crate::version::{BYTEWISE_COMPARER, Version, VersionSet};

const LOCK: &str = "LOCK";
const CURRENT: &str = "CURRENT";

impl<F: Fs> Db<F> {
    /// Removes every file of this database, consuming the store.
    ///
    /// Waits for the store's background work to stop first, as
    /// [`Db::close`] does.
    ///
    /// Returns the names of the files it removed.
    ///
    /// One that fails, or that the process does not live to finish, leaves the
    /// whole database, as far as it was durable, or an empty one. [`open_with`](crate::open_with) takes
    /// either with [`create_if_missing`](crate::Options::create_if_missing),
    /// and the store it gives can be destroyed again.
    ///
    /// That rests on a small file it writes first. On a disk with no room for
    /// it, the files are removed without it, since removing them is how room
    /// is made; a destroy that stops then can leave a part of the database,
    /// which no open takes.
    ///
    /// The database's directory is left behind, empty: see the module's
    /// documentation for that and for the order of what follows. A
    /// subdirectory, which roble never makes, is left behind with it rather
    /// than failing the call on a `remove` that was never going to work.
    ///
    /// A table some [`Scan`](crate::Scan) or [`Snapshot`](crate::Snapshot) is
    /// still reading keeps its bytes until that reader is dropped, exactly as
    /// it does when the obsolete sweep retires one. The name goes either way.
    pub async fn destroy(self) -> Result<Vec<String>> {
        self.writable()?;
        // Its background tasks first: a flush finishing after the files
        // below were removed would write a table into a database that is
        // supposed to be gone.
        self.wind_down().await;
        let (fs, dir) = (self.fs(), &self.store.dir);
        let names: Vec<String> = fs
            .list(dir)
            .await?
            .iter()
            .filter(|e| !e.is_dir)
            .map(|e| e.name.to_string_lossy().into_owned())
            .collect();

        for file_num in self.readers().open() {
            self.forget_reader(file_num);
        }

        // 1. Nothing in it any more.
        let num = names
            .iter()
            .filter_map(|n| files::parse_filename(n))
            .map(|p| p.file_num.saturating_add(1))
            .fold(self.version_set().next_file_num, u64::max);
        let iter = files::current_marker(names.iter().map(String::as_str), MARKER_MANIFEST)?
            .map_or(Some(1), |held| held.iter.checked_add(1))
            .ok_or_else(|| {
                Error::Corrupt("no iteration is left for the manifest marker".to_string())
            })?;
        let empty = VersionSet {
            comparer_name: BYTEWISE_COMPARER.to_string(),
            min_unflushed_log_num: num,
            next_file_num: num.saturating_add(1),
            last_seq_num: 0,
            version: Rc::new(Version::new()),
        };
        if names.iter().any(|n| n == CURRENT) {
            fs.remove(&dir.join(CURRENT)).await?;
        }
        let written = async {
            let manifest = crate::create::write_manifest(fs, dir, num, &empty).await?;
            // Before the marker that names it.
            fs.sync_dir(dir).await?;
            let marker =
                crate::rotate::move_marker(fs, dir, MARKER_MANIFEST, iter, &manifest).await?;
            Ok::<_, Error>((manifest, marker))
        };
        let (manifest, marker) = match written.await {
            Ok(written) => written,
            // No room to say that it is empty, and removing it is how room is
            // made.
            Err(e) if out_of_space(&e) => {
                self.remove_unemptied().await?;
                return Ok(names);
            }
            Err(e) => return Err(e),
        };

        // 2. What it held.
        let (held, mut rest): (Vec<&String>, Vec<&String>) = names
            .iter()
            .filter(|&n| *n != CURRENT)
            .partition(|n| files::is_database_file(n) && *n != LOCK);
        for name in held {
            fs.remove(&dir.join(name)).await?;
        }
        fs.sync_dir(dir).await?;

        // 3. That there is a database.
        fs.remove(&dir.join(&marker)).await?;
        fs.sync_dir(dir).await?;

        // 4. The rest, the lock last.
        rest.push(&manifest);
        rest.sort_by_key(|n| *n == LOCK);
        for name in rest {
            fs.remove(&dir.join(name)).await?;
        }
        // Synced, which the obsolete sweep does not bother with. An obsolete
        // file that comes back after a crash is collected by the next sweep;
        // a *database* that comes back is a shard the node was told to forget,
        // holding data it would then open and serve. `tests/destroy.rs`
        // crashes after a destroy, and the simulated filesystem brings back
        // a name removed since its directory was last synced, as a crash does.
        fs.sync_dir(dir).await?;
        Ok(names)
    }

    /// Removes every file with nothing written first, for a disk with no room
    /// for the MANIFEST and the marker that empty the database.
    ///
    /// This is what every destroy did before it had that step, with the risk
    /// it had: a stop in here leaves a part of the database, which no open
    /// takes again. Failing instead would leave a database that cannot be
    /// removed to make room, nor opened to try again.
    async fn remove_unemptied(&self) -> Result<()> {
        let (fs, dir) = (self.fs(), &self.store.dir);
        // Listed again: the step that found no room took `CURRENT`, and may
        // have left its MANIFEST or its marker.
        let mut left: Vec<String> = fs
            .list(dir)
            .await?
            .iter()
            .filter(|e| !e.is_dir)
            .map(|e| e.name.to_string_lossy().into_owned())
            .collect();
        left.sort_by_key(|n| n == LOCK);
        for name in left {
            fs.remove(&dir.join(name)).await?;
        }
        fs.sync_dir(dir).await
    }
}

/// Whether `e` is a disk with no room left, or a user with no quota left on
/// one.
fn out_of_space(e: &Error) -> bool {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    matches!(e, Error::Io(e) if matches!(e.kind(), StorageFull | QuotaExceeded))
}
