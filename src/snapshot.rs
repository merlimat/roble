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

//! A view of the store at one instant, read by key as well as scanned
//! (§6, §11).
//!
//! **What Oxia's `KeyPrefixIterator` is.** Its contract
//! (`oxiad/dataserver/database/kvstore/kv.go`) is an iterator over the keys
//! that start with a prefix "which also reads the other keys of the store as
//! they were when it was created", with a `Lookup(key)` that returns a key's
//! value "wherever it sorts, at the point in time of the iterator". So it is
//! two things over one instant: a bounded cursor, and a point lookup over the
//! whole key space.
//!
//! roble had the first and not the second. A [`Scan`] already fixes an
//! instant — a sequence number taken when it is made, above which nothing is
//! visible (§4) — and holds the version it was made on, which names every
//! table the store had then (§5). But it is a cursor, bounded, and a lookup
//! is not something a cursor does.
//!
//! **A snapshot is the instant without the cursor.** It holds the version,
//! the memtables and the sequence number, and nothing else: making one opens
//! no table, and holding it keeps the sweep off every table that version
//! names (`crate::obsolete::Pinned`), as a scan does. A lookup opens the
//! tables whose bounds contain its key and a scan the tables its seeks land
//! in, each when it is asked, so that a snapshot costs what is read through
//! it rather than what the store holds.
//!
//! **Its lookups are the store's.** A snapshot is one of the two views
//! `crate::read` reads through, the store as it stands the other, so a lookup
//! here skips the tables the store's skips and keeps its ordered comparisons'
//! scan in the caller's [`GetBuf`], allocating nothing once that is warm.
//! What only a snapshot meets is a memtable written to after it: a version or
//! a range tombstone above its sequence number is passed over. Its tables
//! need no such care, since none in its version was written after it.
//!
//! **The prefix is not here.** Oxia's prefix goes through its own key
//! encoder, which can map one prefix to several ranges; a plain byte prefix is
//! the range `[p, p+1)`. Either way the bounds are the caller's to compute
//! from its own encoding, so roble offers the view and the range and leaves
//! the word "prefix" where the encoding is.

use std::cell::RefCell;
use std::ops::RangeBounds;
use std::rc::Rc;

use crate::env::Fs;
use crate::error::Result;
use crate::memtable::Memtable;
use crate::metrics::Metrics;
use crate::open::Db;
use crate::read::{Comparison, Found, GetBuf, View};
use crate::scan::{Opener, Scan};
use crate::table::OpenTable;
use crate::version::Version;

/// A read-only view of a store as it was when the snapshot was made.
///
/// Made by [`Db::snapshot`]. Scans over it see what it saw, whatever the
/// store does meanwhile, and [`Snapshot::get`] and [`Snapshot::get_into`]
/// answer about any key at all rather than only the ones a scan's bounds
/// take in.
pub struct Snapshot<F: Fs = crate::FileFs> {
    /// The version as it was, which says which tables there were and where.
    ///
    /// Holding it is what keeps the sweep off those tables, however many
    /// compactions later a lookup comes to open one (§5,
    /// `crate::obsolete::Pinned`).
    version: Rc<Version>,
    /// How the store opens a table, which a lookup and a scan both do as
    /// they reach one.
    tables: Rc<dyn Opener<F::Disk>>,
    /// The memtables as they were: the one writes go to, and the one a flush
    /// is writing out if there is one. Both keep being written to, and the
    /// sequence number below is what keeps the later writes out.
    memtables: Vec<Rc<RefCell<Memtable>>>,
    /// The highest sequence number this view can see.
    seq: u64,
    metrics: Rc<Metrics>,
}

/// The sequence number it reads at, and how much it holds open.
impl<F: Fs> std::fmt::Debug for Snapshot<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("seq", &self.seq)
            .field("memtables", &self.memtables.len())
            .finish_non_exhaustive()
    }
}

impl<F: Fs> Drop for Snapshot<F> {
    /// A snapshot that has gone away releases the whole version it was
    /// holding, which is the point of saying how many are open.
    fn drop(&mut self) {
        self.metrics.snapshots_open.add(-1);
    }
}

impl<F: Fs> Snapshot<F> {
    /// A scan over the keys in `range` as the snapshot saw them, as
    /// [`Db::range`](crate::Db::range) makes one over the store.
    ///
    /// Made over the version the snapshot holds: it opens nothing until a
    /// seek lands in a table, and needs no I/O to create. The snapshot goes
    /// on holding the whole version whatever its scans' bounds, so a caller
    /// can scan a range and then look up keys outside it.
    pub fn range<'k>(&self, range: impl RangeBounds<&'k [u8]>) -> Result<Scan<F>> {
        let (lower, upper) = crate::scan::bounds(&range);
        let mut scan = Scan::empty(Some(Rc::clone(&self.metrics)));
        self.rebuild(&mut scan, lower.as_deref(), upper.as_deref())?;
        Ok(scan)
    }

    /// Reads the key `how` says as the snapshot saw it, wherever the key
    /// sorts, or `None` if there is none.
    ///
    /// [`Db::get`] at the snapshot's instant. With [`Comparison::Equal`] it is
    /// a point lookup rather than a scan positioned once, so that it costs
    /// what a point lookup costs: the bloom filters rule out the tables that
    /// cannot hold the key, and a scan consults no filter because a scan asks
    /// about a range (§6). The other four make a scan bounded on the side the
    /// comparison decides and take the first or last key in it, as the
    /// store's do.
    ///
    /// Allocates the answer and the scratch the read needed to find it.
    /// [`Self::get_into`] is the same read into a [`GetBuf`] the caller
    /// keeps, which allocates neither once it is warm.
    pub async fn get(&self, key: &[u8], how: Comparison) -> Result<Option<Found>> {
        let mut buf = GetBuf::new();
        Ok(self.get_into(key, how, &mut buf).await?.then(|| buf.take()))
    }

    /// Reads the key `how` says as the snapshot saw it into `buf`, answering
    /// whether there was one.
    ///
    /// [`Db::get_into`] at the snapshot's instant, and the same read: a
    /// version or a deletion written after the snapshot was made is passed
    /// over, and the rest is the store's own lookup over the version and
    /// memtables the snapshot holds.
    ///
    /// On `true`, [`GetBuf::key`] and [`GetBuf::value`] hold the answer. On
    /// `false` both are empty, so the same buffer can be handed back call
    /// after call without a miss reading as the previous hit. What it holds
    /// after an `Err` is not defined.
    ///
    /// This is the allocation-free read: hand back the same `buf` and, once
    /// its buffers have reached the sizes the data needs, a lookup in a steady
    /// state allocates nothing at all. The buffer holds nothing of the
    /// snapshot between calls, so keeping it keeps no table from the sweep
    /// once the snapshot is gone.
    pub async fn get_into(&self, key: &[u8], how: Comparison, buf: &mut GetBuf) -> Result<bool> {
        self.read_into(key, how, buf).await
    }
}

/// The store as the snapshot saw it: the version, the memtables and the
/// sequence number it was made with, whatever the store has done since.
impl<F: Fs> View<F> for Snapshot<F> {
    fn metrics(&self) -> &Rc<Metrics> {
        &self.metrics
    }

    /// Its own: its memtables go on being written to, and what was written
    /// after it is above this.
    fn seq(&self) -> u64 {
        self.seq
    }

    fn version(&self) -> Rc<Version> {
        Rc::clone(&self.version)
    }

    fn memtables_each(&self) -> impl Iterator<Item = Rc<RefCell<Memtable>>> {
        self.memtables.iter().cloned()
    }

    async fn open_table(&self, file_num: u64) -> Result<Rc<OpenTable<F::Disk>>> {
        crate::scan::open_table(&*self.tables, file_num).await
    }

    fn rebuild(
        &self,
        scan: &mut Scan<F>,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<()> {
        scan.rebuild(
            &self.version,
            &self.tables,
            self.memtables.iter().cloned(),
            self.seq,
            lower,
            upper,
        )
    }
}

impl<F: Fs> Db<F> {
    /// A read-only view of the store as it is now.
    ///
    /// Holds the current version, which is what lets [`Snapshot::get`]
    /// reach a key wherever it sorts, and what stops the obsolete sweep
    /// collecting a file the snapshot still needs (`crate::obsolete::Pinned`).
    /// Opens nothing: the snapshot's lookups and scans open the tables they
    /// reach, as a scan made from the store does.
    ///
    /// So a snapshot is worth holding for as long as a caller is reading at
    /// one instant and no longer: while it lives, nothing the store writes
    /// over can be collected.
    pub fn snapshot(&self) -> Result<Snapshot<F>> {
        let version = Rc::clone(&self.version_set().version);
        self.store.metrics.snapshots_open.add(1);
        Ok(Snapshot {
            version,
            tables: self.tables(),
            memtables: self.memtables(),
            seq: self.last_seq_num(),
            metrics: Rc::clone(&self.store.metrics),
        })
    }
}
