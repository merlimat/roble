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

//! Reading a key out of a version: the five comparisons of §6, across every
//! level, with point deletes and range tombstones applied.
//!
//! This is the first code that answers a question about a *key* rather than
//! about a file, and the first that has to decide which of several answers
//! wins. Two rules carry all of it:
//!
//! - **The highest sequence number wins.** Sequence numbers are global, so a
//!   level's position in the tree is not consulted: the newest entry for a
//!   user key is the answer whatever level it came from. L0's tables overlap
//!   and the levels below it do not, and neither fact needs special handling
//!   once the comparison is by sequence number.
//! - **A deletion is an answer too, and then the search continues.** A floor
//!   lookup that lands on a deleted key has not finished; it has to keep going
//!   down. This is why the four ordered comparisons are loops rather than
//!   single seeks, and it is the cost §2 says the format chooses for us: a
//!   range tombstone keeps being consulted on every read in its range until a
//!   compaction drops it.
//!
//! What is deliberately not here: a resumable iterator. A cursor that outlives
//! one call has to hold the blocks it is reading, and the thing that owns
//! blocks is the cache (§8). So `get` does its whole merge within one call,
//! and `seek_ge`/`next`/`prev` over a snapshot arrive with the table cache
//! that can hold an open reader.

use std::cell::RefCell;
use std::rc::Rc;

use roble_format::InternalKey;
use roble_format::key::{self, Kind};
use roble_format::rangedel::Tombstone;

use crate::env::Fs;
use crate::error::Result;
use crate::memtable::Memtable;
use crate::metrics::Metrics;
use crate::open::Db;
use crate::scan::Scan;
use crate::table::OpenTable;
use crate::version::Version;

/// Which key a read is asking for, relative to the one it is given.
///
/// The same five encina offers. `Equal` is a point lookup; the other four are
/// seeks over every level, since the answer may be anywhere (§6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    /// Exactly this key.
    Equal,
    /// The greatest key less than or equal to it.
    Floor,
    /// The least key greater than or equal to it.
    Ceiling,
    /// The greatest key strictly less than it.
    Lower,
    /// The least key strictly greater than it.
    Higher,
}

/// What a read found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    /// The user key, which for anything but [`Comparison::Equal`] is not the
    /// key that was asked for.
    pub key: Vec<u8>,
    /// Its value.
    pub value: Vec<u8>,
}

/// A lookup's working space, kept and handed back by the caller.
///
/// Not [`crate::ReadBuf`], which is a block of bytes for one file read. This
/// is everything one `get` needs somewhere to put.
///
/// A point lookup needs more scratch than its answer: the internal key it
/// seeks to, the file numbers of the tables whose range holds the key, and a
/// pair of buffers to take each table's candidate into before it knows which
/// one wins. All of it used to be allocated per call and dropped, which made
/// a lookup's allocation count grow with the number of tables in the store.
///
/// It lives here rather than on the store because a lookup `.await`s in the
/// middle: scratch behind a `RefCell` on a shared handle could not be held
/// across those awaits once two reads were ever in flight at once, and a
/// buffer the caller owns needs no pool and no sharing — a caller with two
/// reads in flight has two buffers.
///
/// Hand the same one back on every call and a read in a steady state stops
/// allocating. [`Db::get`] and [`Snapshot::get`](crate::Snapshot::get) make
/// one per call, which is what a caller that wants its answer owned is paying
/// for.
#[derive(Debug, Default)]
pub struct GetBuf {
    key: Vec<u8>,
    value: Vec<u8>,
    /// The encoded internal key a seek targets.
    target: Vec<u8>,
    /// The tables whose key range holds the key being read, each with the
    /// largest sequence number it holds.
    tables: Vec<(u64, u64)>,
    /// One table's candidate, before it is known to be the newest.
    entry_key: Vec<u8>,
    entry_value: Vec<u8>,
    /// The scan the four ordered comparisons are positioned through, parked
    /// between them (`Scan::park`) so that the next one rebuilds it
    /// in its own allocations rather than making new ones.
    ///
    /// Behind `Any` because a scan is generic over the store's disk and this
    /// buffer is not; the first comparison on a store makes it, and a buffer
    /// handed to a store with another disk makes it again.
    scan: KeptScan,
    /// A block cursor, of whatever table it last searched.
    ///
    /// A cursor assembles the prefix-compressed key it is on into a `Vec`, so
    /// one built per table searched was an allocation per table — the last
    /// one a warm lookup made ([`crate::table::OpenTable::seek_ge_into`]).
    cursor: Option<roble_format::block::restart::DataCursor>,
}

/// A parked [`crate::Scan`], of whatever filesystem it was last made for.
///
/// Parked, it holds nothing of a store — no version, table or memtable — so a
/// caller can keep the [`GetBuf`] it is in for as long as it likes without
/// keeping a single file from the obsolete sweep.
#[derive(Default)]
struct KeptScan(Option<Box<dyn std::any::Any>>);

impl std::fmt::Debug for KeptScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() {
            "KeptScan(parked)"
        } else {
            "KeptScan(none)"
        })
    }
}

impl KeptScan {
    /// The scan, made for `F` if it was not already.
    fn get<F: Fs>(
        &mut self,
        metrics: &std::rc::Rc<crate::metrics::Metrics>,
    ) -> &mut crate::scan::Scan<F> {
        if !self
            .0
            .as_ref()
            .is_some_and(|kept| kept.is::<crate::scan::Scan<F>>())
        {
            self.0 = Some(Box::new(crate::scan::Scan::<F>::empty(Some(
                std::rc::Rc::clone(metrics),
            ))));
        }
        self.0
            .as_mut()
            .and_then(|kept| kept.downcast_mut())
            .expect("made for this filesystem just above")
    }
}

impl GetBuf {
    /// Working space that has not been used yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The key the last read answered with, or empty if it found nothing.
    ///
    /// For [`Comparison::Equal`] this is the key that was asked for; for the
    /// other four it is the key the seek landed on.
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value, or empty if the last read found nothing.
    pub fn value(&self) -> &[u8] {
        &self.value
    }

    /// Takes the answer out as a [`Found`], leaving the buffer empty.
    ///
    /// This moves the two buffers rather than copying them, so it gives up
    /// the capacity they had reached. A caller reading in a loop wants
    /// [`Self::key`] and [`Self::value`] instead.
    pub fn take(&mut self) -> Found {
        Found {
            key: std::mem::take(&mut self.key),
            value: std::mem::take(&mut self.value),
        }
    }
}

/// The least user key strictly greater than `user`.
///
/// Appending a zero byte is exactly that: any key greater than `user` either
/// extends it, and so is at or after `user || 0`, or differs from it at some
/// byte, and compares the same way against both. It is how a search steps past
/// a user key it has rejected without having to enumerate its versions.
pub(crate) fn successor(user: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(user.len() + 1);
    successor_into(user, &mut out);
    out
}

/// The same, into a buffer the caller keeps.
pub(crate) fn successor_into(user: &[u8], out: &mut Vec<u8>) {
    out.clear();
    // Sized once, as `successor`'s `with_capacity` does: extending to the
    // key's length and then pushing the zero byte would grow the buffer a
    // second time.
    out.reserve(user.len() + 1);
    out.extend_from_slice(user);
    out.push(0);
}

/// One table's answer for a user key: which entry won, not what it holds.
///
/// The value lives in the caller's buffer. Keeping it here meant one
/// allocation per table that offered a candidate, including every one a later
/// table's trailer then beat.
pub(crate) struct Candidate {
    trailer: u64,
    kind: Kind,
}

/// The sequence number of the newest of `tombstones` that covers `user`,
/// among those a read seeing nothing above `seq` sees.
fn covering_seq(tombstones: &[Tombstone], user: &[u8], seq: u64) -> Option<u64> {
    tombstones
        .iter()
        .filter(|t| t.seq_num <= seq && t.start.as_slice() <= user && user < t.end.as_slice())
        .map(|t| t.seq_num)
        .max()
}

impl<F: Fs> Db<F> {
    /// Reads the key `how` says, or `None` if there is none.
    ///
    /// Allocates the answer and the scratch the read needed to find it.
    /// [`Self::get_into`] is the same read into a [`GetBuf`] the caller
    /// keeps, which allocates neither once it is warm.
    pub async fn get(&self, key: &[u8], how: Comparison) -> Result<Option<Found>> {
        let mut buf = GetBuf::new();
        Ok(self.get_into(key, how, &mut buf).await?.then(|| buf.take()))
    }

    /// Reads the key `how` says into `buf`, answering whether there was one.
    ///
    /// On `true`, [`GetBuf::key`] and [`GetBuf::value`] hold the answer. On
    /// `false` both are empty, so the same buffer can be handed back call
    /// after call without a miss reading as the previous hit. What it holds
    /// after an `Err` is not defined.
    ///
    /// This is the allocation-free read: hand back the same `buf` and, once
    /// its buffers have reached the sizes the data needs, a lookup in a steady
    /// state allocates nothing at all.
    pub async fn get_into(&self, key: &[u8], how: Comparison, buf: &mut GetBuf) -> Result<bool> {
        self.read_into(key, how, buf).await
    }
}

/// The store as it stands: its version and memtables as they are when a read
/// begins.
///
/// Two of these are the store's own methods of the same name, which a call
/// on a `Db` reaches before these: an inherent method is found before a
/// trait's.
impl<F: Fs> View<F> for Db<F> {
    fn metrics(&self) -> &Rc<Metrics> {
        &self.store.metrics
    }

    /// Every sequence number there is. The store as it stands keeps to no
    /// instant, so whatever a memtable holds is the store's, and its point
    /// lookup takes the first version a seek finds, as it always has.
    fn seq(&self) -> u64 {
        key::SEQ_NUM_MAX
    }

    fn version(&self) -> Rc<Version> {
        Rc::clone(&self.version_set().version)
    }

    fn memtables_each(&self) -> impl Iterator<Item = Rc<RefCell<Memtable>>> {
        Db::memtables_each(self)
    }

    /// The store's own, which also learns the table's count of entries the
    /// first time it is opened.
    async fn open_table(&self, file_num: u64) -> Result<Rc<OpenTable<F::Disk>>> {
        Db::open_table(self, file_num).await
    }

    fn rebuild(
        &self,
        scan: &mut Scan<F>,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<()> {
        self.rebuild_scan(scan, std::iter::empty(), lower, upper)
    }
}

/// What a read looks in, and how far it sees: the store as it stands, or a
/// [`crate::Snapshot`] of it.
///
/// A read is the same over either. What differs is where its sources come
/// from — the version and memtables the store has when the read begins, or
/// the ones the snapshot was made with — and what it may see of the
/// memtables, which go on being written to after a snapshot is made. So the
/// read is written once, as the provided methods below, and each of the two
/// says only where its sources are.
pub(crate) trait View<F: Fs> {
    /// The store's handles, which time the read and count what it read.
    fn metrics(&self) -> &Rc<Metrics>;

    /// The highest sequence number a point lookup sees: a version or a
    /// tombstone above it was written after the instant the read keeps to.
    fn seq(&self) -> u64;

    /// The version whose tables the read looks in.
    fn version(&self) -> Rc<Version>;

    /// The memtables it looks in beside them: the one writes go to, and the
    /// one a flush is writing out if there is one.
    fn memtables_each(&self) -> impl Iterator<Item = Rc<RefCell<Memtable>>>;

    /// One of the version's tables, open.
    async fn open_table(&self, file_num: u64) -> Result<Rc<OpenTable<F::Disk>>>;

    /// Makes `scan` a scan of the same sources at the same instant, bounded
    /// by `lower` (included) and `upper` (excluded), in the allocations it
    /// already has (`Scan::rebuild`).
    fn rebuild(&self, scan: &mut Scan<F>, lower: Option<&[u8]>, upper: Option<&[u8]>)
    -> Result<()>;

    /// [`Db::get_into`] and [`crate::Snapshot::get_into`], whose contract
    /// this keeps.
    async fn read_into(&self, key: &[u8], how: Comparison, buf: &mut GetBuf) -> Result<bool> {
        let _timer = self.metrics().get.start();
        buf.key.clear();
        buf.value.clear();
        let result = match how {
            // Equal keeps its own path: it is the one comparison a bloom
            // filter can answer, and a scan does not consult filters because
            // it is asking about a range (§6).
            Comparison::Equal => self.equal(key, buf).await,
            _ => self.positioned(key, how, buf).await,
        };
        let found = self.metrics().read_errors.saw(result)?;
        if found {
            self.metrics()
                .read_bytes
                .add((buf.key.len() + buf.value.len()) as u64);
        } else {
            // One place for the "empty on false" half of the contract,
            // rather than every path that can decide there is no answer.
            buf.key.clear();
            buf.value.clear();
        }
        Ok(found)
    }

    /// A point lookup.
    async fn equal(&self, user: &[u8], buf: &mut GetBuf) -> Result<bool> {
        // **The version is held until the lookup has answered**, so that no
        // table chosen from it can be collected before it is read. The
        // tables are opened one at a time below, each an await, and a
        // compaction that ran in one of them could retire a table this has
        // chosen and not opened yet; the sweep after it keeps the tables of
        // every version still held, and of no other (`crate::obsolete`). An
        // `Rc` taken and given back, and nothing allocated: what the sweep
        // reads is the note the compaction makes when it replaces a version
        // something holds (`crate::obsolete::Pinned`), not one made here.
        let version = self.version();
        // The tables whose range holds the key, which `newest_for` narrows
        // further: by sequence number, and by filter once it has taken a
        // table's range tombstones, since a filter is built from point keys
        // and a range tombstone is not one.
        //
        // Only file numbers leave the version, which is what keeps a lookup
        // from allocating per table: what this replaced carried a clone of
        // every table's metadata out instead, two `Vec`s of bounds a table,
        // and a store settling into more tables made every lookup allocate
        // more — 28 per `get` at four tables and 122 at twenty-six, measured.
        version.tables_containing(user, &mut buf.tables)?;
        let Some(found) = self.newest_for(user, buf).await? else {
            return Ok(false);
        };
        // A point deletion as the newest version is a key that is not there.
        // Range tombstones have had their say: `newest_for` answers `None`
        // for a version one covers.
        if crate::table::is_deletion(found.kind) {
            return Ok(false);
        }
        // The key an `Equal` found is the key it was asked for.
        buf.key.extend_from_slice(user);
        Ok(true)
    }

    /// The first visible key a scan positioned `how` lands on.
    ///
    /// The four ordered comparisons are a scan that is positioned once and
    /// read, which is what they always were in §6's description: "the other
    /// four are a seek ... over the full iterator tree". They used to be a
    /// merge of their own, re-seeking every candidate table once per key they
    /// rejected; a scan steps instead, and skipping deleted keys is its job
    /// rather than this one's.
    async fn positioned(&self, key: &[u8], how: Comparison, buf: &mut GetBuf) -> Result<bool> {
        // Split so the answer, the probe and the scan can be held at once;
        // they are disjoint parts of the caller's one buffer.
        let GetBuf {
            key: found_key,
            value: found_value,
            target,
            scan,
            ..
        } = buf;
        // **Bounded on the side the comparison already decides.** A `Floor`
        // cannot answer above `key` and a `Ceiling` cannot answer below it,
        // so the scan is told so, and none of its levels will step into a
        // table on the wrong side of the probe. Each comparison's boundary
        // is said here and nowhere else.
        //
        // The other side stays open because nothing here knows how far the
        // answer is: a `Floor` whose neighbourhood is entirely deleted is
        // answered by a key arbitrarily far below. Leaving it open costs
        // nothing: a scan opens a table only when the merge reaches it
        // (`crate::scan`), so the one seek below opens at most one table a
        // level however much of the store lies on the open side, and none in
        // a level whose landing table lies wholly past where the answer is.
        let (lower, upper) = match how {
            Comparison::Ceiling => (Some(key), None),
            Comparison::Higher => {
                successor_into(key, target);
                (Some(target.as_slice()), None)
            }
            // The greatest key at or below `key` is the greatest key strictly
            // below the one after it, and `upper` is exclusive.
            Comparison::Floor => {
                successor_into(key, target);
                (None, Some(target.as_slice()))
            }
            Comparison::Lower => (None, Some(key)),
            Comparison::Equal => unreachable!("Equal is a point lookup"),
        };

        // Through the scan the buffer keeps, rebuilt in its own allocations
        // and parked again however the seek went, so that it never holds the
        // store, or a snapshot of it, between two lookups.
        let scan = scan.get::<F>(self.metrics());
        let found = async {
            self.rebuild(scan, lower, upper)?;
            match (lower, upper) {
                (Some(lower), None) => scan.seek_ge(lower).await?,
                (None, Some(upper)) => scan.seek_lt(upper).await?,
                _ => unreachable!("an ordered comparison is bounded on exactly one side"),
            }
            if !scan.is_valid() {
                return Ok(false);
            }
            found_key.extend_from_slice(scan.key());
            found_value.extend_from_slice(scan.value());
            Ok(true)
        }
        .await;
        scan.park();
        found
    }

    /// The newest entry any table holds for `user`, or `None` if a range
    /// tombstone newer than it was met on the way.
    ///
    /// Newest by sequence number, across every level: an entry's level says
    /// nothing a trailer does not already say, and trailers are what the
    /// ordering is defined on.
    async fn newest_for(&self, user: &[u8], buf: &mut GetBuf) -> Result<Option<Candidate>> {
        // Split so the value being filled, the scratch being overwritten and
        // the list being walked can be held at once; they are disjoint parts
        // of the caller's one buffer.
        let GetBuf {
            value,
            target,
            tables,
            entry_key,
            entry_value,
            cursor,
            ..
        } = buf;
        key::search_key_into(user, target);
        let seq = self.seq();
        let mut best: Option<Candidate> = None;
        // The newest range tombstone seen so far that covers `user`. Every
        // version older than it is deleted, so a table holding nothing newer
        // is not searched — and, once one is known, an entry's block is not
        // read only for the check at the end to throw it away, which is what
        // RocksDB's `max_covering_tombstone_seq` and Pebble's `getIter` save
        // too.
        let mut covered: Option<u64> = None;

        // The memtables first — the one writes go to, and the one a flush is
        // writing out if there is one. Anything either holds was written
        // after every table was, so when one holds the key, every table is
        // then skipped by the sequence-number check below. The comparison is
        // by trailer either way: the order is what makes the skip possible,
        // not what makes the answer right. The same is true of a tombstone a
        // memtable holds: it is newer than every table, so it skips them all.
        //
        // **A snapshot's memtables go on being written to after it is made**,
        // so the newest versions one holds may be above what the read sees,
        // and so may a tombstone; neither is the read's business. Versions
        // sort newest first, so the first at or below `seq` is the newest the
        // read sees, and the ones above it are stepped past. The tables need
        // no such step: a table written after the snapshot is not in its
        // version, so none it reads holds anything above it. The store's own
        // read sees everything, and takes the first version a seek finds.
        //
        // The newest version of the key is found by the key's hash, which is
        // worked out once for both memtables and not at all while they are
        // empty (`MemtableCursor::seek_newest`).
        let mut hash = None;
        for held in self.memtables_each() {
            let memtable = held.borrow();
            covered = covered.max(covering_seq(memtable.tombstones(), user, seq));
            let mut cursor = memtable.cursor();
            cursor.seek_newest(&memtable, target, &mut hash)?;
            while cursor.is_valid() {
                let k = InternalKey::decode(cursor.key(&memtable))?;
                if k.user_key != user {
                    break;
                }
                if k.seq_num <= seq {
                    let candidate = Candidate {
                        trailer: (k.seq_num << 8) | k.kind.to_byte() as u64,
                        kind: k.kind,
                    };
                    // Copied only if it wins. A memtable's value is borrowed
                    // from the memtable, so there is nothing to swap.
                    if best.as_ref().is_none_or(|b| candidate.trailer > b.trailer) {
                        value.clear();
                        value.extend_from_slice(cursor.value(&memtable));
                        best = Some(candidate);
                    }
                    break;
                }
                cursor.next(&memtable);
            }
        }

        for &(file_num, largest_seq) in tables.iter() {
            // **A table too old to change the answer is not opened.** A
            // version of the key in it would carry a sequence number no larger
            // than the table's largest, and the best so far is already at
            // least that new — equal included, since a candidate replaces the
            // best only when it is strictly newer below. After a memtable has
            // answered, that is every table: a memtable holds only writes no
            // table has taken yet, so its entries are newer than any table's.
            // That is what lets a read of a key just written skip the tables
            // altogether, as Pebble and RocksDB do by stopping at the first
            // source that has it; here it falls out of the sequence numbers
            // rather than resting on the order sources are searched in.
            //
            // `<=` rather than `<` is not pinned by any test, and cannot be:
            // a table whose newest entry ties the best so far holds nothing
            // that could win, so the two read alike and differ only in
            // whether that table is opened for nothing.
            //
            // **Nor is a table a covering tombstone makes too old.** Its every
            // entry is no newer than its largest sequence number, so at or
            // below the tombstone's it is deleted. `<=` here rests on the `>`
            // of the check at the end — a point key and a tombstone never
            // share a sequence number — and it is what lets the table holding
            // the tombstone go unsearched when the tombstone is the newest
            // thing in it.
            //
            // Asked twice: once before the table is opened, for a tombstone
            // already seen, and once after, for one the table holds itself.
            // `tables` comes newest first, so a tombstone met in one is no
            // newer than the tables already searched.
            let too_old = |covered: Option<u64>, best: &Option<Candidate>| {
                best.as_ref().is_some_and(|b| largest_seq <= b.trailer >> 8)
                    || covered.is_some_and(|c| largest_seq <= c)
            };
            if too_old(covered, &best) {
                continue;
            }
            let table = self.open_table(file_num).await?;
            // From the tombstones an open table already holds, and before its
            // filter: a filter is built from point keys, and a tombstone is
            // not one.
            covered = covered.max(covering_seq(&table.tombstones, user, seq));
            if too_old(covered, &best) {
                continue;
            }
            // The filter is consulted only here: it answers about one key, and
            // the ordered comparisons are asking about a range (§6).
            //
            // Deleting this check changes no answer, and a test that failed
            // when it was removed would be testing the wrong thing: a filter
            // is an optimisation. What *is* pinned is that its answer is not
            // inverted, which would skip the table holding the key.
            if !table.may_contain(user)? {
                continue;
            }

            if !table
                .seek_ge_into(target, cursor, entry_key, entry_value)
                .await?
            {
                continue;
            }
            let k = InternalKey::decode(entry_key)?;
            if k.user_key != user {
                // The table has no version of this key; the seek landed past
                // it.
                continue;
            }
            // Trailers sort descending, so the first entry a seek finds for a
            // user key is that table's newest version of it.
            let candidate = Candidate {
                trailer: (k.seq_num << 8) | k.kind.to_byte() as u64,
                kind: k.kind,
            };
            if best.as_ref().is_none_or(|b| candidate.trailer > b.trailer) {
                // Swapped, not copied: the winner's bytes are already in a
                // buffer of the right size, and the one they replace goes
                // back to being scratch with its capacity intact.
                std::mem::swap(value, entry_value);
                best = Some(candidate);
            }
        }
        // A version older than the newest covering tombstone is deleted,
        // whichever source each came from. A table can hold a tombstone newer
        // than a version an earlier one gave — L0's tables overlap — so this
        // is decided once every source has been asked, not as each answers.
        //
        // This is the lookup's only range-tombstone check, and it is whole:
        // every memtable was asked, and every table that could hold a
        // tombstone newer than the answer was opened. A table `too_old`
        // skipped holds nothing newer than the answer, or than a tombstone
        // already in `covered`. The comparison is by sequence number, not by
        // level: a tombstone in a lower level is newer than a key above it
        // only if its sequence number says so.
        //
        // `>` rather than `>=` is not pinned by any test, and cannot be:
        // every entry in a batch gets its own sequence number, so a point key
        // and a tombstone never share one and the two readings cannot be told
        // apart. `>` is what Pebble means — a tombstone deletes what came
        // before it — and it is written that way for that reason, not because
        // a test demanded it.
        if best
            .as_ref()
            .is_some_and(|b| covered.is_some_and(|c| c > b.trailer >> 8))
        {
            return Ok(None);
        }
        Ok(best)
    }
}
