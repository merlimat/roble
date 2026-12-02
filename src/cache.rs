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

//! The caches of §8, and the policies they evict with.
//!
//! **Caches belong to the thread, not the store.** A node runs hundreds of
//! shards; a per-store budget would either waste memory on cold shards or
//! starve hot ones. So [`Caches`] is a cheap handle that several stores on one
//! thread share, and the budget is the thread's. The sharing needs no atomics
//! because it never leaves the thread: it is `Rc` and `RefCell` throughout.
//!
//! It holds two caches. The **table cache** keeps open readers with their
//! index and filter, bounded by count, since an open reader costs file
//! descriptors as well as memory. The **block cache** keeps decoded blocks,
//! keyed by store, file number and offset, with a budget in bytes.
//!
//! The table cache evicts with CLOCK rather than LRU, as encina's leaf cache
//! does: a second chance bit per entry and a hand that sweeps, which costs one
//! bit and no reordering on a hit. An LRU would have to move an entry on every
//! read, which is a write to shared state for what is otherwise a pure read.
//!
//! The block cache evicts with S3-FIFO ([`S3Fifo`]), which keeps that: a hit
//! counts itself in the entry and moves nothing. What it adds is what a cache
//! in front of the page cache needs. A block read once leaves soon, and a
//! block read again stays through a run of blocks read once.

use std::cell::{OnceCell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::rc::Rc;

use roble_format::block::Block;
use roble_format::block::restart::Summary;

use crate::env::Fs;
use crate::error::Result;
use crate::table::OpenTable;

/// How many tables one thread keeps open by default: **no limit**, which is
/// RocksDB's own default for `max_open_files` and what it spells `-1`.
///
/// It was 128, and 128 is a cliff rather than a bound. A store with more
/// tables than that reopens one on nearly every lookup — and reopening a
/// table is its footer, its metaindex, its properties, its index, its filter
/// and its tombstones, not a file handle. Measured on an 846 MiB store of 243
/// tables, raising this took `floor` from 132 to 7,480 operations a second
/// and the phase's CPU from 2.29 seconds to 0.04. The degradation is not
/// gradual: it is nothing until the store outgrows the cache, then fifty-five
/// times.
///
/// **What this costs is file descriptors**, which is what the old bound was
/// for and what §8 still says about it. One per open table, and a node
/// running hundreds of shards of a few hundred tables each will pass a
/// default `ulimit -n` of 1024 without trying. A deployment that cares has to
/// set a budget — [`Caches::new`] takes one — and the right number is the one
/// CockroachDB derives from the system limit rather than any constant here.
///
/// The budget reaches the `limit` gauge as `budget as i64`, so an unlimited
/// cache reports **-1** there. That is the same -1 RocksDB uses and it is
/// meant to be read the same way.
pub const DEFAULT_OPEN_TABLES: usize = usize::MAX;

/// How many bytes of data blocks one thread keeps by default.
///
/// A size rather than a count, because blocks vary: a 16 KiB data block and a
/// much larger value block cannot be budgeted the same way.
pub const DEFAULT_BLOCK_BYTES: usize = 32 << 20;

/// The hash the caches' indexes use: a rotate, an exclusive or and a
/// multiply per word, which is all a key made of a store id, a file number
/// and an offset needs.
///
/// `HashMap`'s default is SipHash, built to withstand keys chosen to collide,
/// and these are numbers roble hands out itself. It was nearly 2% of a point
/// lookup over a store in cache, which hashes twice per table it reads: the
/// table, then the block. This is rustc's `FxHasher`, finished with its
/// rotate so that the well-mixed high bits reach the low ones the map takes
/// its bucket from.
#[derive(Default, Clone, Copy)]
struct WordHasher(u64);

impl Hasher for WordHasher {
    fn finish(&self) -> u64 {
        self.0.rotate_left(26)
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.write_u64(u64::from(b));
        }
    }

    fn write_u64(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(0xf135_7aea_2e62_a9c5);
    }

    fn write_usize(&mut self, word: usize) {
        self.write_u64(word as u64);
    }
}

/// Builds [`WordHasher`]s for a `HashMap`.
type WordHash = BuildHasherDefault<WordHasher>;

struct Slot<K, V> {
    key: K,
    value: V,
    cost: usize,
    /// The second-chance bit: set on every hit, cleared by the sweep.
    ///
    /// **Clear when an entry comes in**, so that something read once goes
    /// the first time the sweep reaches it and only a second read buys it a
    /// reprieve. When this CLOCK was also the block cache's, coming in set
    /// kept a block read once for two sweeps, and past memory that is most of
    /// what a skewed run of lookups brings in; clearing it took a lookup past
    /// memory to the device 4% less often. The block cache has since moved to
    /// [`S3Fifo`], which takes the same idea further.
    referenced: bool,
}

/// A CLOCK cache with a budget expressed in whatever unit `cost` is.
pub struct Clock<K: Eq + Hash + Clone, V: Clone> {
    slots: Vec<Option<Slot<K, V>>>,
    index: HashMap<K, usize, WordHash>,
    free: Vec<usize>,
    hand: usize,
    used: usize,
    budget: usize,
    /// What the caches export, if anything, and which of the two this is
    /// (`crate::metrics`).
    metrics: Option<std::rc::Rc<crate::metrics::CacheMetrics>>,
    which: usize,
}

impl<K: Eq + Hash + Clone, V: Clone> Clock<K, V> {
    /// A cache that holds `budget` worth of entries.
    pub fn new(budget: usize) -> Self {
        Clock {
            slots: Vec::new(),
            index: HashMap::default(),
            free: Vec::new(),
            hand: 0,
            used: 0,
            budget,
            metrics: None,
            which: 0,
        }
    }

    /// Looks `key` up, giving it a second chance if it is there.
    pub fn get(&mut self, key: &K) -> Option<V> {
        let at = *self.index.get(key)?;
        let slot = self.slots[at].as_mut()?;
        slot.referenced = true;
        Some(slot.value.clone())
    }

    /// Forgets `key`, if it is there.
    ///
    /// Not an eviction, and deliberately not counted as one: an eviction is
    /// what a cache does to make room, and their number is how an operator
    /// sees a budget that is too small. This is the opposite — the entry is
    /// gone because the thing it described is gone — and counting it would
    /// report pressure that never happened.
    pub fn remove(&mut self, key: &K) {
        let Some(at) = self.index.remove(key) else {
            return;
        };
        if let Some(slot) = self.slots[at].take() {
            self.used -= slot.cost;
        }
        self.free.push(at);
        self.usage_changed();
    }

    /// Adds `key`, evicting until it fits.
    ///
    /// An entry larger than the whole budget is **not** cached: evicting
    /// everything else to make room for one oversized thing is worse than not
    /// caching it, and the caller has the value either way.
    pub fn insert(&mut self, key: K, value: V, cost: usize) {
        if cost > self.budget {
            return;
        }
        self.usage_changed();
        if let Some(&at) = self.index.get(&key) {
            if let Some(old) = self.slots[at].take() {
                self.used -= old.cost;
            }
            self.index.remove(&key);
            self.free.push(at);
        }
        self.make_room(cost);

        let slot = Slot {
            key: key.clone(),
            value,
            cost,
            // Without a second chance: it has been read once, and that is
            // not yet a reason to keep it ([`Slot::referenced`]).
            referenced: false,
        };
        let at = match self.free.pop() {
            Some(at) => {
                self.slots[at] = Some(slot);
                at
            }
            None => {
                self.slots.push(Some(slot));
                self.slots.len() - 1
            }
        };
        self.index.insert(key, at);
        self.used += cost;
        self.usage_changed();
    }

    /// Restates what the cache holds, for whatever is recording.
    fn usage_changed(&self) {
        if let Some((usage, _, _)) = self.metrics.as_ref().map(|m| m.of(self.which)) {
            usage.set(self.used as i64);
        }
    }

    /// Records the handles this cache reports through, and its budget.
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn record_into(
        &mut self,
        metrics: std::rc::Rc<crate::metrics::CacheMetrics>,
        which: usize,
    ) {
        let (_, limit, _) = metrics.of(which);
        limit.set(self.budget as i64);
        self.metrics = Some(metrics);
        self.which = which;
    }

    /// Sweeps until `need` more fits, clearing second chances as it goes.
    fn make_room(&mut self, need: usize) {
        if self.slots.is_empty() {
            return;
        }
        // One full sweep clears every second-chance bit, so a second must
        // find something to evict. The bound is there so that a cache whose
        // accounting has gone wrong overshoots its budget rather than spins.
        let limit = self.slots.len() * 2 + 2;
        let mut steps = 0;
        while self.used + need > self.budget && !self.index.is_empty() && steps < limit {
            steps += 1;
            match self.slots[self.hand].as_mut() {
                None => {}
                Some(slot) if slot.referenced => slot.referenced = false,
                Some(_) => {
                    let slot = self.slots[self.hand].take().expect("just matched");
                    self.index.remove(&slot.key);
                    self.used -= slot.cost;
                    self.free.push(self.hand);
                    if let Some((_, _, evictions)) = self.metrics.as_ref().map(|m| m.of(self.which))
                    {
                        evictions.add(1);
                    }
                }
            }
            self.hand = (self.hand + 1) % self.slots.len();
        }
    }

    /// How many entries it holds.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// How much of the budget is spent.
    pub fn used(&self) -> usize {
        self.used
    }
}

/// How much of the block cache's budget its small queue gets, in percent.
///
/// Five rather than the paper's ten, because five read less past memory
/// (§8): at 128 to 352 MiB a lookup went to the device 1 to 3.5% less
/// often, and at 8 MiB the two were level. Five was the lowest share
/// measured.
const SMALL_PERCENT: usize = 5;

/// How many keys the ghost remembers at least, however few main holds.
const GHOST_FLOOR: usize = 64;

/// One block of an [`S3Fifo`], with what its queues need to know.
struct Queued<K, V> {
    key: K,
    value: V,
    cost: usize,
    /// Hits since it came in, or since it last went round main, up to
    /// three.
    hits: u8,
}

/// The block cache's eviction: S3-FIFO (Yang et al., "FIFO queues are all you
/// need for cache eviction", SOSP 2023), with a budget in bytes.
///
/// **Three queues.** A block comes into a small FIFO, a twentieth of the
/// budget ([`SMALL_PERCENT`]). When it reaches the end of it, it moves on to
/// the main queue if it was read while it waited, and otherwise leaves, its
/// key kept in a ghost queue. A block that misses while its key is in the
/// ghost comes back straight into main. Main is a FIFO with reinsertion: a
/// block read since it last reached the end goes round again with one hit
/// fewer, and one not read leaves. A hit counts itself in the block, up to
/// three, and moves nothing.
///
/// **Why the block cache needs more than CLOCK.** A miss here falls through to
/// the page cache, so a block both caches hold is memory spent twice. A
/// lookup past memory brings in mostly blocks that are read once, and a CLOCK
/// keeps each of those for about as long as the kernel keeps its pages; held
/// twice, they push out the blocks that are read again. In the small queue a
/// block read once leaves after a twentieth of the budget, while its pages
/// are still in the page cache, and main keeps the blocks read again. A short
/// probation alone is not enough, because a block that is read again only
/// after it has left would never get in: when the lookups move to other keys,
/// a cache that only promotes from probation keeps the old ones. The ghost is
/// what lets the new ones in, on their second miss.
///
/// **A block already held stays where it is.** A scan's read-ahead holds
/// every block it read, some of which the cache had already; such a block
/// keeps its queue and its hits, and the copy held, with whatever summary a
/// seek made for it. A table never changes under its file number, so the two
/// copies are the same bytes.
pub struct S3Fifo<K: Eq + Hash + Clone, V: Clone> {
    slots: Vec<Option<Queued<K, V>>>,
    free: Vec<usize>,
    index: HashMap<K, usize, WordHash>,
    /// Slots in the small queue, oldest first.
    small: VecDeque<usize>,
    /// Slots in main, oldest first.
    main: VecDeque<usize>,
    small_used: usize,
    main_used: usize,
    small_budget: usize,
    budget: usize,
    /// Keys the small queue let go, oldest first, each with how many it had
    /// let go by then. It holds as many as main holds blocks, and at least
    /// [`GHOST_FLOOR`].
    ghost: VecDeque<(K, u64)>,
    /// The keys the ghost still remembers, each with its latest entry's
    /// count. A key let go again has two entries, and the older one, when it
    /// leaves the ghost, must not take the newer with it; a key that came back
    /// has none here, and its entry leaves the ghost in its turn.
    ghosted: HashMap<K, u64, WordHash>,
    /// How many keys the small queue has let go.
    let_go: u64,
    /// What the caches export, if anything, and which of the two this is
    /// (`crate::metrics`).
    metrics: Option<std::rc::Rc<crate::metrics::CacheMetrics>>,
    which: usize,
}

impl<K: Eq + Hash + Clone, V: Clone> S3Fifo<K, V> {
    /// A cache that holds `budget` bytes of entries.
    pub fn new(budget: usize) -> Self {
        S3Fifo {
            slots: Vec::new(),
            free: Vec::new(),
            index: HashMap::default(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            small_used: 0,
            main_used: 0,
            small_budget: budget / 100 * SMALL_PERCENT,
            budget,
            ghost: VecDeque::new(),
            ghosted: HashMap::default(),
            let_go: 0,
            metrics: None,
            which: 0,
        }
    }

    /// Looks `key` up, counting a hit if it is there.
    pub fn get(&mut self, key: &K) -> Option<V> {
        let at = *self.index.get(key)?;
        let queued = self.slots[at].as_mut()?;
        queued.hits = (queued.hits + 1).min(3);
        Some(queued.value.clone())
    }

    /// Adds `key`, evicting until it fits: into main if the ghost remembers
    /// it, into the small queue if not, and nowhere if it is already held.
    ///
    /// An entry larger than the whole budget is **not** cached, as the
    /// [`Clock`] does not cache one.
    pub fn insert(&mut self, key: K, value: V, cost: usize) {
        if cost > self.budget || self.index.contains_key(&key) {
            return;
        }
        let to_main = self.ghosted.remove(&key).is_some();
        self.make_room(cost);
        let queued = Queued {
            key: key.clone(),
            value,
            cost,
            hits: 0,
        };
        let at = match self.free.pop() {
            Some(at) => {
                self.slots[at] = Some(queued);
                at
            }
            None => {
                self.slots.push(Some(queued));
                self.slots.len() - 1
            }
        };
        if to_main {
            self.main.push_back(at);
            self.main_used += cost;
        } else {
            self.small.push_back(at);
            self.small_used += cost;
        }
        self.index.insert(key, at);
        self.usage_changed();
    }

    /// Takes from the small queue while it is over its share, or main is
    /// empty, and from main otherwise, until `need` more fits.
    fn make_room(&mut self, need: usize) {
        // Each step moves an entry from the small queue to main, sends one
        // round main again with a hit fewer, or evicts one, so every entry
        // goes within five steps. The bound is there so that a cache whose
        // accounting has gone wrong overshoots its budget rather than spins.
        let limit = (self.small.len() + self.main.len()) * 5 + 1;
        let mut steps = 0;
        while self.used() + need > self.budget && steps < limit {
            steps += 1;
            if !self.small.is_empty()
                && (self.small_used >= self.small_budget || self.main.is_empty())
            {
                self.take_small();
            } else {
                self.take_main();
            }
        }
    }

    /// The small queue's oldest entry moves on to main if it was read while
    /// it waited, and otherwise leaves, its key into the ghost.
    fn take_small(&mut self) {
        let at = self.small.pop_front().expect("called with entries");
        let queued = self.slots[at].as_mut().expect("a queued slot is held");
        self.small_used -= queued.cost;
        if queued.hits > 0 {
            queued.hits = 0;
            self.main_used += queued.cost;
            self.main.push_back(at);
            return;
        }
        let gone = self.slots[at].take().expect("just looked at");
        self.index.remove(&gone.key);
        self.free.push(at);
        self.evicted();
        self.let_go += 1;
        self.ghosted.insert(gone.key.clone(), self.let_go);
        self.ghost.push_back((gone.key, self.let_go));
        let room = self.main.len().max(GHOST_FLOOR);
        while self.ghost.len() > room {
            let (key, count) = self.ghost.pop_front().expect("longer than room");
            if self.ghosted.get(&key) == Some(&count) {
                self.ghosted.remove(&key);
            }
        }
    }

    /// Main's oldest entry goes round again with a hit fewer if it has any,
    /// and otherwise leaves.
    fn take_main(&mut self) {
        let at = self.main.pop_front().expect("called with entries");
        let queued = self.slots[at].as_mut().expect("a queued slot is held");
        if queued.hits > 0 {
            queued.hits -= 1;
            self.main.push_back(at);
            return;
        }
        let gone = self.slots[at].take().expect("just looked at");
        self.main_used -= gone.cost;
        self.index.remove(&gone.key);
        self.free.push(at);
        self.evicted();
    }

    /// Counts an eviction, for whatever is recording.
    fn evicted(&self) {
        if let Some((_, _, evictions)) = self.metrics.as_ref().map(|m| m.of(self.which)) {
            evictions.add(1);
        }
    }

    /// Restates what the cache holds, for whatever is recording.
    fn usage_changed(&self) {
        if let Some((usage, _, _)) = self.metrics.as_ref().map(|m| m.of(self.which)) {
            usage.set(self.used() as i64);
        }
    }

    /// Records the handles this cache reports through, and its budget.
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn record_into(
        &mut self,
        metrics: std::rc::Rc<crate::metrics::CacheMetrics>,
        which: usize,
    ) {
        let (_, limit, _) = metrics.of(which);
        limit.set(self.budget as i64);
        self.metrics = Some(metrics);
        self.which = which;
    }

    /// How many entries it holds.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// How much of the budget is spent.
    pub fn used(&self) -> usize {
        self.small_used + self.main_used
    }
}

/// The table cache's shape: a CLOCK of open readers, shared by `Rc`.
type TableClock<F> = Rc<RefCell<Clock<TableKey, Rc<OpenTable<<F as Fs>::Disk>>>>>;

/// The block cache's shape. Not parameterised by the filesystem: a block is
/// bytes, and keeping it that way is what stops a cycle — the table cache
/// holds open tables, and an open table holds one of these.
type SharedBlocks = Rc<RefCell<S3Fifo<BlockKey, Rc<HeldBlock>>>>;

/// A block's decoded bytes as the cache holds them, with the summary of its
/// restart keys once a seek has been in it.
///
/// **The summary is what a seek searches** rather than the restart keys
/// spread through the block: in a block the CPU has not cached, each of those
/// is a cache miss that waits for the one before it, and the summary is one
/// small allocation ([`Summary`]).
///
/// Made at a block's first seek rather than when the block arrives, because
/// most blocks a store reads are never sought in: a scan reads its blocks
/// from their first entry on, and a compaction reads every block of its
/// inputs that way. The first seek usually finds the block still in the CPU's
/// cache from the read that brought it, so making the summary costs it no
/// misses.
///
/// **The cache's budget counts the block's bytes, not the summary**, as it
/// does not count its own bookkeeping per block. A summary is eight bytes a
/// restart point plus the prefix the block's restart keys share: 87 bytes
/// for a 16 KiB block of the benchmark's records, 0.54% of it.
pub struct HeldBlock {
    bytes: Vec<u8>,
    summary: OnceCell<Summary>,
}

/// How large, and whether a seek has made its summary: the bytes themselves
/// are a block's worth of noise.
impl std::fmt::Debug for HeldBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldBlock")
            .field("len", &self.bytes.len())
            .field("summarized", &self.summary.get().is_some())
            .finish()
    }
}

impl HeldBlock {
    /// Holds a block's decoded bytes, with no summary yet.
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        HeldBlock {
            bytes,
            summary: OnceCell::new(),
        }
    }

    /// The block's decoded bytes.
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The block, to step through.
    pub(crate) fn block(&self) -> Result<Block<'_>> {
        Ok(Block::new(&self.bytes)?)
    }

    /// The block, to seek in, and its summary, made now if no seek has made
    /// it yet.
    pub(crate) fn searchable(&self) -> Result<(Block<'_>, &Summary)> {
        let block = Block::new(&self.bytes)?;
        let summary = match self.summary.get() {
            Some(summary) => summary,
            None => {
                let made = Summary::new(&block)?;
                self.summary.get_or_init(|| made)
            }
        };
        Ok((block, summary))
    }
}

/// What identifies a block: the store, the table, and where in it.
///
/// The store for the same reason tables need it — file numbers are per
/// database — and the offset rather than the block's index, because that is
/// what a handle gives and what survives a table being reopened.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct BlockKey {
    store: u64,
    file_num: u64,
    offset: u64,
}

/// One store's view of the block cache.
///
/// Held by every open table, which is why it carries the store id rather than
/// taking one per call: a table belongs to exactly one store.
#[derive(Clone)]
pub struct BlockCache {
    blocks: SharedBlocks,
    store: u64,
}

impl BlockCache {
    /// The decoded block at `offset`, if it is still held.
    ///
    /// Decoded, not as read: a compressed block is decompressed once and kept
    /// that way, so what is cached is no longer the bytes that came off the
    /// disk (§8).
    pub fn get(&self, file_num: u64, offset: u64) -> Option<Rc<HeldBlock>> {
        self.blocks.borrow_mut().get(&BlockKey {
            store: self.store,
            file_num,
            offset,
        })
    }

    /// Keeps a decoded block, evicting until it fits, unless it is held
    /// already ([`S3Fifo`]).
    pub fn hold(&self, file_num: u64, offset: u64, block: Rc<HeldBlock>) {
        let cost = block.bytes.len();
        self.blocks.borrow_mut().insert(
            BlockKey {
                store: self.store,
                file_num,
                offset,
            },
            block,
            cost,
        );
    }

    /// How many bytes of blocks are held, across every store.
    pub fn bytes_held(&self) -> usize {
        self.blocks.borrow().used()
    }

    /// How many blocks are held, across every store.
    pub fn len(&self) -> usize {
        self.blocks.borrow().len()
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The caches every store on one thread shares.
///
/// Cloning is cheap and shares: two stores given the same `Caches` draw on one
/// budget, which is the point (§8).
pub struct Caches<F: Fs = crate::FileFs> {
    tables: TableClock<F>,
    blocks: SharedBlocks,
    next_store: Rc<std::cell::Cell<u64>>,
    /// What the caches themselves export, held so a clone shares it.
    metrics: Rc<crate::metrics::CacheMetrics>,
}

/// What identifies a table inside a shared cache.
///
/// **File numbers are per database**, so the store has to be part of the key.
/// Two shards on one thread both have a table 000007, and a cache keyed by
/// file number alone would hand one shard the other's table — a wrong answer,
/// not an error. Pebble has the same problem and solves it the same way, with
/// a per-database cache id.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct TableKey {
    store: u64,
    file_num: u64,
}

// Derived `Clone` would demand `F: Clone`, which has nothing to do with it:
// what is cloned is an `Rc`.
impl<F: Fs> Clone for Caches<F> {
    fn clone(&self) -> Self {
        Caches {
            tables: Rc::clone(&self.tables),
            blocks: Rc::clone(&self.blocks),
            next_store: Rc::clone(&self.next_store),
            metrics: Rc::clone(&self.metrics),
        }
    }
}

/// What each cache holds against its budget: the numbers that say whether
/// it is the right size.
impl<F: Fs> std::fmt::Debug for Caches<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (tables, blocks) = (self.tables.borrow(), self.blocks.borrow());
        f.debug_struct("Caches")
            .field("tables_held", &tables.len())
            .field("open_tables", &tables.budget)
            .field("block_bytes_held", &blocks.used())
            .field("block_bytes", &blocks.budget)
            .field("blocks_held", &blocks.len())
            .finish_non_exhaustive()
    }
}

/// Which store a view is for, and what the cache it draws on holds.
impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("store", &self.store)
            .field("blocks", &*self.blocks.borrow())
            .finish()
    }
}

/// What it holds against its budget, not the entries themselves.
impl<K: Eq + Hash + Clone, V: Clone> std::fmt::Debug for Clock<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clock")
            .field("len", &self.len())
            .field("used", &self.used)
            .field("budget", &self.budget)
            .finish_non_exhaustive()
    }
}

/// What it holds against its budget, and how much of that is the small
/// queue's: not the entries themselves.
impl<K: Eq + Hash + Clone, V: Clone> std::fmt::Debug for S3Fifo<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Fifo")
            .field("len", &self.len())
            .field("used", &self.used())
            .field("small_used", &self.small_used)
            .field("budget", &self.budget)
            .finish_non_exhaustive()
    }
}

impl<F: Fs> Caches<F> {
    /// Caches holding `open_tables` readers and `block_bytes` of blocks.
    pub fn new(open_tables: usize, block_bytes: usize) -> Self {
        Caches {
            tables: Rc::new(RefCell::new(Clock::new(open_tables))),
            blocks: Rc::new(RefCell::new(S3Fifo::new(block_bytes))),
            next_store: Rc::new(std::cell::Cell::new(0)),
            metrics: Rc::new(crate::metrics::CacheMetrics::default()),
        }
    }

    /// Exports what the caches hold through `provider`, with `attributes`.
    ///
    /// Theirs rather than any store's: a `Caches` is shared by every store on
    /// a thread (§8), so its budget, what it holds and what it evicts are
    /// facts about the thread, and a series per store would be the same
    /// number repeated. Which store *looked* in it is the store's own
    /// `roble.cache.lookups`.
    #[cfg(feature = "opentelemetry")]
    #[cfg_attr(docsrs, doc(cfg(feature = "opentelemetry")))]
    pub fn meter_provider<P: opentelemetry::metrics::MeterProvider + ?Sized>(
        self,
        provider: &P,
        attributes: &[opentelemetry::KeyValue],
    ) -> Self {
        let metrics = Rc::new(crate::metrics::CacheMetrics::new(provider, attributes));
        self.blocks
            .borrow_mut()
            .record_into(Rc::clone(&metrics), crate::metrics::BLOCK_CACHE);
        self.tables
            .borrow_mut()
            .record_into(Rc::clone(&metrics), crate::metrics::TABLE_CACHE);
        Caches { metrics, ..self }
    }

    /// One store's view of the block cache.
    pub(crate) fn blocks(&self, store: u64) -> BlockCache {
        BlockCache {
            blocks: Rc::clone(&self.blocks),
            store,
        }
    }

    /// How many bytes of blocks are held, against the `block_bytes` budget
    /// [`Caches::new`] was given.
    pub fn block_bytes_held(&self) -> usize {
        self.blocks.borrow().used()
    }

    /// How many blocks are held.
    pub fn blocks_held(&self) -> usize {
        self.blocks.borrow().len()
    }

    /// An identifier for a store about to draw on these caches.
    ///
    /// Handed out once per store, so that two stores sharing a cache cannot
    /// read each other's tables through a file number they both use.
    pub(crate) fn new_store_id(&self) -> u64 {
        let id = self.next_store.get();
        self.next_store.set(id + 1);
        id
    }

    /// The open table for one store's `file_num`, if it is still held.
    pub(crate) fn table(&self, store: u64, file_num: u64) -> Option<Rc<OpenTable<F::Disk>>> {
        self.tables.borrow_mut().get(&TableKey { store, file_num })
    }

    /// Holds an open table, evicting another if the count is full.
    pub(crate) fn hold_table(&self, store: u64, file_num: u64, table: Rc<OpenTable<F::Disk>>) {
        self.tables
            .borrow_mut()
            .insert(TableKey { store, file_num }, table, 1);
    }

    /// Lets go of one store's reader for `file_num`.
    ///
    /// What the obsolete sweep calls before deleting a table: the cache
    /// holds a reader for as long as its budget allows, and a reader nobody
    /// is reading is not a reason to keep a file on disk (§5).
    pub(crate) fn forget_table(&self, store: u64, file_num: u64) {
        self.tables
            .borrow_mut()
            .remove(&TableKey { store, file_num });
    }

    /// How many tables are held open, against the `open_tables` budget
    /// [`Caches::new`] was given.
    pub fn tables_held(&self) -> usize {
        self.tables.borrow().len()
    }
}

impl<F: Fs> Default for Caches<F> {
    fn default() -> Self {
        Caches::new(DEFAULT_OPEN_TABLES, DEFAULT_BLOCK_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A held block has no summary until a seek wants one, stepping through
    /// it makes none, and the first seek's is the one every later seek
    /// searches: a scan never pays for a summary, and a seek pays once.
    #[test]
    fn a_held_block_is_summarized_by_its_first_seek_and_only_then() {
        let mut b = roble_format::block::BlockBuilder::new(4);
        for i in 0..40 {
            let key = roble_format::key::encode(
                format!("k{i:03}").as_bytes(),
                1,
                roble_format::key::Kind::Set,
            );
            b.add(&key, b"v", usize::MAX, None, false);
        }
        let held = HeldBlock::new(b.finish().to_vec());
        let summarized = |held: &HeldBlock| format!("{held:?}").contains("summarized: true");
        assert!(!summarized(&held), "made with a summary");
        held.block().expect("a block");
        assert!(!summarized(&held), "stepping made a summary");
        let (_, first) = held.searchable().expect("a block");
        assert!(summarized(&held), "a seek made no summary");
        let (_, again) = held.searchable().expect("a block");
        assert!(std::ptr::eq(first, again), "the second seek made another");
    }

    #[test]
    fn block_keys_spread_over_the_low_bits_the_map_buckets_by() {
        // The map takes a key's bucket from the low bits of its hash, so a
        // hash that left them alike would put every block of a table in a
        // few buckets — a map that still answers, and slowly. A thousand
        // blocks of consecutive tables, sixteen kilobytes apart, should
        // land in most of a thousand buckets.
        use std::hash::BuildHasher;
        let build = WordHash::default();
        let mut seen = std::collections::HashSet::new();
        for i in 0..1000u64 {
            let key = BlockKey {
                store: 1,
                file_num: 7 + i / 50,
                offset: (i % 50) * 16 * 1024,
            };
            seen.insert(build.hash_one(key) & 1023);
        }
        assert!(seen.len() > 600, "only {} of 1024 buckets", seen.len());
    }

    #[test]
    fn a_usize_hashes_as_the_word_it_widens_to() {
        // One word, as a `u64` is, rather than the eight byte-at-a-time
        // rounds `Hasher`'s own `write_usize` would make of it.
        let (mut a, mut b) = (WordHasher::default(), WordHasher::default());
        a.write_usize(0x1234_5678);
        b.write_u64(0x1234_5678);
        assert_eq!(a.finish(), b.finish());
    }

    /// A store's view of the block cache counts the one cache every store on
    /// the thread shares, as `Caches::blocks_held` does, and not the blocks
    /// that store put there.
    #[test]
    fn every_stores_view_counts_the_whole_block_cache() {
        let caches: Caches = Caches::new(DEFAULT_OPEN_TABLES, 1 << 20);
        let (one, other) = (caches.blocks(0), caches.blocks(1));
        assert!(one.is_empty() && other.is_empty());
        one.hold(7, 0, Rc::new(HeldBlock::new(vec![0; 100])));
        assert_eq!((one.len(), other.len()), (1, 1));
        assert!(!other.is_empty());
        assert_eq!(other.bytes_held(), 100);
    }

    /// The default table cache keeps everything, which is what makes it a
    /// bound nobody trips over rather than a cliff somebody falls off.
    ///
    /// A count smaller than the store is the shape that hurts: the entry
    /// evicted is the one about to be asked for, so the cost is not a lower
    /// hit rate but a reopen on nearly every lookup.
    #[test]
    fn an_unlimited_cache_evicts_nothing() {
        let mut c: Clock<u32, u32> = Clock::new(DEFAULT_OPEN_TABLES);
        assert!(c.is_empty());
        // More than the old default of 128, so this would have swept.
        for k in 0..1_000 {
            c.insert(k, k, 1);
        }
        assert_eq!(c.len(), 1_000, "an unlimited cache dropped something");
        for k in 0..1_000 {
            assert_eq!(c.get(&k), Some(k), "entry {k} was evicted");
        }
    }

    /// And a budget still bounds, because a deployment that cares about file
    /// descriptors has to be able to say so (§8).
    #[test]
    fn a_budget_still_bounds_when_one_is_given() {
        let mut c: Clock<u32, u32> = Clock::new(16);
        for k in 0..1_000 {
            c.insert(k, k, 1);
        }
        assert_eq!(c.len(), 16, "a cache given a budget did not keep to it");
    }

    #[test]
    fn a_touch_buys_one_reprieve_from_the_sweep() {
        // The second chance, precisely. A newly inserted entry arrives
        // without one, so the first sweep takes the first entry it reaches.
        // After that, touching an entry is what moves the axe onto its
        // neighbour.
        let mut c: Clock<u32, u32> = Clock::new(3);
        for k in 0..3 {
            c.insert(k, k, 1);
        }

        c.insert(3, 3, 1);
        assert_eq!(c.len(), 3, "the budget is a count of three");
        assert!(c.get(&0).is_none(), "the hand took the first entry");

        // Now 1 is touched and 2 is not, so the next sweep must take 2.
        assert_eq!(c.get(&1), Some(1));
        c.insert(4, 4, 1);
        assert_eq!(c.get(&1), Some(1), "the touched entry survived");
        assert!(c.get(&2).is_none(), "the untouched one did not");
        assert_eq!(c.len(), 3);
    }

    #[test]
    fn an_entry_read_once_goes_before_one_read_again() {
        // A was read again after it came in and B was not, and B is past
        // A as the hand goes. B arrives without a second chance, so the
        // sweep that clears A's takes B. Arriving with one, B would have its
        // bit cleared too, the sweep would come round to A first, and the
        // entry that was read again would go for the one that was not.
        let mut c: Clock<u32, u32> = Clock::new(2);
        c.insert(0, 0, 1);
        assert_eq!(c.get(&0), Some(0));
        c.insert(1, 1, 1);
        c.insert(2, 2, 1);
        assert_eq!(c.get(&0), Some(0), "the entry read again was taken");
        assert!(c.get(&1).is_none(), "the entry read once should have gone");
    }

    #[test]
    fn everything_referenced_still_makes_room() {
        // The case the sweep has to handle: every entry has its second-chance
        // bit set, so the first pass clears them and the second evicts.
        let mut c: Clock<u32, u32> = Clock::new(4);
        for k in 0..4 {
            c.insert(k, k, 1);
            assert_eq!(c.get(&k), Some(k));
        }
        c.insert(99, 99, 1);
        assert_eq!(c.len(), 4, "still within budget: {}", c.len());
        assert_eq!(c.get(&99), Some(99));
    }

    #[test]
    fn the_sweep_steps_over_a_slot_a_removal_emptied() {
        // A removal leaves its slot empty until an insert reuses it. A sweep
        // that reaches it first has nothing there to evict, and goes on to
        // the next slot.
        let mut c: Clock<u32, u32> = Clock::new(3);
        for k in 0..3 {
            c.insert(k, k, 1);
        }
        c.remove(&0);
        c.insert(3, 3, 2);
        assert_eq!(c.get(&1), None, "the entry past the empty slot went");
        assert_eq!((c.get(&2), c.get(&3)), (Some(2), Some(3)));
        assert_eq!(c.used(), 3);
    }

    #[test]
    fn a_budget_in_bytes_is_counted_in_bytes() {
        let mut c: Clock<u32, u32> = Clock::new(100);
        c.insert(1, 1, 60);
        c.insert(2, 2, 30);
        assert_eq!(c.used(), 90);
        // 60 + 30 + 50 does not fit, so something goes.
        c.insert(3, 3, 50);
        assert!(c.used() <= 100, "used {} over budget", c.used());
        assert_eq!(c.get(&3), Some(3));
    }

    #[test]
    fn an_entry_larger_than_the_budget_is_not_cached() {
        // Better than evicting everything for one oversized thing.
        let mut c: Clock<u32, u32> = Clock::new(10);
        c.insert(1, 1, 4);
        c.insert(2, 2, 99);
        assert_eq!(c.get(&2), None, "the oversized entry is not held");
        assert_eq!(
            c.get(&1),
            Some(1),
            "and it evicted nothing to find that out"
        );
    }

    #[test]
    fn replacing_a_key_does_not_double_count_it() {
        let mut c: Clock<u32, u32> = Clock::new(100);
        c.insert(1, 1, 40);
        c.insert(1, 7, 40);
        assert_eq!(c.len(), 1);
        assert_eq!(c.used(), 40, "used {} after replacing one entry", c.used());
        assert_eq!(c.get(&1), Some(7));
    }

    #[test]
    fn a_clock_prints_what_it_holds_against_its_budget() {
        let mut c: Clock<u32, u32> = Clock::new(100);
        c.insert(1, 1, 40);
        let printed = format!("{c:?}");
        for part in ["len: 1", "used: 40", "budget: 100"] {
            assert!(printed.contains(part), "{part} in {printed}");
        }
    }

    impl<K: Eq + Hash + Clone + std::fmt::Debug, V: Clone> S3Fifo<K, V> {
        /// Checks that the bookkeeping agrees with itself: every held entry
        /// is in exactly one queue, once, under the key that finds it; the
        /// byte counts are the entries' costs; and nothing the ghost
        /// remembers is held.
        fn check(&self) {
            let mut seen = vec![false; self.slots.len()];
            for (queue, used) in [(&self.small, self.small_used), (&self.main, self.main_used)] {
                let mut sum = 0;
                for &at in queue {
                    assert!(!seen[at], "slot {at} is queued twice");
                    seen[at] = true;
                    let queued = self.slots[at].as_ref().expect("a queued slot is held");
                    assert_eq!(self.index.get(&queued.key), Some(&at), "{:?}", queued.key);
                    assert!(queued.hits <= 3, "{} hits", queued.hits);
                    sum += queued.cost;
                }
                assert_eq!(sum, used, "the queue's bytes");
            }
            assert_eq!(self.index.len(), self.small.len() + self.main.len());
            for &at in &self.free {
                assert!(self.slots[at].is_none() && !seen[at], "slot {at} is free");
            }
            assert_eq!(self.free.len() + self.index.len(), self.slots.len());
            let used = self.used();
            assert!(used <= self.budget, "{used} over {}", self.budget);
            let in_ghost: std::collections::HashSet<&(K, u64)> = self.ghost.iter().collect();
            for (key, count) in &self.ghosted {
                assert!(!self.index.contains_key(key), "{key:?} held and ghosted");
                assert!(in_ghost.contains(&(key.clone(), *count)), "{key:?}");
            }
        }
    }

    /// The keys each of an `S3Fifo`'s queues holds, oldest first, with their
    /// hits; checked first.
    #[allow(clippy::type_complexity)]
    fn queues(c: &S3Fifo<u32, u32>) -> (Vec<(u32, u8)>, Vec<(u32, u8)>) {
        c.check();
        let keys = |q: &VecDeque<usize>| {
            q.iter()
                .map(|&at| {
                    let queued = c.slots[at].as_ref().expect("held");
                    (queued.key, queued.hits)
                })
                .collect()
        };
        (keys(&c.small), keys(&c.main))
    }

    /// A block read while it waits in the small queue moves on to main when
    /// it reaches the end; one nobody read leaves, and the ghost keeps its
    /// key. Nothing leaves before the budget is spent.
    #[test]
    fn s3fifo_moves_a_block_read_while_small_to_main_and_lets_go_of_one_not_read() {
        // Room for 200 entries, the small queue's share of it ten.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(2000);
        for k in 0..200 {
            c.insert(k, k, 10);
        }
        let (small, main) = queues(&c);
        assert_eq!(
            (small.len(), main.len()),
            (200, 0),
            "all of it comes in small"
        );
        assert_eq!(c.get(&0), Some(0));
        c.insert(200, 200, 10);
        let (small, main) = queues(&c);
        assert_eq!(
            main,
            vec![(0, 0)],
            "read while small, on to main, hits spent"
        );
        assert_eq!(small.first(), Some(&(2, 0)));
        assert_eq!(c.get(&1), None, "never read, gone");
        assert_eq!(c.ghosted.get(&1), Some(&1), "and remembered");
        assert_eq!((c.len(), c.used()), (200, 2000));
    }

    /// A key the ghost remembers comes back straight into main, and the
    /// ghost forgets it; a key it does not comes into the small queue.
    #[test]
    fn s3fifo_brings_a_key_the_ghost_remembers_straight_into_main() {
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(2000);
        for k in 0..201 {
            c.insert(k, k, 10);
        }
        assert_eq!(c.get(&0), None, "let go to the ghost");
        c.insert(0, 0, 10);
        let (small, main) = queues(&c);
        assert_eq!(main, vec![(0, 0)], "back into main");
        assert!(!c.ghosted.contains_key(&0), "and no longer a ghost");
        c.insert(500, 500, 10);
        let (small_after, _) = queues(&c);
        assert_eq!(
            small_after.last(),
            Some(&(500, 0)),
            "a stranger comes in small"
        );
        assert_eq!(small_after.len(), small.len());
    }

    /// Main is a FIFO with reinsertion: a block read since it last reached
    /// the end goes round again with a hit fewer, hits counting up to three;
    /// one not read leaves, without a ghost, and starts over in the small
    /// queue if it comes back. Main is taken from only while the small queue
    /// is under its share, here while it is empty.
    #[test]
    fn s3fifo_sends_a_main_block_read_since_round_again_with_a_hit_fewer() {
        // A share of 5 bytes, under any one entry.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(100);
        for k in [0, 1, 2] {
            c.insert(k, k, 30);
            assert_eq!(c.get(&k), Some(k));
        }
        c.insert(3, 3, 10);
        // Over the budget: 0, 1 and 2 were read, so move on, and 3 goes.
        c.insert(4, 4, 10);
        assert_eq!(c.get(&3), None);
        // 3 comes back into main, taking 4 out of the small queue for it.
        c.insert(3, 3, 10);
        let (small, main) = queues(&c);
        assert!(small.is_empty(), "{small:?}");
        assert_eq!(main, vec![(0, 0), (1, 0), (2, 0), (3, 0)]);
        for _ in 0..4 {
            assert_eq!(c.get(&0), Some(0));
        }
        assert_eq!(c.get(&1), Some(1));
        let (_, main) = queues(&c);
        assert_eq!((main[0], main[1]), ((0, 3), (1, 1)), "three hits at most");

        // 4 comes back into main too, and main makes room for it: 0 and 1
        // go round, 2 goes.
        c.insert(4, 4, 10);
        let (_, main) = queues(&c);
        assert_eq!(main, vec![(3, 0), (0, 2), (1, 0), (4, 0)]);
        assert_eq!(c.get(&2), None);
        assert!(!c.ghosted.contains_key(&2), "main keeps no ghosts");

        // 2 starts over in the small queue, and main makes room for it: 3
        // goes, 0 round again, 1 goes.
        c.insert(2, 2, 50);
        let (small, main) = queues(&c);
        assert_eq!(small, vec![(2, 0)]);
        assert_eq!(main, vec![(4, 0), (0, 1)]);
    }

    /// The small queue gives up its oldest once it holds its share, not only
    /// once it holds more.
    #[test]
    fn s3fifo_takes_from_the_small_queue_once_it_holds_its_share() {
        // A share of 5 bytes.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(100);
        c.insert(0, 0, 50);
        assert_eq!(c.get(&0), Some(0));
        c.insert(1, 1, 50);
        c.insert(2, 2, 5);
        let (small, main) = queues(&c);
        assert_eq!(
            (small, main),
            (vec![(2, 0)], vec![(0, 0)]),
            "5 bytes, its share"
        );
        c.insert(3, 3, 50);
        let (small, main) = queues(&c);
        assert_eq!((small, main), (vec![(3, 0)], vec![(0, 0)]), "2 went, not 0");
    }

    /// With main empty, the small queue gives up its oldest under its share
    /// too: there is nothing else to take.
    #[test]
    fn s3fifo_takes_from_the_small_queue_under_its_share_while_main_is_empty() {
        // A share of 50 bytes.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(1000);
        c.insert(0, 0, 40);
        c.insert(1, 1, 970);
        let (small, main) = queues(&c);
        assert_eq!((small, main), (vec![(1, 0)], vec![]));
    }

    /// A block held already stays where it is, with its hits and the copy
    /// held: a scan's read-ahead holds every block it reads, and one it
    /// re-reads is the same bytes.
    #[test]
    fn s3fifo_keeps_a_block_it_holds_where_it_is() {
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(1000);
        c.insert(1, 10, 40);
        c.insert(2, 20, 40);
        assert_eq!(c.get(&1), Some(10));
        c.insert(1, 11, 40);
        let (small, _) = queues(&c);
        assert_eq!(small, vec![(1, 1), (2, 0)], "the same place, the same hits");
        assert_eq!(c.get(&1), Some(10), "the copy held");
        assert_eq!((c.len(), c.used()), (2, 80));
    }

    /// The point of the small queue: a long run of blocks read once, as a
    /// lookup past memory brings in, goes through it and leaves main, and
    /// the blocks read again there, alone.
    #[test]
    fn s3fifo_lets_a_run_of_blocks_read_once_go_without_touching_main() {
        // Room for 100 entries; the small queue's share is five.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(1000);
        for k in 0..50 {
            c.insert(k, k, 10);
            assert_eq!(c.get(&k), Some(k));
        }
        for k in 1000..3000 {
            c.insert(k, k, 10);
        }
        for k in 0..50 {
            assert_eq!(c.get(&k), Some(k), "{k} was read again and is gone");
        }
        let (small, main) = queues(&c);
        assert_eq!((small.len(), main.len()), (50, 50));
    }

    /// The point of the ghost: when the lookups move to other blocks, read
    /// again only after the small queue would have let them go, the new
    /// blocks take main over from the old. A cache that only promoted from
    /// its small queue would keep the old ones for good.
    #[test]
    fn s3fifo_takes_main_over_for_blocks_the_lookups_move_to() {
        // Room for 100 entries; the small queue's share is five.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(1000);
        let read = |c: &mut S3Fifo<u32, u32>, keys: std::ops::Range<u32>| {
            for k in keys {
                if c.get(&k).is_none() {
                    c.insert(k, k, 10);
                }
            }
        };
        // 80 blocks read again and again, among blocks read once, fill main.
        for round in 0..4 {
            read(&mut c, 0..80);
            read(&mut c, 2000 + round * 50..2050 + round * 50);
        }
        let (_, main) = queues(&c);
        assert_eq!(main.len(), 80, "{main:?}");
        assert!(main.iter().all(|&(k, _)| k < 80), "{main:?}");
        // The lookups move to 80 others, each read again only after the
        // small queue has let it go.
        for _ in 0..6 {
            read(&mut c, 1000..1080);
        }
        assert!(
            (1000..1080).all(|k| c.get(&k).is_some()),
            "the new blocks are held"
        );
        let old = (0..80).filter(|k| c.get(k).is_some()).count();
        assert!(old <= 20, "{old} old blocks in the room the new left");
        c.check();
    }

    /// A key let go, back, and let go again has two entries in the ghost.
    /// The older one leaving must not take the ghost's memory of the newer.
    #[test]
    fn s3fifo_forgets_a_ghost_entry_without_the_key_let_go_after_it() {
        // No small share: every new key into a full cache lets the oldest
        // small one go.
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(10);
        for k in 0..11 {
            c.insert(k, k, 1);
        }
        assert_eq!(c.ghost.front(), Some(&(0, 1)));
        c.insert(0, 0, 1);
        let (_, main) = queues(&c);
        assert_eq!(main, vec![(0, 0)]);
        // Out of main, which leaves no ghost, and in again as a stranger.
        c.take_main();
        c.insert(0, 0, 1);
        // Nine more let 2 to 10 go, and the tenth 0 again.
        for k in 11..21 {
            c.insert(k, k, 1);
        }
        assert_eq!(c.ghosted.get(&0), Some(&12), "let go a second time");
        // Enough keys after it that the first entry for 0 leaves the ghost.
        for k in 21..74 {
            c.insert(k, k, 1);
        }
        assert_eq!(c.ghost.len(), GHOST_FLOOR, "the ghost's floor");
        assert!(!c.ghost.contains(&(0, 1)), "the first entry has left");
        c.insert(0, 0, 1);
        let (_, main) = queues(&c);
        assert_eq!(main, vec![(0, 0)], "the second one still brings it back");
    }

    /// A budget too small for the small queue to have a share still works:
    /// the oldest small entry goes, or moves on if it was read.
    #[test]
    fn s3fifo_works_with_a_share_that_rounds_to_nothing() {
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(50);
        for k in 0..5 {
            c.insert(k, k, 10);
        }
        assert_eq!(c.get(&0), Some(0));
        c.insert(5, 5, 10);
        let (small, main) = queues(&c);
        assert_eq!(main, vec![(0, 0)]);
        assert_eq!(small, vec![(2, 0), (3, 0), (4, 0), (5, 0)]);

        let mut none: S3Fifo<u32, u32> = S3Fifo::new(0);
        none.insert(1, 1, 1);
        assert_eq!((none.len(), none.get(&1)), (0, None));
        let mut one: S3Fifo<u32, u32> = S3Fifo::new(1);
        one.insert(1, 1, 1);
        one.insert(2, 2, 1);
        assert_eq!((one.get(&1), one.get(&2)), (None, Some(2)));
    }

    /// As the CLOCK: better not to cache one oversized entry than to evict
    /// everything else for it.
    #[test]
    fn s3fifo_does_not_cache_an_entry_larger_than_its_budget() {
        let mut c: S3Fifo<u32, u32> = S3Fifo::new(10);
        c.insert(1, 1, 4);
        c.insert(2, 2, 99);
        assert_eq!(c.get(&2), None);
        assert_eq!(
            c.get(&1),
            Some(1),
            "and it evicted nothing to find that out"
        );
    }

    /// Any mix of inserts and lookups, at budgets from nothing to a few
    /// hundred entries: the bookkeeping agrees with itself after every step,
    /// and a lookup answers with the value its key came in with.
    #[test]
    fn s3fifo_keeps_its_books_through_any_mix() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for budget in [0, 1, 37, 100, 1_000, 5_000] {
            let mut c: S3Fifo<u32, u32> = S3Fifo::new(budget);
            let mut came_in = HashMap::new();
            for step in 0..20_000u32 {
                let key = next(400) as u32;
                if next(3) == 0 {
                    if let Some(value) = c.get(&key) {
                        assert_eq!(Some(&value), came_in.get(&key), "{key}");
                    }
                } else if !c.index.contains_key(&key) {
                    c.insert(key, step, 1 + next(40) as usize);
                    came_in.insert(key, step);
                } else {
                    c.insert(key, u32::MAX, 1);
                }
                c.check();
            }
        }
    }
}
