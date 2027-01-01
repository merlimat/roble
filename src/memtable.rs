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

//! The memtable: a skiplist over an arena, keyed by internal key (§4).
//!
//! Three things about the shape, each of which has a reason beyond taste.
//!
//! **An arena, not a map of boxes.** Keys and values are appended to one
//! buffer and nodes hold offsets into it. A memtable's whole point is that it
//! fills to a size and is then thrown away in one go (§8: arenas of 4 MiB, to
//! match Oxia), and the size it has filled is a number this can answer exactly
//! rather than estimate. A map of separately allocated entries can do neither.
//!
//! **A node is one record in the arena, and links are offsets to records.**
//! A node's header, its forward links and its key sit together, key last, and
//! a link is the byte offset of the record it points to. So a hop through the
//! list lands on one record, whose links and key are usually in the cache
//! line the hop already fetched — the layout of Pebble's `arenaskl` and
//! RocksDB's `InlineSkipList`, for the same reason. Kept apart, as they were
//! for a while — the nodes' bookkeeping in one `Vec`, the links in a second
//! and the bytes in the arena — a hop touched four places: the node, its
//! links, the next node, and that node's key. Once a memtable is larger than
//! the CPU's caches each of the four is a trip to memory, and at the 240,000
//! entries YCSB B leaves in a 64 MiB memtable, searching it was a third of
//! every operation (`bench/`).
//!
//! Offsets rather than pointers keep the whole structure safe code — `roble`
//! denies `unsafe` outside the two places §10 names, and a skiplist is the
//! classic reason to want it. An offset costs a bounds check where a pointer
//! would not, and buys a structure that cannot dangle.
//!
//! **Heights come from a seeded generator.** A skiplist's shape is random, and
//! a store whose shape depends on the thread's luck does not replay (§9). The
//! generator is part of the memtable, seeded when it is made, so the same
//! inserts in the same order build the same list every time.
//!
//! **Level zero is linked backwards as well.** Each record also holds the
//! offset of the one before it at level zero, so a step back is one hop, as
//! a step forward is. Without it a step back was a search from the top for
//! the predecessor of a copy of the current key — a descent and an
//! allocation for every entry a reverse scan steps over, which is the
//! direction Oxia's `KeyRangeScanReverse` steps in. Pebble's `arenaskl` keeps
//! a back link at every level, for its lock-free insert, and steps back by
//! level zero's; with one writer, level zero's is the only one roble needs.
//!
//! **Two kinds of key are found without a search of the list.** A search is a
//! hop to memory for every node it compares, which is most of what a write or
//! a read of one key costs in a memtable.
//!
//! - A key past every other is linked after the last node of each level,
//!   which the memtable keeps ([`Memtable::insert`]). Writes in key order are
//!   all such keys, and so is the newest entry of a log kept beside other
//!   keys.
//! - A read of one key finds the newest version of it in a table of them,
//!   by the key's hash ([`MemtableCursor::seek_newest`]). Keeping the table
//!   costs every write a hash and a slot, so a memtable keeps one only in a
//!   store that reads single keys ([`Memtable::filing`]).
//!
//! Neither changes the list: the same inserts build the same nodes and links
//! with them or without.

use std::cmp::Ordering;

use roble_format::key::{self, Kind, TRAILER_LEN};
use roble_format::rangedel::Tombstone;

use crate::error::{Error, Result};

/// The tallest a node can be. Four to the twelfth is sixteen million entries,
/// far past what fits in an arena of a few megabytes.
const MAX_HEIGHT: usize = 12;

/// One node in four is promoted to the next level up.
const BRANCHING: u64 = 4;

/// The index that means "no node".
const NIL: u32 = u32::MAX;

/// The most bytes an arena holds. Every offset into it is a `u32`, and the
/// largest `u32` is [`NIL`], so a record that would end past this is refused.
/// Given offsets that wrap, it would point at another record's bytes, or sit
/// at `NIL` and be lost.
pub(crate) const ARENA_LIMIT: usize = u32::MAX as usize;

/// The most an entry's record costs the arena beyond its user key and value:
/// the header, links at the tallest height, and the trailer its key is kept
/// with. Heights are drawn at random, so the tallest is the only figure that
/// bounds a record before it is drawn. Pebble bounds an entry the same way
/// (`memTableEntrySize`, `arenaskl.MaxNodeSize`).
const RECORD_BOUND: usize = LINKS + 4 * MAX_HEIGHT + TRAILER_LEN;

/// The most a batch of `len` bytes and `count` entries can take of an arena:
/// its bytes, which hold every key and value, and each entry's bookkeeping.
pub(crate) fn arena_bound(len: usize, count: u32) -> usize {
    len.saturating_add((count as usize).saturating_mul(RECORD_BOUND))
}

/// Where each field of a node's record is, from the record's start.
///
/// A record is `key_len`, `value_at` and `value_len` as little-endian `u32`s,
/// then its back link — the record before it at level zero, as a `u32` — then
/// the height as one byte, then that many forward links as `u32`s, then the
/// key, then — until the value is replaced — the value. Unaligned on
/// purpose: a record is as long as its fields and no longer, and an unaligned
/// load costs nothing on any machine this runs on.
///
/// The value is reached through `value_at` rather than found after the key
/// because a replaced value is appended at the end of the arena (see
/// [`Memtable::insert`]), and the record has to be able to point there.
const KEY_LEN: usize = 0;
const VALUE_AT: usize = 4;
const VALUE_LEN: usize = 8;
const BACK: usize = 12;
const HEIGHT: usize = 16;
const LINKS: usize = 17;

/// Compares two encoded internal keys.
///
/// Both are known to be well-formed: everything that enters the list is
/// checked on the way in, and every seek target is checked before the search
/// starts. The debug assertion says so rather than leaving it understood.
fn order(a: &[u8], b: &[u8]) -> Ordering {
    debug_assert!(a.len() >= TRAILER_LEN && b.len() >= TRAILER_LEN);
    let (a_user, a_trailer) = a.split_at(a.len() - TRAILER_LEN);
    let (b_user, b_trailer) = b.split_at(b.len() - TRAILER_LEN);
    let a_trailer = u64::from_le_bytes(a_trailer.try_into().expect("8 bytes"));
    let b_trailer = u64::from_le_bytes(b_trailer.try_into().expect("8 bytes"));
    // User key ascending, then the raw trailer descending: the newest version
    // of a key is the first one a forward scan meets.
    a_user.cmp(b_user).then_with(|| b_trailer.cmp(&a_trailer))
}

/// The trailer of an encoded internal key: its sequence number and kind. Of
/// two versions of a user key, the newer has the larger.
fn trailer_of(key: &[u8]) -> u64 {
    let trailer = &key[key.len() - TRAILER_LEN..];
    u64::from_le_bytes(trailer.try_into().expect("8 bytes"))
}

/// The hash a user key is filed under in a memtable's table of newest
/// versions ([`Memtable::slot_of`]).
///
/// Eight bytes at a time, each multiplied in, and the high half of the last
/// product: the half every byte of the key has reached. Fixed, with no seed,
/// so a run replays (§9), and written out because a point read computes one
/// before it looks at a memtable, so its cost is every lookup's.
pub(crate) fn hash_of(user: &[u8]) -> u32 {
    const K: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut h = (user.len() as u64).wrapping_mul(K);
    let (words, rest) = user.as_chunks::<8>();
    for word in words {
        h = (h.rotate_left(27) ^ u64::from_le_bytes(*word)).wrapping_mul(K);
    }
    if !rest.is_empty() {
        let mut word = [0; 8];
        word[..rest.len()].copy_from_slice(rest);
        h = (h.rotate_left(27) ^ u64::from_le_bytes(word)).wrapping_mul(K);
    }
    (h >> 32) as u32
}

/// The slot a key with `hash` is looked for first, in a table of `len`.
///
/// The hash scaled to the table's length, so a table need not hold a power
/// of two of slots and is no larger than its keys ask for.
fn first_slot(hash: u32, len: usize) -> usize {
    ((u64::from(hash) * len as u64) >> 32) as usize
}

/// How many slots hold `keys` user keys under three quarters full.
fn slots_for(keys: usize) -> usize {
    keys + keys / 3 + 1
}

/// The largest table of newest versions a memtable takes in one step, when
/// its arena goes to its budget ([`Memtable::make_room`]): 64 MiB of slots,
/// which is six million keys, and a memtable of about a gigabyte.
const SLOTS_AT_ONCE: usize = 8 << 20;

/// A memtable.
pub struct Memtable {
    /// Range deletions, kept apart from the point keys and sorted by start.
    ///
    /// §4 gives these a skiplist of their own "so a point read never walks
    /// tombstones it doesn't need". A sorted `Vec` serves that reason at a
    /// memtable's scale — a 4 MiB arena holds few tombstones, and they are
    /// searched, not walked — and a second skiplist can replace it the day a
    /// workload shows it needs one.
    ranges: Vec<Tombstone>,
    /// Every node's record, in the order they were inserted, and every
    /// replacement value after them.
    arena: Vec<u8>,
    /// How many nodes there are.
    count: usize,
    /// The bytes of the keys and values it was given, which is what
    /// [`Memtable::bytes`] reports and not the arena's length: the arena also
    /// holds each record's header and links.
    given: usize,
    /// The head's forward links, one per level.
    head: [u32; MAX_HEIGHT],
    /// The last node at each level, `NIL` where a level has none: where a
    /// key past every other one is linked, with no search ([`Memtable::insert`]).
    tail: [u32; MAX_HEIGHT],
    /// The tallest node so far.
    height: usize,
    rng: u64,
    /// Whether the newest version of each user key is filed in `slots`: in
    /// the memtables of a store that reads single keys, from the one after
    /// the first such read searched ([`Memtable::filing`]).
    filed: bool,
    /// Whether a read of a single key has searched the list because nothing
    /// was filed, which is what tells a store its next memtable should file
    /// ([`Memtable::files_next`]).
    searched: std::cell::Cell<bool>,
    /// The newest version of each user key, in an open-addressed table: the
    /// key's hash in a slot's high half and its node's offset plus one in the
    /// low, zero for an empty slot ([`Memtable::slot_of`]). A read of one key
    /// finds it here and not by a search of the list.
    slots: Vec<u64>,
    /// How many slots are taken.
    slots_used: usize,
    /// What the store will let this memtable hold before it is written out,
    /// in keys and values, or zero for one that has no budget — a batch's
    /// index, or a store's whose budget is more than an arena holds
    /// ([`Memtable::with_budget`]). The arena grows to what that takes in one
    /// step rather than by doubling ([`Memtable::make_room`]).
    budget: usize,
    /// The most what it has been given can take of the arena: the
    /// [`arena_bound`]s of the batches applied, summed. Pebble's
    /// `memTable.prepare` reserves the same way.
    ///
    /// A batch is weighed against this rather than against the arena
    /// ([`Memtable::fits`]), so the batches replayed from a log are taken as
    /// they were when they were written, whatever heights their records draw
    /// the second time. The arena is never longer than this.
    reserved: usize,
    /// Where `apply` builds each entry's internal key before inserting it,
    /// kept so that a write does not allocate one: the key is copied into the
    /// arena at once and the buffer is free again for the next.
    key: Vec<u8>,
}

/// How large an arena grows the ordinary way before it goes straight to its
/// budget ([`Memtable::make_room`]): small enough that the copy it saves
/// nothing on is cheap, large enough that an idle store's memtable — and
/// Oxia runs hundreds of stores, most of them idle — is not handed its whole
/// budget for a handful of writes.
const GROW_TO_BUDGET_PAST: usize = 1 << 20;

/// How many bytes a memtable holds before a write writes it out (§4, §8).
///
/// Pebble's `MemTableSize`, and the same 4 MiB, which is also what Oxia runs
/// with. Small enough that a flush is a short operation and a store that
/// crashes loses little; large enough that a table is worth writing.
pub(crate) const MEMTABLE_SIZE: u64 = 4 << 20;

/// What share of the budget a store keeps back for the writes that arrive
/// while a memtable is being written out (§5).
///
/// The budget is what a store holds across **every** memtable it has, so the
/// one in front and the one a flush is writing out share it. They do not
/// share it evenly: the one being written out is the one that filled, and
/// the one in front needs only the room the writes arriving during that
/// flush ask for. Dividing the budget in two would halve the tables a flush
/// writes, and halving them doubles how often L0 reaches the depth the
/// picker compacts it at — which is paying a third of a store's write
/// throughput for room nothing uses (measured, `bench/`).
///
/// So the reserve is an eighth, which at the 4 MiB default is 512 KiB and at
/// the 64 MiB one is 8 MiB. roble cannot do better than a fraction here: how
/// long a flush takes is a question about the clock, and §10 does not let a
/// store ask it. What the fraction has to cover is the writes of one flush,
/// and the two are not independent — a bigger budget means a longer flush
/// *and* a larger eighth.
///
/// A store with nobody to hand the flush to never reaches this line for any
/// purpose: the reserve is room for a flush running beside the writes, and
/// without one there is nothing to make room for.
pub(crate) const FLUSH_RESERVE: u64 = 8;

/// How much it holds, not what.
impl std::fmt::Debug for Memtable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memtable")
            .field("len", &self.len())
            .field("bytes", &self.bytes())
            .field("range_deletions", &self.ranges.len())
            .finish_non_exhaustive()
    }
}

impl Memtable {
    /// An empty memtable whose shape is determined by `seed`.
    pub fn new(seed: u64) -> Self {
        Memtable {
            ranges: Vec::new(),
            arena: Vec::new(),
            count: 0,
            given: 0,
            head: [NIL; MAX_HEIGHT],
            tail: [NIL; MAX_HEIGHT],
            height: 1,
            filed: false,
            searched: std::cell::Cell::new(false),
            slots: Vec::new(),
            slots_used: 0,
            budget: 0,
            reserved: 0,
            key: Vec::new(),
            // A zero seed would leave the generator stuck, so it is nudged.
            rng: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    /// An empty memtable that a store will fill to `budget` bytes of keys and
    /// values.
    ///
    /// The budget is what a store's memtables are written out at, so it says
    /// how large this one's arena will get ([`Memtable::whole`]), and the
    /// arena goes there in one step once it is past [`GROW_TO_BUDGET_PAST`].
    /// Grown by doubling the way a `Vec` grows, the arena reallocated at each
    /// power of two and held the old copy and the new at once while it moved:
    /// a 64 MiB store's memtable passed 43 MiB on its way to its 56 MiB flush
    /// line, took an 86 MiB allocation, and held 129 MiB for the copy — the
    /// largest single thing a store held at its peak in YCSB A, and a 64 MiB
    /// memtable kept in an 86 MiB one afterwards (`bench/`).
    ///
    /// A budget of [`ARENA_LIMIT`] or more counts as none. No memtable reaches
    /// it, because its arena is full first, so it does not say how large the
    /// arena will get. `u64::MAX`, which turns a store's budget off
    /// ([`crate::Options::memtable_size`]), is one of them.
    pub fn with_budget(seed: u64, budget: usize) -> Self {
        Memtable {
            budget: if budget < ARENA_LIMIT { budget } else { 0 },
            ..Self::new(seed)
        }
    }

    /// Whether this memtable files the newest version of each user key by
    /// the key's hash, for a read of one key to find with no search of the
    /// list ([`MemtableCursor::seek_newest`]).
    ///
    /// Filing costs every write a hash and a slot, and pays at a read of a
    /// single key. So a store turns it on for the memtable that follows one
    /// such a read had to search ([`Memtable::files_next`]), and from then
    /// on for good. A store that only takes writes, or is only scanned,
    /// never pays for it, and neither does a batch's index.
    pub(crate) fn filing(mut self, on: bool) -> Self {
        self.filed = on;
        self
    }

    /// Whether the memtable that takes this one's place should file its
    /// keys: this one does, or a read of a single key has searched it.
    pub(crate) fn files_next(&self) -> bool {
        self.filed || self.searched.get()
    }

    /// Room in the arena for `more` bytes, before they are appended.
    ///
    /// Below [`GROW_TO_BUDGET_PAST`], and for a memtable with no budget,
    /// nothing: the append grows the arena as a `Vec` grows. Past it, the
    /// arena is grown at once to all it will hold ([`Memtable::whole`]), so
    /// it moves once and small. Past that — a batch larger than the
    /// allowance, or records that change shape partway — the ordinary growth
    /// resumes: growing by exactly what each write needs would move it on
    /// every write.
    ///
    /// The ordinary growth carries on too if the allocator refuses that much,
    /// as it may when the budget is more than the machine has. The memtable
    /// may never hold that much, so a refusal is no reason to end the process.
    fn make_room(&mut self, more: usize) {
        let needed = self.arena.len() + more;
        if needed <= self.arena.capacity() || needed <= GROW_TO_BUDGET_PAST {
            return;
        }
        let whole = self.whole();
        if needed <= whole {
            let _ = self.arena.try_reserve_exact(whole - self.arena.len());
            // The table of newest versions goes to its whole size with the
            // arena, and for the same reason: grown by doubling it would
            // move, and allocate, while the store is warm. A slot for every
            // record the arena will hold at the size the records so far have
            // had, since each may be a user key of its own.
            //
            // Unlike the arena's, the table's pages are written as soon as
            // it is made, and an allocator that refuses it ends the process.
            // So a table past `SLOTS_AT_ONCE` is left to double, as the
            // budget of gigabytes that asks for one is rare.
            if self.filed {
                let records = whole / (self.arena.len() / self.count.max(1)).max(1);
                let slots = slots_for(records);
                if slots > self.slots.len() && slots <= SLOTS_AT_ONCE {
                    self.refile(slots);
                }
            }
        }
    }

    /// How large the arena gets before the store writes this memtable out.
    ///
    /// Larger than the budget, because the budget counts keys and values and
    /// the arena holds each record's header and links as well — seventeen
    /// bytes and four per level, about twenty-two on average. Reserved at the
    /// budget alone, the arena of a 64 MiB store holding 36-byte keys and
    /// 128-byte values filled its 64 MiB at 58 MiB of keys and values, short
    /// of where the store wrote it out, and doubled to 128 MiB for the last
    /// few megabytes: a 64 MiB copy every memtable, and the largest thing the
    /// store held (`bench/`).
    ///
    /// So the bookkeeping is counted at the rate the records so far have
    /// paid it, which a megabyte of them measures well, on top of the budget
    /// plus an eighth ([`FLUSH_RESERVE`]): a store writes a memtable out by
    /// the time it holds its budget, and the batch that crosses that line
    /// goes in whole (§5). Pages are resident only once written, so the part
    /// of this a memtable never reaches costs address space and nothing else.
    ///
    /// Never more than [`ARENA_LIMIT`], which is all an arena holds: a budget
    /// of a few gigabytes comes to more once the bookkeeping is counted.
    fn whole(&self) -> usize {
        let budget = self.budget as u128;
        let allowed = budget + budget / FLUSH_RESERVE as u128;
        let whole = allowed * self.arena.len() as u128 / self.given.max(1) as u128;
        whole.min(ARENA_LIMIT as u128) as usize
    }

    /// How many entries it holds.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// How many bytes the arena holds.
    ///
    /// Keys and values only: this is what the memtable's size budget counts,
    /// and it is exact rather than estimated. Replacing a value leaves the old
    /// bytes behind and they stay counted, which is the truth about the arena.
    ///
    /// Range deletions are counted too, from where they are actually held.
    pub fn bytes(&self) -> usize {
        self.given
            + self
                .ranges
                .iter()
                .map(|t| t.start.len() + t.end.len())
                .sum::<usize>()
    }

    /// Whether a batch [`arena_bound`] puts at `bound` can still be applied.
    pub(crate) fn fits(&self, bound: usize) -> bool {
        self.reserved.saturating_add(bound) <= ARENA_LIMIT
    }

    /// Counts `bound` as taken, once [`Memtable::fits`] has said it can be.
    pub(crate) fn reserve(&mut self, bound: usize) {
        self.reserved += bound;
    }

    /// What [`Memtable::reserve`] has counted.
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> usize {
        self.reserved
    }

    /// Refuses `more` bytes that would take the arena past [`ARENA_LIMIT`],
    /// before any of them is appended.
    ///
    /// Only a replay comes here: a write and a batch weigh their records
    /// before they reach a memtable, and refuse them as the caller's mistake.
    /// A replay's are the database's, which holds more than roble replays
    /// into one memtable, so it is `Unsupported`.
    fn check_room(&self, more: usize) -> Result<()> {
        if self.arena.len().saturating_add(more) > ARENA_LIMIT {
            return Err(Error::Unsupported(format!(
                "a record of {more} bytes at offset {} of a memtable, past the {ARENA_LIMIT} \
                 its offsets reach",
                self.arena.len()
            )));
        }
        Ok(())
    }

    /// The `u32` at `at` in the arena.
    fn u32_at(&self, at: usize) -> u32 {
        u32::from_le_bytes(self.arena[at..at + 4].try_into().expect("4 bytes"))
    }

    fn set_u32_at(&mut self, at: usize, to: u32) {
        self.arena[at..at + 4].copy_from_slice(&to.to_le_bytes());
    }

    /// Node `i`'s height.
    fn height_of(&self, i: u32) -> usize {
        self.arena[i as usize + HEIGHT] as usize
    }

    /// The key of node `i`, which follows its links.
    fn key(&self, i: u32) -> &[u8] {
        let at = i as usize;
        let from = at + LINKS + 4 * self.height_of(i);
        &self.arena[from..from + self.u32_at(at + KEY_LEN) as usize]
    }

    /// The value of node `i`.
    fn value(&self, i: u32) -> &[u8] {
        let at = i as usize;
        let from = self.u32_at(at + VALUE_AT) as usize;
        &self.arena[from..from + self.u32_at(at + VALUE_LEN) as usize]
    }

    /// Node `i`'s forward link at `level`, or the head's when `i` is `NIL`.
    fn link(&self, i: u32, level: usize) -> u32 {
        if i == NIL {
            return self.head[level];
        }
        debug_assert!(level < self.height_of(i));
        self.u32_at(i as usize + LINKS + 4 * level)
    }

    fn set_link(&mut self, i: u32, level: usize, to: u32) {
        if i == NIL {
            self.head[level] = to;
            return;
        }
        debug_assert!(level < self.height_of(i));
        self.set_u32_at(i as usize + LINKS + 4 * level, to);
    }

    /// The node before `i` at level zero, `NIL` meaning the head.
    fn back(&self, i: u32) -> u32 {
        self.u32_at(i as usize + BACK)
    }

    /// A height for a new node: one, with a one-in-four chance of each step up.
    fn random_height(&mut self) -> usize {
        // xorshift64*, so the shape is a function of the seed alone.
        let mut h = 1;
        while h < MAX_HEIGHT {
            self.rng ^= self.rng >> 12;
            self.rng ^= self.rng << 25;
            self.rng ^= self.rng >> 27;
            let r = self.rng.wrapping_mul(0x2545_F491_4F6C_DD1D);
            if !r.is_multiple_of(BRANCHING) {
                break;
            }
            h += 1;
        }
        h
    }

    /// The last node before `key` at each level, `NIL` meaning the head.
    fn predecessors(&self, key: &[u8]) -> [u32; MAX_HEIGHT] {
        let mut prev = [NIL; MAX_HEIGHT];
        let mut at = NIL;
        for level in (0..self.height).rev() {
            loop {
                let next = self.link(at, level);
                if next == NIL || order(self.key(next), key) != Ordering::Less {
                    break;
                }
                at = next;
            }
            prev[level] = at;
        }
        prev
    }

    /// The user key of node `i`: its key without the trailer.
    fn user_key(&self, i: u32) -> &[u8] {
        let key = self.key(i);
        &key[..key.len() - TRAILER_LEN]
    }

    /// The slot `user` is filed in and the node there, the newest version of
    /// it, or the empty slot it would take and `NIL`. `hash` is the key's
    /// ([`hash_of`]), and the table must hold a slot.
    ///
    /// A key's first slot comes from its hash and it takes the first empty
    /// one from there on, so a search ends at the key or at an empty slot.
    /// One is always empty: the table grows before it is three quarters full
    /// ([`Memtable::file`]). The hash kept in a slot settles nearly every
    /// slot that holds another key without a look at the arena.
    fn slot_of(&self, hash: u32, user: &[u8]) -> (usize, u32) {
        let mut at = first_slot(hash, self.slots.len());
        loop {
            let slot = self.slots[at];
            if slot == 0 {
                return (at, NIL);
            }
            if (slot >> 32) as u32 == hash {
                let node = slot as u32 - 1;
                if self.user_key(node) == user {
                    return (at, node);
                }
            }
            at += 1;
            if at == self.slots.len() {
                at = 0;
            }
        }
    }

    /// Files `node` as the newest version of `user`, unless the version
    /// already filed is newer.
    ///
    /// A store numbers its writes in order, so the node being added is the
    /// newest and takes the slot. `insert` takes sequence numbers in any
    /// order all the same, and an older version added later leaves the slot
    /// to the newer one.
    fn file(&mut self, hash: u32, user: &[u8], node: u32) {
        // Under three quarters full, counting this one.
        if (self.slots_used + 1) * 4 > self.slots.len() * 3 {
            self.refile((self.slots.len() * 2).max(16));
        }
        let (at, filed) = self.slot_of(hash, user);
        if filed == NIL {
            self.slots_used += 1;
        } else if trailer_of(self.key(filed)) > trailer_of(self.key(node)) {
            return;
        }
        self.slots[at] = u64::from(hash) << 32 | u64::from(node + 1);
    }

    /// Moves every filed key to a table of `len` slots.
    ///
    /// By the hashes the slots hold, so no key is read back from the arena.
    fn refile(&mut self, len: usize) {
        let old = std::mem::replace(&mut self.slots, vec![0; len]);
        for slot in old.into_iter().filter(|&slot| slot != 0) {
            let mut at = first_slot((slot >> 32) as u32, len);
            while self.slots[at] != 0 {
                at += 1;
                if at == len {
                    at = 0;
                }
            }
            self.slots[at] = slot;
        }
    }

    /// Adds an entry, replacing the value if the key is already there.
    ///
    /// Replacing rather than keeping both is a choice: Pebble gives every
    /// write its own sequence number, so two entries never share an internal
    /// key, and a structure that allowed duplicates would have a state its
    /// users cannot reach and its tests cannot describe.
    ///
    /// **A key past every other is placed without a search of the list.** It
    /// goes after the last node of each level, which the memtable keeps, and
    /// the list comes out as a search would have built it: same nodes, same
    /// heights, same links. Keys written in order land there, as the
    /// entries of a log do.
    pub fn insert(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if key.len() < TRAILER_LEN {
            return Err(Error::from(roble_format::Error::Truncated {
                what: "internal key",
                need: TRAILER_LEN,
                have: key.len(),
            }));
        }

        let last = self.tail[0];
        let prev = if last == NIL || order(self.key(last), key) == Ordering::Less {
            // Above the tallest node a level has no last node, and `tail`
            // says `NIL` there: the head, as `predecessors` says.
            self.tail
        } else {
            self.predecessors(key)
        };
        // Already there? Replace its value, appending the new bytes.
        let next = self.link(prev[0], 0);
        if next != NIL && order(self.key(next), key) == Ordering::Equal {
            self.check_room(value.len())?;
            self.make_room(value.len());
            let value_at = self.arena.len() as u32;
            self.arena.extend_from_slice(value);
            self.given += value.len();
            self.set_u32_at(next as usize + VALUE_AT, value_at);
            self.set_u32_at(next as usize + VALUE_LEN, value.len() as u32);
            return Ok(());
        }

        let height = self.random_height();
        let len = LINKS + 4 * height + key.len() + value.len();
        // Before the arena is grown for it: a refusal reserves and copies
        // nothing, which at four gigabytes is not a small thing to have done.
        self.check_room(len)?;
        self.make_room(len);
        let me = self.arena.len() as u32;
        let value_at = me as usize + LINKS + 4 * height + key.len();
        self.arena
            .extend_from_slice(&(key.len() as u32).to_le_bytes());
        self.arena
            .extend_from_slice(&(value_at as u32).to_le_bytes());
        self.arena
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.arena.extend_from_slice(&prev[0].to_le_bytes());
        self.arena.push(height as u8);
        for _ in 0..height {
            self.arena.extend_from_slice(&NIL.to_le_bytes());
        }
        self.arena.extend_from_slice(key);
        self.arena.extend_from_slice(value);
        debug_assert_eq!(self.arena.len(), value_at + value.len());
        self.count += 1;
        self.given += key.len() + value.len();

        // Above the old height, `predecessors` left its array untouched, and
        // it starts as `NIL` — the head. So a node taller than any so far
        // links straight from the head at those levels, and no special case
        // is needed to say so. (It had one for a while. Deleting it changed
        // no test, because it was doing nothing.)
        //
        // The two assignments are independent: `after` is read before either,
        // so their order is immaterial here. It would matter to a reader
        // running concurrently, which this store does not have — one thread
        // owns it (§4) — so nothing pins the order and nothing should.
        for (level, p) in prev.iter().enumerate().take(height) {
            let before = *p;
            let after = self.link(before, level);
            self.set_link(me, level, after);
            self.set_link(before, level, me);
            if after == NIL {
                self.tail[level] = me;
            }
        }
        // Its own back link went in with the record. The node after it at
        // level zero, if there is one, now comes after it instead.
        let after = self.link(me, 0);
        if after != NIL {
            self.set_u32_at(after as usize + BACK, me);
        }
        if height > self.height {
            self.height = height;
        }
        if self.filed {
            let user = &key[..key.len() - TRAILER_LEN];
            self.file(hash_of(user), user, me);
        }
        Ok(())
    }

    /// Its range deletions, sorted by start key.
    pub fn tombstones(&self) -> &[Tombstone] {
        &self.ranges
    }

    /// Adds a range deletion, unless it covers nothing.
    ///
    /// A range that ends where it starts, or before, is not an error.
    /// Pebble's `DeleteRange` takes one, and roble applies batches that came
    /// out of Pebble's own WAL — so refusing one would mean refusing a
    /// database Pebble wrote. It is dropped rather than stored, as Pebble
    /// drops it on reading (`keyspan.Fragmenter.Add`), since a tombstone
    /// covering nothing has nothing to say.
    pub(crate) fn add_range(&mut self, start: &[u8], end: &[u8], seq_num: u64) {
        if start >= end {
            return;
        }
        // The bounds are not copied into the arena: the tombstone owns them,
        // and appending them as well would store every tombstone twice for
        // the sake of a counter. `bytes` adds them up instead.
        let at = self.ranges.partition_point(|t| t.start.as_slice() < start);
        self.ranges.insert(
            at,
            Tombstone {
                start: start.to_vec(),
                end: end.to_vec(),
                seq_num,
            },
        );
    }

    /// Applies a batch representation, giving entry `i` sequence number
    /// `base + i`.
    ///
    /// That numbering is Pebble's: a batch is committed at one sequence
    /// number and its entries take the ones after it in order, which is what
    /// makes a later write in the same batch win over an earlier one for the
    /// same key.
    ///
    /// Point keys go to the skiplist and range deletions to the list beside
    /// it — never interleaved, since a reader that walks point keys must not
    /// meet a tombstone among them (§6).
    ///
    /// The batch's bound is reserved, whether or not it [fits](Memtable::fits).
    /// A write never sends one that does not: it makes room before the batch
    /// goes to the log (`Db::make_room`). A replay can, because it applies
    /// every log not yet flushed to one memtable. Refusing it there would
    /// refuse a store whose records fit the arena and only their worst case
    /// does not, so a replay is held to the arena's own limit instead
    /// (`Memtable::insert`), and the first write after it finds no room and
    /// writes the memtable out.
    pub fn apply(&mut self, repr: &[u8], base: u64) -> Result<u64> {
        let reader = roble_format::batch::Batch::read(repr)?;
        self.reserve(arena_bound(repr.len(), reader.remaining()));
        let mut seq = base;
        for entry in reader {
            let entry = entry?;
            match entry.kind {
                Kind::RangeDelete => {
                    let end = entry.value.ok_or_else(|| {
                        Error::Corrupt("a range deletion with no end key".to_string())
                    })?;
                    self.add_range(entry.key, end, seq);
                }
                kind => {
                    if !kind.is_accepted() || kind == Kind::Merge {
                        return Err(Error::Unsupported(format!(
                            "a batch entry of kind {}, which roble does not serve",
                            kind.name()
                        )));
                    }
                    let mut key = std::mem::take(&mut self.key);
                    key::encode_into(entry.key, seq, kind, &mut key);
                    let inserted = self.insert(&key, entry.value.unwrap_or(&[]));
                    self.key = key;
                    inserted?;
                }
            }
            seq += 1;
        }
        Ok(seq)
    }

    /// A cursor over the memtable, positioned nowhere.
    ///
    /// The cursor does not borrow the memtable: every operation is given it
    /// again. That is what lets a scan hold one beside an `Rc` to the
    /// memtable itself — the same reason the block cursor stopped borrowing
    /// its block (§4), and the same shape.
    pub fn cursor(&self) -> MemtableCursor {
        MemtableCursor {
            at: NIL,
            valid: false,
        }
    }

    /// The first node at or after `key`, or `NIL`.
    fn first_at_or_after(&self, key: &[u8]) -> u32 {
        let prev = self.predecessors(key);
        self.link(prev[0], 0)
    }
}

/// A position in a memtable.
///
/// Holds a position and nothing else; the memtable is passed to each call.
/// The caller is responsible for passing the same one — this is a cursor, not
/// a handle.
#[derive(Clone, Copy, Debug)]
pub struct MemtableCursor {
    at: u32,
    valid: bool,
}

impl MemtableCursor {
    /// Whether it is on an entry.
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// The encoded internal key it is on.
    ///
    /// # Panics
    /// If it is not on an entry.
    pub fn key<'a>(&self, table: &'a Memtable) -> &'a [u8] {
        assert!(self.valid, "key() on a cursor that is not on an entry");
        table.key(self.at)
    }

    /// Its value.
    ///
    /// # Panics
    /// If it is not on an entry.
    pub fn value<'a>(&self, table: &'a Memtable) -> &'a [u8] {
        assert!(self.valid, "value() on a cursor that is not on an entry");
        table.value(self.at)
    }

    fn place(&mut self, at: u32) {
        self.at = at;
        self.valid = at != NIL;
    }

    /// Positions on the first entry.
    pub fn first(&mut self, table: &Memtable) {
        self.place(table.link(NIL, 0));
    }

    /// Positions on the last entry.
    pub fn last(&mut self, table: &Memtable) {
        // Walk down from the top level, which is what the levels are for.
        //
        // Walking level zero alone would reach the same node, just by hopping
        // every entry instead of a few — a speed choice, not a correctness
        // one, and no test pins it. What a test would have to assert is how
        // many hops it took, which is a worse thing to write down than this
        // sentence.
        let mut at = NIL;
        for level in (0..table.height).rev() {
            loop {
                let next = table.link(at, level);
                if next == NIL {
                    break;
                }
                at = next;
            }
        }
        self.place(at);
    }

    /// Steps forward.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self, table: &Memtable) {
        if !self.valid {
            return;
        }
        self.place(table.link(self.at, 0));
    }

    /// Steps backward, by the node's back link: one hop, as a step forward is.
    pub fn prev(&mut self, table: &Memtable) {
        if !self.valid {
            return;
        }
        self.place(table.back(self.at));
    }

    /// Positions on the first entry at or after `target`.
    pub fn seek_ge(&mut self, table: &Memtable, target: &[u8]) -> Result<()> {
        check(target)?;
        self.place(table.first_at_or_after(target));
        Ok(())
    }

    /// Positions on the newest version of the user key `target` is the search
    /// key of, for a read of that key alone.
    ///
    /// Where the memtable files its newest versions ([`Memtable::filing`]) it
    /// is found by its hash, with no search of the list, and a key the
    /// memtable does not hold leaves the cursor on no entry. Otherwise this
    /// is [`MemtableCursor::seek_ge`], which leaves it on the next key. A
    /// caller has to tell the two apart by the key it finds either way.
    ///
    /// `hash` is the user key's ([`hash_of`]), worked out the first time a
    /// memtable needs it and kept by the caller for the next one it asks.
    pub(crate) fn seek_newest(
        &mut self,
        table: &Memtable,
        target: &[u8],
        hash: &mut Option<u32>,
    ) -> Result<()> {
        if table.slots.is_empty() {
            // Nothing filed: the list is searched, and a memtable that held
            // something to search for says so to the store.
            if !table.is_empty() {
                table.searched.set(true);
            }
            return self.seek_ge(table, target);
        }
        check(target)?;
        let user = &target[..target.len() - TRAILER_LEN];
        let hash = *hash.get_or_insert_with(|| hash_of(user));
        self.place(table.slot_of(hash, user).1);
        Ok(())
    }

    /// Positions on the last entry before `target`.
    pub fn seek_lt(&mut self, table: &Memtable, target: &[u8]) -> Result<()> {
        check(target)?;
        let prev = table.predecessors(target);
        self.place(prev[0]);
        Ok(())
    }
}

/// Refuses a seek target that is not an internal key, before any comparison
/// is made against it.
fn check(target: &[u8]) -> Result<()> {
    if target.len() < TRAILER_LEN {
        return Err(Error::from(roble_format::Error::Truncated {
            what: "internal key",
            need: TRAILER_LEN,
            have: target.len(),
        }));
    }
    // Decoding it is the same check the list's own keys got on the way in.
    key::split_encoded(target)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use roble_format::key::Kind;

    impl Memtable {
        /// Every node's height, in key order.
        fn heights(&self) -> Vec<u8> {
            let mut out = Vec::with_capacity(self.count);
            let mut at = self.link(NIL, 0);
            while at != NIL {
                out.push(self.height_of(at) as u8);
                at = self.link(at, 0);
            }
            out
        }
    }

    fn filled(seed: u64, n: u64) -> Memtable {
        let mut t = Memtable::new(seed);
        for i in 0..n {
            let k = key::encode(format!("key{i:05}").as_bytes(), i, Kind::Set);
            t.insert(&k, b"v").expect("insert");
        }
        t
    }

    #[test]
    fn the_list_is_actually_a_skiplist() {
        // Everything else here would pass just as well against a sorted linked
        // list — slower, and with the levels never exercised. So: the levels
        // have to exist, and the tall nodes have to be rare.
        let t = filled(1, 2000);
        assert!(
            t.height >= 4,
            "a two-thousand-entry list reached height {}, so the search is nearly linear",
            t.height
        );

        let mut at_height = [0usize; MAX_HEIGHT + 1];
        for h in t.heights() {
            at_height[h as usize] += 1;
        }
        assert!(
            at_height[1] > t.len() / 2,
            "most nodes should be height one, got {} of {}",
            at_height[1],
            t.len()
        );
        for (h, count) in at_height.iter().enumerate().take(5).skip(2) {
            assert!(*count > 0, "no nodes of height {h}");
        }
        // One in four, so each level should be roughly a quarter of the one
        // below. Loose bounds: this is checking the branching is not broken,
        // not that the generator is a good one.
        assert!(
            at_height[2] * 2 < at_height[1],
            "height two is {} against height one's {}",
            at_height[2],
            at_height[1]
        );
    }

    #[test]
    fn the_same_seed_builds_the_same_shape() {
        // §9: a seeded run replays. For a sorted structure the iteration order
        // is the same whatever the shape, so only the shape can show this.
        let a = filled(42, 500);
        let b = filled(42, 500);
        let heights_a = a.heights();
        let heights_b = b.heights();
        assert_eq!(heights_a, heights_b, "same seed, same shape");
        assert_eq!(a.height, b.height);

        let c = filled(43, 500);
        let heights_c = c.heights();
        assert_ne!(
            heights_a, heights_c,
            "a different seed should build a different shape"
        );
    }

    #[test]
    fn a_zero_seed_still_generates_heights() {
        // The generator is a xorshift, which is stuck at zero for ever.
        let t = filled(0, 500);
        assert!(t.height > 1, "a zero seed produced a flat list");
    }

    #[test]
    fn a_budgeted_arena_moves_once_on_its_way_past_the_budget() {
        // The bench's records, a 36-byte key and a 128-byte value, whose
        // header and links add about an eighth; and small ones, an 8-byte value
        // under a 16-byte key, where they add over half. The arena reserved
        // at the budget alone passed it at 3.6 MiB of keys and values in the
        // first and 2.5 MiB in the second, and doubled.
        let budget = 4 << 20;
        let past = budget + budget / (2 * FLUSH_RESERVE as usize);
        for (key_len, value_len) in [(36, 128), (16, 8)] {
            let mut t = Memtable::with_budget(1, budget);
            let value = vec![7u8; value_len];
            // Every move of an arena already past a megabyte, which is a copy
            // of all of it with the old and the new both held meanwhile.
            let mut moves = Vec::new();
            let mut i = 0u64;
            // To the budget and then partway into the batch that may cross
            // it, which is what a store puts in a memtable (§5).
            while t.bytes() < past {
                let user = format!("{i:0key_len$}");
                let before = t.arena.capacity();
                t.insert(&key::encode(user.as_bytes(), i, Kind::Set), &value)
                    .expect("insert");
                if t.arena.capacity() != before && before >= GROW_TO_BUDGET_PAST {
                    moves.push((before, t.arena.capacity()));
                }
                i += 1;
            }
            assert_eq!(
                moves.len(),
                1,
                "{key_len}+{value_len}: the arena moved {moves:?} past a megabyte, \
                 to hold {} for {} of keys and values",
                t.arena.len(),
                t.bytes()
            );
            // And it was not simply handed far more than it holds: what it
            // reserved is the budget and an eighth at the rate these records
            // pay for their bookkeeping.
            let rate = t.arena.len() as f64 / t.bytes() as f64;
            let allowed = (budget + budget / FLUSH_RESERVE as usize) as f64;
            let reserved = t.arena.capacity();
            assert!(
                reserved as f64 <= allowed * rate * 1.01,
                "{key_len}+{value_len}: reserved {reserved} for {} of arena",
                t.arena.len()
            );
        }
    }

    #[test]
    fn a_budget_no_memtable_reaches_is_none() {
        // An arena is full before any of these is reached, so none of them
        // says how large it will get. Grown to what they come to, it asked
        // the allocator for more than an arena holds, or for a size that had
        // overflowed.
        for budget in [
            ARENA_LIMIT,
            8 << 30,
            1 << 40,
            usize::MAX / 2,
            usize::MAX - 1,
            usize::MAX,
        ] {
            let mut t = Memtable::with_budget(1, budget);
            let mut none = Memtable::new(1);
            for i in 0..3000u64 {
                let k = key::encode(&i.to_be_bytes(), i, Kind::Set);
                t.insert(&k, &[7; 1000]).expect("insert");
                none.insert(&k, &[7; 1000]).expect("insert");
                assert_eq!(
                    t.arena.capacity(),
                    none.arena.capacity(),
                    "a budget of {budget}, {} records in",
                    i + 1
                );
            }
        }
    }

    #[test]
    fn a_budget_of_gigabytes_reserves_no_more_than_an_arena_holds() {
        // Small records, whose bookkeeping takes 3 GiB of keys and values
        // past 4 GiB of arena, and the largest budget that counts as one. Both
        // reserve all an arena holds, in pages nothing has written, and have
        // done it by two megabytes: up to one the arena grows by doubling.
        for (budget, value_len) in [(3 << 30, 8), (ARENA_LIMIT - 1, 1000)] {
            let mut t = Memtable::with_budget(1, budget);
            let value = vec![7u8; value_len];
            let mut i = 0u64;
            while t.arena.len() < 2 * GROW_TO_BUDGET_PAST {
                let k = key::encode(format!("{i:016}").as_bytes(), i, Kind::Set);
                t.insert(&k, &value).expect("insert");
                i += 1;
            }
            assert_eq!(t.arena.capacity(), ARENA_LIMIT, "a budget of {budget}");
        }
    }

    #[test]
    fn the_arena_counts_what_it_was_given() {
        let mut t = Memtable::new(1);
        let k = key::encode(b"key", 1, Kind::Set);
        t.insert(&k, b"value").expect("insert");
        assert_eq!(t.bytes(), k.len() + b"value".len());
    }

    /// A memtable seeded with 1 whose arena already holds `len` bytes, in
    /// pages nothing has written.
    ///
    /// `vec!` of zeros asks the allocator for zeroed memory, which it hands
    /// out as pages the kernel has not backed yet, so four gigabytes of this
    /// cost address space and not memory. A record written at the end
    /// touches a page or two. Room is left past `len` so that writing one
    /// never grows the arena, which would copy all of it.
    fn arena_of(len: usize) -> Memtable {
        let mut t = Memtable::new(1);
        t.arena = vec![0u8; len + 4096];
        t.arena.truncate(len);
        t
    }

    /// The value at `k`, read back through a cursor.
    fn read_back(t: &Memtable, k: &[u8]) -> Option<Vec<u8>> {
        let mut c = t.cursor();
        c.seek_ge(t, k).expect("seek");
        (c.is_valid() && c.key(t) == k).then(|| c.value(t).to_vec())
    }

    #[test]
    fn a_record_ending_at_the_last_offset_reads_back_and_one_byte_further_is_refused() {
        let k = key::encode(b"key", 1, Kind::Set);
        let len = LINKS + 4 * Memtable::new(1).random_height() + k.len() + b"value".len();

        // The last record a `u32` can place. Given offsets that wrapped, its
        // value read back as zeros from the start of the arena.
        {
            let mut t = arena_of(ARENA_LIMIT - len);
            t.insert(&k, b"value")
                .expect("a record ending at the limit");
            assert_eq!(read_back(&t, &k), Some(b"value".to_vec()));
        }
        // One byte further, refused with nothing appended.
        {
            let mut t = arena_of(ARENA_LIMIT - len + 1);
            let err = t.insert(&k, b"value").expect_err("one byte past the limit");
            assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
            assert_eq!(t.arena.len(), ARENA_LIMIT - len + 1, "nothing was appended");
            assert!(t.is_empty());
        }
        // A record starting at `NIL`, which the list read as no node and lost.
        {
            let mut t = arena_of(NIL as usize);
            assert!(t.insert(&k, b"value").is_err(), "a record at NIL");
            assert!(t.is_empty());
        }
    }

    #[test]
    fn a_value_replaced_past_the_last_offset_is_refused_and_the_old_one_stays() {
        let k = key::encode(b"key", 1, Kind::Set);
        let mut t = arena_of(ARENA_LIMIT - 1000);
        t.insert(&k, b"old").expect("insert");
        let before = t.arena.len();

        let err = t.insert(&k, &[b'v'; 1000]).expect_err("past the limit");
        assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
        assert_eq!(t.arena.len(), before, "nothing was appended");
        assert_eq!(read_back(&t, &k), Some(b"old".to_vec()));
    }

    /// A replay applies batches past the reservation, which is a worst case:
    /// their records may well fit the arena, and the store is one main opened.
    #[test]
    fn a_batch_past_the_reservation_is_still_applied_and_reserved() {
        let mut b = roble_format::batch::Batch::new();
        b.put(b"a", b"1").expect("put");
        b.put(b"b", b"2").expect("put");
        let bound = arena_bound(b.len(), b.count());

        let mut t = Memtable::new(1);
        t.reserve(ARENA_LIMIT - bound + 1);
        assert!(!t.fits(bound));
        assert_eq!(t.apply(b.as_bytes(), 10).expect("apply"), 12);
        assert_eq!(t.len(), 2);
        assert_eq!(t.reserved, ARENA_LIMIT + 1, "the batch's bound is reserved");
    }

    /// The bound is worth weighing a batch by only if it holds whatever
    /// heights the records draw: an arena longer than its reservation would
    /// let a batch that fits run past the last offset after all.
    #[test]
    fn the_arena_never_outgrows_what_its_batches_reserved() {
        let mut t = Memtable::new(1);
        let mut base = 1;
        for round in 0..50u32 {
            // Small entries, where the bookkeeping is most of the record and
            // a batch's header least of its bound.
            let mut b = roble_format::batch::Batch::new();
            for i in 0..100u32 {
                b.put(&(round * 100 + i).to_be_bytes(), b"v").expect("put");
            }
            base = t.apply(b.as_bytes(), base).expect("apply");
            assert!(
                t.arena.len() <= t.reserved,
                "after {} batches the arena is {} bytes against {} reserved",
                round + 1,
                t.arena.len(),
                t.reserved
            );
        }
    }

    impl Memtable {
        /// `insert` with every key placed by a search of the list, as all of
        /// them were before some were placed without one. What those are
        /// held to: it keeps neither the last nodes nor the newest versions.
        fn insert_searched(&mut self, key: &[u8], value: &[u8]) {
            let prev = self.predecessors(key);
            let next = self.link(prev[0], 0);
            if next != NIL && order(self.key(next), key) == Ordering::Equal {
                let value_at = self.arena.len() as u32;
                self.arena.extend_from_slice(value);
                self.given += value.len();
                self.set_u32_at(next as usize + VALUE_AT, value_at);
                self.set_u32_at(next as usize + VALUE_LEN, value.len() as u32);
                return;
            }
            let height = self.random_height();
            let me = self.arena.len() as u32;
            let value_at = me as usize + LINKS + 4 * height + key.len();
            self.arena
                .extend_from_slice(&(key.len() as u32).to_le_bytes());
            self.arena
                .extend_from_slice(&(value_at as u32).to_le_bytes());
            self.arena
                .extend_from_slice(&(value.len() as u32).to_le_bytes());
            self.arena.extend_from_slice(&prev[0].to_le_bytes());
            self.arena.push(height as u8);
            for _ in 0..height {
                self.arena.extend_from_slice(&NIL.to_le_bytes());
            }
            self.arena.extend_from_slice(key);
            self.arena.extend_from_slice(value);
            self.count += 1;
            self.given += key.len() + value.len();
            for (level, before) in prev.iter().enumerate().take(height) {
                let after = self.link(*before, level);
                self.set_link(me, level, after);
                self.set_link(*before, level, me);
            }
            let after = self.link(me, 0);
            if after != NIL {
                self.set_u32_at(after as usize + BACK, me);
            }
            self.height = self.height.max(height);
        }

        /// The last node of `level`, found by walking it.
        fn last_of(&self, level: usize) -> u32 {
            let mut at = NIL;
            loop {
                let next = self.link(at, level);
                if next == NIL {
                    return at;
                }
                at = next;
            }
        }
    }

    /// Writes of every kind `insert` and the table of newest versions tell
    /// apart, as encoded keys and values: a log whose every key is past all
    /// others, hot keys overwritten at rising sequence numbers, keys
    /// anywhere, an older version of a hot key after newer ones, and a key
    /// written before, again.
    fn writes(seed: u64, n: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut rng = seed | 1;
        let mut draw = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(n);
        // Above every sequence number an older version is given.
        let mut seq = 1 << 20;
        let mut log = 0u64;
        for _ in 0..n {
            let r = draw();
            let hot = format!("hot/{:03}", (r >> 8) % 200);
            seq += 1;
            let (user, seq) = match r % 10 {
                0..=2 => {
                    log += 1;
                    (format!("zlog/{log:012}"), seq)
                }
                3..=5 => (hot, seq),
                6..=7 => (format!("key/{:08}", (r >> 8) % 1_000_000), seq),
                8 => (hot, (r >> 20) % (1 << 20)),
                _ => {
                    if let Some((again, _)) = out.get((r >> 8) as usize % out.len().max(1)) {
                        let again = again.clone();
                        out.push((again, vec![r as u8; 9]));
                    }
                    continue;
                }
            };
            let kind = if r % 17 == 0 { Kind::Delete } else { Kind::Set };
            let value = vec![(r >> 40) as u8; ((r >> 48) % 300) as usize];
            out.push((key::encode(user.as_bytes(), seq, kind), value));
        }
        out
    }

    #[test]
    fn a_key_placed_without_a_search_builds_the_list_a_search_builds() {
        // Same nodes, same heights and same links, down to the byte: the
        // arena holds every record with its links, and the head the rest.
        // And what is kept beside the list is right: the last node of each
        // level, and the newest version of each user key.
        for seed in [1, 2, 3] {
            let mut fast = Memtable::with_budget(seed, 4 << 20).filing(true);
            let mut slow = Memtable::new(seed);
            // The newest version of each user key, as a trailer.
            let mut newest = std::collections::BTreeMap::<Vec<u8>, u64>::new();
            let writes = writes(seed, 30_000);
            for (i, (key, value)) in writes.iter().enumerate() {
                fast.insert(key, value).expect("insert");
                slow.insert_searched(key, value);
                let user = key[..key.len() - TRAILER_LEN].to_vec();
                let trailer = newest.entry(user).or_default();
                *trailer = (*trailer).max(trailer_of(key));
                if (i + 1) % 5_000 != 0 {
                    continue;
                }

                assert!(fast.arena == slow.arena, "seed {seed}: the arenas differ");
                assert_eq!(fast.head, slow.head, "seed {seed}");
                assert_eq!(fast.height, slow.height, "seed {seed}");
                assert_eq!(fast.rng, slow.rng, "seed {seed}: heights drawn");
                assert_eq!((fast.count, fast.given), (slow.count, slow.given));
                for (level, last) in fast.tail.iter().enumerate() {
                    assert_eq!(
                        *last,
                        slow.last_of(level),
                        "seed {seed}: the last node of level {level}"
                    );
                }

                assert_eq!(fast.slots_used, newest.len(), "seed {seed}");
                for (user, trailer) in &newest {
                    let mut found = fast.cursor();
                    found
                        .seek_newest(&fast, &key::search_key(user), &mut None)
                        .expect("seek");
                    let mut searched = slow.cursor();
                    searched
                        .seek_ge(&slow, &key::search_key(user))
                        .expect("seek");
                    assert_eq!(found.key(&fast), searched.key(&slow));
                    assert_eq!(found.value(&fast), searched.value(&slow));
                    assert_eq!(trailer_of(found.key(&fast)), *trailer);
                    assert_eq!(fast.user_key(found.at), user.as_slice());
                }
                for absent in 0..1_000u32 {
                    let mut found = fast.cursor();
                    let target = key::search_key(format!("key/absent{absent}").as_bytes());
                    found.seek_newest(&fast, &target, &mut None).expect("seek");
                    assert!(!found.is_valid(), "a key it does not hold");
                }
            }
            // The stream did reach every way a key is placed.
            assert!(newest.len() > 5_000 && fast.count > newest.len() + 5_000);
            assert!(fast.arena.len() > 2 * GROW_TO_BUDGET_PAST);
        }
    }

    #[test]
    fn a_memtable_files_nothing_until_told_to_and_says_when_a_read_searched_it() {
        // A store's memtable starts as a batch's index stays: nothing filed,
        // so a write pays nothing for reads that may never come.
        let mut t = Memtable::with_budget(1, 4 << 20);
        let target = key::search_key(b"key");
        let mut c = t.cursor();
        c.seek_newest(&t, &target, &mut None).expect("seek");
        assert!(!t.files_next(), "a read of a memtable holding nothing");

        t.insert(&key::encode(b"key", 1, Kind::Set), b"v")
            .expect("insert");
        assert!(t.slots.is_empty() && !t.files_next());
        c.seek_newest(&t, &target, &mut None).expect("seek");
        assert_eq!(c.key(&t), key::encode(b"key", 1, Kind::Set));
        assert!(t.files_next(), "a read that had to search the list");

        // The one a store makes next, which files from its first key on.
        let mut next = Memtable::with_budget(2, 4 << 20).filing(t.files_next());
        next.insert(&key::encode(b"key", 2, Kind::Set), b"w")
            .expect("insert");
        assert_eq!(next.slots_used, 1);
        assert!(next.files_next(), "and so does the one after it");
    }

    #[test]
    fn a_batchs_index_files_no_key_and_seeks_as_it_did() {
        let mut t = Memtable::new(1);
        for i in 0..100u64 {
            let k = key::encode(format!("key{i:03}").as_bytes(), i, Kind::Set);
            t.insert(&k, b"v").expect("insert");
        }
        assert!(t.slots.is_empty());
        let mut hash = None;
        let mut c = t.cursor();
        c.seek_newest(&t, &key::search_key(b"key050"), &mut hash)
            .expect("seek");
        assert_eq!(c.key(&t), key::encode(b"key050", 50, Kind::Set));
        // A key it does not hold: the next one, as `seek_ge` leaves it.
        c.seek_newest(&t, &key::search_key(b"key0500"), &mut hash)
            .expect("seek");
        assert_eq!(c.key(&t), key::encode(b"key051", 51, Kind::Set));
        assert_eq!(hash, None, "no hash was worked out for it");
    }

    #[test]
    fn the_table_of_newest_versions_goes_to_its_whole_size_with_the_arena() {
        // In the write that takes the arena to its budget, and never again:
        // a table that doubled its way there would allocate while the store
        // is warm, and a write into a warm store allocates nothing
        // (`tests/allocations.rs`).
        let budget = 4 << 20;
        let past = budget + budget / (2 * FLUSH_RESERVE as usize);
        for (key_len, value_len) in [(36, 128), (16, 8)] {
            let mut t = Memtable::with_budget(1, budget).filing(true);
            let value = vec![7u8; value_len];
            // Whether the table moved in the write the arena moved in, and
            // how many times after that one.
            let mut with_the_arena = None;
            let mut later = 0;
            let mut i = 0u64;
            while t.bytes() < past {
                let user = format!("{i:0key_len$}");
                let (capacity, slots) = (t.arena.capacity(), t.slots.len());
                t.insert(&key::encode(user.as_bytes(), i, Kind::Set), &value)
                    .expect("insert");
                let moved = t.slots.len() != slots;
                if t.arena.capacity() != capacity && capacity >= GROW_TO_BUDGET_PAST {
                    with_the_arena = Some(moved);
                } else {
                    later += usize::from(moved && with_the_arena.is_some());
                }
                i += 1;
            }
            let (keys, slots) = (t.slots_used, t.slots.len());
            assert_eq!(with_the_arena, Some(true), "{key_len}+{value_len}");
            assert_eq!(later, 0, "{key_len}+{value_len}: moved again");
            assert!(keys * 4 <= slots * 3, "{keys} keys in {slots} slots");
            // And not handed far more than its keys ask for.
            assert!(slots < 2 * keys, "{slots} slots for {keys} keys");
        }
    }

    #[test]
    fn a_table_of_newest_versions_too_large_to_take_at_once_doubles() {
        // A budget of gigabytes of small records. The arena reserves all it
        // holds, in pages nothing has written; a table for that many records
        // would be written as it was made, so it is left to grow with them.
        let mut t = Memtable::with_budget(1, 3 << 30).filing(true);
        let mut i = 0u64;
        while t.arena.len() < 2 * GROW_TO_BUDGET_PAST {
            let k = key::encode(format!("{i:016}").as_bytes(), i, Kind::Set);
            t.insert(&k, &[7; 8]).expect("insert");
            i += 1;
        }
        assert_eq!(t.arena.capacity(), ARENA_LIMIT);
        let (keys, slots) = (t.slots_used, t.slots.len());
        assert!(slots < 4 * keys, "{slots} slots for {keys} keys");
    }

    #[test]
    fn keys_that_differ_by_little_hash_apart() {
        // The keys of one shard share all but their last bytes, and a table
        // looks a key up from its hash's high bits: a hash that left those
        // alike would put a run of keys in one stretch of slots.
        let mut hashes = std::collections::BTreeSet::new();
        let mut filled = vec![0u32; 1024];
        let n = 100_000u32;
        for i in 0..n {
            let user = format!("/shard-0000/bucket-{:02}/key-{i:010}", i % 64);
            let hash = hash_of(user.as_bytes());
            hashes.insert(hash);
            let slot = first_slot(hash, filled.len());
            filled[slot] += 1;
        }
        assert!(hashes.len() as u32 > n - 10, "{} hashes", hashes.len());
        let (least, most) = (
            *filled.iter().min().expect("slots"),
            *filled.iter().max().expect("slots"),
        );
        // About 98 to a slot; these bounds are five deviations either side.
        assert!(least > 48 && most < 148, "{least} to {most} keys a slot");
    }
}
