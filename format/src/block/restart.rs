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

//! Seeking inside a block, forwards and backwards (DESIGN.md §7).
//!
//! A block's entries are prefix-compressed against the entry before them, so
//! the bytes at a given offset cannot be read on their own: a key is only
//! meaningful as the tail of a chain. The restart array is what makes the
//! block searchable anyway. Every `restart_interval`-th entry stores its key
//! whole, and the array holds those entries' offsets in order, so a binary
//! search over the array lands in the right interval and a short forward scan
//! finishes the job.
//!
//! Three things in here are easy to get wrong, and each is wrong in a way that
//! returns an answer rather than an error:
//!
//! - **A restart entry's key must be stored whole.** The binary search decodes
//!   restart entries without a previous key to chain from, so a non-zero
//!   shared length there is refused rather than read as an empty prefix, which
//!   would silently truncate the key it compares against.
//! - **Stepping backwards is a rescan, not a reverse decode.** There is no way
//!   to walk entries backwards, so [`Cursor::prev`] finds the restart point
//!   before the current entry and scans forward to the entry that ends where
//!   the current one begins. It keeps every entry that scan decodes, so the
//!   rescan happens once per restart interval rather than once per step
//!   (`Behind`), and a reverse scan decodes each entry about twice where a
//!   forward one decodes it once.
//! - **The search is for the *last* restart at or before the target**, not the
//!   first one after it. Landing one interval late skips entries that belong to
//!   the answer, and a scan that starts too early is merely slower.
//!
//! A block held for more than one seek can be searched through a [`Summary`]
//! of its restart keys, which the search reads instead of the keys
//! themselves.

use std::ops::Range;

use crate::TableFormat;
use crate::block::{Block, Entry, Value, decode_value};
use crate::error::{Error, Result};
use crate::key::{self, InternalKey};
use crate::varint;

/// One entry's layout within a block's entry region.
struct Raw {
    /// How many bytes it shares with the previous key.
    shared: usize,
    /// Where its fresh key bytes are.
    fresh: Range<usize>,
    /// Where its value is.
    value: Range<usize>,
    /// Where the next entry begins.
    end: usize,
}

/// Decodes the entry header at `pos`, without assembling its key.
///
/// Always inlined, so that the loop that rescans an interval
/// ([`Behind::keep_at`]) makes no call per entry: called there, half of the
/// decode's samples were its prologue and epilogue.
#[inline(always)]
fn decode_entry(entries: &[u8], pos: usize) -> Result<Raw> {
    let src = &entries[pos..];
    let (shared, n1) = varint::uvarint32(src)?;
    let (unshared, n2) = varint::uvarint32(&src[n1..])?;
    let (value_len, n3) = varint::uvarint32(&src[n1 + n2..])?;
    let header = n1 + n2 + n3;
    let shared = shared as usize;
    let unshared = unshared as usize;
    let value_len = value_len as usize;

    let need = header
        .checked_add(unshared)
        .and_then(|n| n.checked_add(value_len))
        .ok_or_else(|| Error::Corrupt("block entry lengths overflow".to_string()))?;
    if need > src.len() {
        return Error::truncated("block entry", need, src.len());
    }
    let key_at = pos + header;
    let value_at = key_at + unshared;
    Ok(Raw {
        shared,
        fresh: key_at..value_at,
        value: value_at..value_at + value_len,
        end: pos + need,
    })
}

/// The parts of a block a cursor works over.
struct Parts<'a> {
    entries: &'a [u8],
    restarts: &'a [u8],
    num_restarts: usize,
}

#[inline]
fn parts_of<'a>(block: &Block<'a>) -> Parts<'a> {
    let (entries, restarts, num_restarts) = block.parts();
    Parts {
        entries,
        restarts,
        num_restarts,
    }
}

impl<'a> Parts<'a> {
    /// The offset of restart point `i`, with the stolen high bit masked off.
    fn restart_offset(&self, i: usize) -> Result<usize> {
        // Untested, with a reason rather than a test (§12). Every caller
        // derives `i` from `num_restarts` — the binary searches bound
        // themselves by it and `last` takes the final one — so an index past
        // the end is a bug in this file rather than bytes off a disk. It
        // stays because the array is indexed without bounds checks below it,
        // and a wrong index there would read the entries as offsets.
        if i >= self.num_restarts {
            return Error::corrupt(format!(
                "restart {i} of a block with {} restarts",
                self.num_restarts
            ));
        }
        let at = i * 4;
        let raw = u32::from_le_bytes(self.restarts[at..at + 4].try_into().expect("4 bytes"));
        // The high bit is `setHasSameKeyPrefix`, not part of the offset.
        let offset = (raw & !super::SET_HAS_SAME_KEY_PREFIX_MASK) as usize;
        if offset > self.entries.len() {
            return Error::corrupt(format!(
                "restart {i} points to {offset}, past the {} bytes of entries",
                self.entries.len()
            ));
        }
        Ok(offset)
    }

    /// The whole key stored at restart point `i`.
    ///
    /// Refuses a restart entry that claims a shared prefix: there is no
    /// previous key to take one from, and reading it as empty would compare a
    /// truncated key during the binary search.
    fn restart_key(&self, i: usize) -> Result<&'a [u8]> {
        let pos = self.restart_offset(i)?;
        let raw = decode_entry(self.entries, pos)?;
        if raw.shared != 0 {
            return Error::corrupt(format!(
                "restart {i} shares {} bytes with a previous key, but a restart entry \
                 stores its key whole",
                raw.shared
            ));
        }
        Ok(&self.entries[raw.fresh])
    }

    /// The user key of the key stored at restart point `i`.
    fn restart_user_key(&self, i: usize) -> Result<&'a [u8]> {
        Ok(key::split_encoded(self.restart_key(i)?)?.0)
    }
}

/// A block's restart keys, cut down to what the search for a restart point
/// needs, so that a seek reads none of them.
///
/// **What a seek in a block waits on is memory, not comparisons.** In a block
/// the CPU has not cached, every restart key the binary search reads is a
/// cache miss, and each waits for the comparison before it to say which key
/// is next, so they come one after another. On the benchmark's 16 KiB blocks
/// that was about four misses in a row, interval included. A summary is one
/// small allocation, and the search reads it instead, which took a seek in a
/// block the CPU had not cached from 0.74 to 0.47 µs, and one in a block it
/// held from 0.12 to 0.10 µs.
///
/// For each restart key it keeps the eight bytes of the key's user key that
/// follow the prefix every restart key's user key shares, as a big-endian
/// integer, and it keeps that prefix once. A target with the same prefix is
/// cut down the same way, and then a smaller integer is a smaller user key,
/// and so a smaller key whatever the trailers say. A user key that ends inside
/// the eight bytes is padded with zeros, which keeps that true: it is a prefix
/// of any longer key that agrees with it so far, and sorts first, as its
/// zeros do. Equal integers say nothing, and the search compares those
/// restart keys whole — so a block whose restart keys differ only further on,
/// or hold one user key at many sequence numbers, is searched by its keys as
/// it would be without a summary.
///
/// Made once by whatever holds a block for many seeks, and handed to
/// [`Cursor::seek_ge_summarized`] and [`Cursor::seek_lt_summarized`] beside
/// the block. A seek without one searches the restart keys.
///
/// It goes beside the block rather than inside [`Block`]: a `Block` is made
/// on every step of a scan and held across the engine's awaits, and one grown
/// by a field to carry this ran a full scan over a store in cache at 0.89x of
/// its rate, where no scan step reads it. Beside it, the same scan ran at
/// 0.97x, and a second copy of the build before it at 0.98x.
#[derive(Debug)]
#[doc(hidden)]
pub struct Summary {
    /// Each restart's eight bytes, big-endian, then the shared prefix.
    bytes: Box<[u8]>,
    /// How many restarts it has eight bytes for: every one, or none for a
    /// block with no entries, which no seek searches.
    restarts: usize,
    /// The length of the block it was made from, which a seek given both
    /// checks.
    block_len: usize,
}

impl Summary {
    /// Summarizes `block`'s restart keys.
    ///
    /// Reads every restart entry, so it refuses one that does not store its
    /// key whole, or whose key is too short to be an internal key, as a seek
    /// does — but whichever it is, where a seek refuses only the ones its
    /// search compares.
    pub fn new(block: &Block<'_>) -> Result<Summary> {
        let parts = parts_of(block);
        let block_len = block.data.len();
        if parts.entries.is_empty() {
            return Ok(Summary {
                bytes: Box::default(),
                restarts: 0,
                block_len,
            });
        }
        let first = parts.restart_user_key(0)?;
        let mut shared = first.len();
        for i in 1..parts.num_restarts {
            let user = parts.restart_user_key(i)?;
            shared = first[..shared]
                .iter()
                .zip(user)
                .take_while(|(a, b)| a == b)
                .count();
        }
        let mut bytes = Vec::with_capacity(8 * parts.num_restarts + shared);
        for i in 0..parts.num_restarts {
            let word = abbreviate(parts.restart_user_key(i)?, shared);
            bytes.extend_from_slice(&word.to_be_bytes());
        }
        bytes.extend_from_slice(&first[..shared]);
        Ok(Summary {
            bytes: bytes.into_boxed_slice(),
            restarts: parts.num_restarts,
            block_len,
        })
    }

    /// Itself, once it is known to be `block`'s.
    ///
    /// # Panics
    /// If it was made from a block of another length. That is a caller
    /// pairing one block with another's summary, which would answer seeks
    /// wrongly rather than fail.
    fn of(&self, block: &Block<'_>) -> &Self {
        assert_eq!(
            self.block_len,
            block.data.len(),
            "a summary made from another block"
        );
        self
    }

    /// Where the last restart before `target`, a user key, can be.
    fn narrow(&self, target: &[u8]) -> Narrowed {
        let (words, prefix) = self.bytes.split_at(8 * self.restarts);
        if !target.starts_with(prefix) {
            // The target's user key leaves the prefix, or stops inside it,
            // so it is before every restart key or past every one.
            return Narrowed::Decided(if target < prefix {
                None
            } else {
                self.restarts.checked_sub(1)
            });
        }
        let t = abbreviate(target, prefix.len());
        let (words, _) = words.as_chunks::<8>();
        let below = words.partition_point(|w| u64::from_be_bytes(*w) < t);
        let tied = words[below..].partition_point(|w| u64::from_be_bytes(*w) == t);
        Narrowed::Within(below..below + tied)
    }
}

/// The eight bytes of `user` from `at` on, zero-padded, as a big-endian
/// integer: comparing two of these compares those bytes (see [`Summary`]).
fn abbreviate(user: &[u8], at: usize) -> u64 {
    let rest = user.get(at..).unwrap_or_default();
    let take = rest.len().min(8);
    let mut word = [0u8; 8];
    word[..take].copy_from_slice(&rest[..take]);
    u64::from_be_bytes(word)
}

/// What a summary says about where the last restart before a target is.
#[derive(Debug, PartialEq, Eq)]
enum Narrowed {
    /// That one, or none: the target's user key left the restart keys'
    /// shared prefix, so their order against it is known without them.
    Decided(Option<usize>),
    /// Somewhere among these restarts, the ones whose eight bytes tie with
    /// the target's: every restart before them is before the target and
    /// every one after them past it.
    Within(Range<usize>),
}

/// The last restart point whose key is before `target` — at or before it,
/// unless `strict` — or `None` when the first one's is not.
///
/// Searches the summary's eight bytes if there is one and the restart keys
/// otherwise, and compares restart keys only where the summary ties.
fn last_restart(
    parts: &Parts<'_>,
    summary: Option<&Summary>,
    target: &[u8],
    strict: bool,
) -> Result<Option<usize>> {
    let (mut lo, mut hi) = match summary {
        Some(summary) => match summary.narrow(key::split_encoded(target)?.0) {
            Narrowed::Decided(last) => return Ok(last),
            Narrowed::Within(range) => (range.start, range.end),
        },
        None => (0, parts.num_restarts),
    };
    // Every restart before `lo` is before the target, and none from `hi` on.
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let order = key::compare(parts.restart_key(mid)?, target)?;
        if order.is_lt() || (order.is_eq() && !strict) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo.checked_sub(1))
}

/// A position within a block, able to seek and to step either way.
///
/// **The cursor does not borrow the block.** It holds a position and the key
/// assembled at it, and every operation is given the block to work over. That
/// is what lets something else own the block's bytes — the block cache owns
/// them (§8), and an iterator that outlives a single call holds an `Rc` to
/// them and a cursor beside it. A cursor that borrowed the block could not sit
/// in the same struct as the bytes it borrows.
///
/// The caller is responsible for passing the same block each time. Passing a
/// different one resumes at an offset that means nothing in it, which the
/// entry decoder will usually refuse and may not: this is a cursor, not a
/// handle, and it is private to the iterator that owns it.
///
/// Keys are left as raw bytes; [`DataCursor`] is the wrapper that decodes
/// internal keys and the Pebblev3+ value prefix. Keeping the two apart is what
/// stops an index block's separator — which may be a `SET` key — from having a
/// byte stripped off the handle beside it.
#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Cursor {
    /// Where the current entry starts, and where it ends.
    pos: usize,
    end: usize,
    /// The assembled key of the current entry.
    key: Vec<u8>,
    value: Range<usize>,
    valid: bool,
    /// The entries from the current one's restart point up to the one
    /// before it, while the cursor got there by scanning back.
    ///
    /// Boxed, and only once the cursor first scans back: every level of a
    /// merge holds two cursors, and one that only ever goes forward has no
    /// use for it.
    behind: Option<Box<Behind>>,
    /// How many times it has rescanned an interval, for the tests that pin
    /// how seldom that is.
    #[cfg(test)]
    rescans: usize,
}

/// The entries of one restart interval, decoded on the way to the current
/// one, so that stepping back through them decodes nothing.
///
/// A step back has to rescan from the restart point before the current
/// entry, because prefix compression only runs forwards. Done on every step,
/// that rescan decoded half an interval of entries on average to move by one,
/// and it was two thirds of a reverse scan over a store in cache: 4.4 million
/// keys a second where the forward scan did 10.8. The rescan already decodes
/// every entry between the restart point and the one it is looking for, so
/// keeping them makes each further step back within the interval a copy of a
/// key it has already assembled, which took the same scan to 10.0 million,
/// past RocksDB's 7.2 on the same machine. Pebble's `blockIter` keeps the
/// same thing (`cached`, `cachedBuf`), and RocksDB's `DataBlockIter` its
/// `prev_entries_`.
///
/// A stack of the entries before the cursor's, the one just before it on
/// top: a step back pops that one and puts the cursor on it. The entry the
/// cursor is on is not kept. Pebble's `Prev` does not cache the entry its
/// rescan returns either.
///
/// **The rescan writes each key once.** It decodes straight into this: an
/// entry's key is the shared prefix of the kept key before it, already in
/// `keys`, followed by the entry's fresh bytes. The entry it stops on is
/// kept the same way, then popped onto the cursor.
///
/// It answers a step back only while its top ends where the cursor's entry
/// starts. A step forward leaves it alone: it stays in the same block, so the
/// next step back finds the top somewhere other than just behind the cursor
/// and rescans, and a forward scan pays nothing for any of this. Moving to
/// another block is different, because an offset there can equal the one
/// the top ends at and start another entry, so `first` and a seek empty it
/// and `last` fills it afresh.
#[derive(Clone, Debug, Default)]
struct Behind {
    entries: Vec<Kept>,
    /// Each kept entry's whole key, end to end; an entry's runs from its
    /// `key_at` to the next one's, or to the end for the top.
    keys: Vec<u8>,
}

/// One entry a rescan decoded.
#[derive(Clone, Debug)]
struct Kept {
    pos: usize,
    end: usize,
    value: Range<usize>,
    key_at: usize,
}

impl Behind {
    fn clear(&mut self) {
        self.entries.clear();
        self.keys.clear();
    }

    /// Decodes the entry at `pos` and keeps it on top, and returns where its
    /// key starts in `keys` and where the entry ends.
    ///
    /// Its key is assembled from the kept key below it, or stands alone when
    /// nothing is kept yet, as at the restart point a rescan starts from.
    /// Refuses an entry that shares more bytes than that key has, which with
    /// nothing kept is any at all: what the two refusals in
    /// [`Cursor::place`] refuse.
    ///
    /// Always inlined, decode and all, so that a rescan is one loop with no
    /// call in it but the two copies.
    #[inline(always)]
    fn keep_at(&mut self, entries: &[u8], pos: usize) -> Result<(usize, usize)> {
        let raw = decode_entry(entries, pos)?;
        let below = self.entries.last().map_or(0, |e| e.key_at);
        let at = self.keys.len();
        if raw.shared > at - below {
            return Error::corrupt(format!(
                "entry at {pos} shares {} bytes with the {} bytes of key before it",
                raw.shared,
                at - below
            ));
        }
        self.keys.extend_from_within(below..below + raw.shared);
        self.keys.extend_from_slice(&entries[raw.fresh]);
        self.entries.push(Kept {
            pos,
            end: raw.end,
            value: raw.value,
            key_at: at,
        });
        Ok((at, raw.end))
    }
}

impl Cursor {
    /// A cursor positioned nowhere.
    pub fn new() -> Self {
        Cursor::default()
    }

    /// Whether the cursor is on an entry.
    #[inline]
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// The current entry's key, assembled.
    ///
    /// # Panics
    /// If the cursor is not on an entry; check [`Cursor::is_valid`] first.
    #[inline]
    pub fn key(&self) -> &[u8] {
        assert!(self.valid, "key() on a cursor that is not on an entry");
        &self.key
    }

    /// The current entry's value, as stored, borrowed from `block`.
    ///
    /// # Panics
    /// If the cursor is not on an entry.
    #[inline]
    pub fn value<'b>(&self, block: &Block<'b>) -> &'b [u8] {
        assert!(self.valid, "value() on a cursor that is not on an entry");
        let (entries, _, _) = block.parts();
        &entries[self.value.clone()]
    }

    /// The same, from `data`, the bytes the block was made from, with no
    /// [`Block`] made over them.
    ///
    /// A block's entries start at its first byte, so the range the cursor
    /// holds for the value is a range of those bytes as they are, and the
    /// restart array a [`Block`] finds at their end is no part of reading
    /// it. The range was checked against the entries when the cursor was
    /// placed, so it falls inside them.
    ///
    /// # Panics
    /// If the cursor is not on an entry, or `data` is too short to be the
    /// block's bytes.
    #[inline]
    pub fn value_in<'b>(&self, data: &'b [u8]) -> &'b [u8] {
        assert!(self.valid, "value() on a cursor that is not on an entry");
        &data[self.value.clone()]
    }

    /// Places the cursor on the entry at `pos`, chaining from the key already
    /// held when `keep_key` is set and starting fresh otherwise.
    #[inline]
    fn place(&mut self, parts: &Parts<'_>, pos: usize, keep_key: bool) -> Result<()> {
        let raw = decode_entry(parts.entries, pos)?;
        if !keep_key {
            // A fresh placement needs no previous key, and `truncate(0)`
            // below empties what is held — so there is nothing to clear here,
            // only something to refuse.
            if raw.shared != 0 {
                return Error::corrupt(format!(
                    "entry at {pos} shares {} bytes with no previous key",
                    raw.shared
                ));
            }
        } else if raw.shared > self.key.len() {
            return Error::corrupt(format!(
                "block entry shares {} bytes with a {}-byte previous key",
                raw.shared,
                self.key.len()
            ));
        }
        self.key.truncate(raw.shared);
        self.key.extend_from_slice(&parts.entries[raw.fresh]);
        self.pos = pos;
        self.end = raw.end;
        self.value = raw.value;
        self.valid = true;
        Ok(())
    }

    /// Empties what is kept behind, for a move that may be into another block.
    fn forget(&mut self) {
        if let Some(behind) = &mut self.behind {
            behind.clear();
        }
    }

    /// Puts the cursor on no entry, as a new one is, keeping the buffers it
    /// has grown: for a caller that wants it positioned nowhere and has no
    /// block to position it in, or no use for one.
    pub fn invalidate(&mut self) {
        self.forget();
        self.valid = false;
    }

    /// Positions on the first entry.
    pub fn first(&mut self, block: &Block<'_>) -> Result<()> {
        self.forget();
        let parts = parts_of(block);
        if parts.entries.is_empty() {
            self.valid = false;
            return Ok(());
        }
        self.place(&parts, 0, false)
    }

    /// Positions on the last entry.
    pub fn last(&mut self, block: &Block<'_>) -> Result<()> {
        let parts = parts_of(block);
        if parts.entries.is_empty() {
            self.valid = false;
            return Ok(());
        }
        // From the final restart point, which is the cheapest place to start,
        // and forward to the end — keeping what it passes, since a cursor
        // sent to the last entry is usually about to step back from it.
        self.scan_back(
            &parts,
            parts.restart_offset(parts.num_restarts - 1)?,
            parts.entries.len(),
        )
    }

    /// Decodes forward from the restart entry at `from` until an entry ends
    /// at or past `until`, and stays on that one, keeping each before it.
    fn scan_back(&mut self, parts: &Parts<'_>, from: usize, until: usize) -> Result<()> {
        #[cfg(test)]
        {
            self.rescans += 1;
        }
        let behind = self.behind.get_or_insert_default();
        behind.clear();
        let (_, mut end) = behind.keep_at(parts.entries, from)?;
        while end < until {
            (_, end) = behind.keep_at(parts.entries, end)?;
        }
        self.take_top();
        Ok(())
    }

    /// Puts the cursor on the kept entry on top, which it stops keeping.
    ///
    /// # Panics
    /// If nothing is kept.
    fn take_top(&mut self) {
        let behind = self.behind.as_deref_mut().expect("kept entries");
        let to = behind.entries.pop().expect("a kept entry");
        self.key.clear();
        self.key.extend_from_slice(&behind.keys[to.key_at..]);
        behind.keys.truncate(to.key_at);
        self.pos = to.pos;
        self.end = to.end;
        self.value = to.value;
        self.valid = true;
    }

    /// Steps to the next entry, becoming invalid at the end of the block.
    #[allow(clippy::should_implement_trait)]
    #[inline]
    pub fn next(&mut self, block: &Block<'_>) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        let parts = parts_of(block);
        if self.end >= parts.entries.len() {
            self.valid = false;
            return Ok(());
        }
        let pos = self.end;
        self.place(&parts, pos, true)
    }

    /// Steps back onto the entry kept under the current one, when a rescan
    /// kept one there ([`Behind`]), and says whether it did.
    ///
    /// The part of [`Cursor::prev`] that reads nothing of the block, since
    /// the rescan kept all it needs. It is apart, and inlined, so that a
    /// caller stepping back through an interval already rescanned builds no
    /// [`Block`] and makes no call for each entry. Such a caller tries this
    /// first, and calls `prev` with the block only when it says no.
    #[inline]
    pub fn prev_kept(&mut self) -> bool {
        if !self.valid {
            return false;
        }
        let Some(behind) = self.behind.as_deref_mut() else {
            return false;
        };
        let Some(to) = behind.entries.pop_if(|top| top.end == self.pos) else {
            return false;
        };
        self.key.clear();
        self.key.extend_from_slice(&behind.keys[to.key_at..]);
        behind.keys.truncate(to.key_at);
        self.pos = to.pos;
        self.end = to.end;
        self.value = to.value;
        true
    }

    /// Steps to the previous entry, becoming invalid before the first.
    ///
    /// Within an interval a rescan has decoded, the previous entry is the one
    /// kept under this one ([`Cursor::prev_kept`]). Otherwise this rescans
    /// from the restart point before the current entry, because prefix
    /// compression only runs forwards, and keeps what it decodes for the
    /// steps after.
    pub fn prev(&mut self, block: &Block<'_>) -> Result<()> {
        if !self.valid || self.prev_kept() {
            return Ok(());
        }
        let target = self.pos;
        if target == 0 {
            self.valid = false;
            return Ok(());
        }
        let parts = parts_of(block);

        // The last restart point that starts strictly before the current
        // entry. Offsets ascend, so this is a binary search.
        let mut found = None;
        let (mut lo, mut hi) = (0usize, parts.num_restarts);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if parts.restart_offset(mid)? < target {
                found = Some(mid);
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let Some(restart) = found else {
            // Nothing starts before the current entry, so it is the first.
            self.valid = false;
            return Ok(());
        };

        self.scan_back(&parts, parts.restart_offset(restart)?, target)?;
        // Untested, with a reason (§12). Overshooting means a restart
        // offset that does not fall on an entry boundary, and the scan from
        // it decodes whatever is at that offset as an entry — which the
        // checks in `keep_at` and `decode_entry` refuse first, for any bytes
        // that could be built to reach here. It stays as the one that would
        // catch a misalignment those two happened to accept, since the
        // alternative is a cursor quietly on the wrong entry.
        if self.end != target {
            return Error::corrupt(format!(
                "scanning back from restart {restart} overshot: an entry ends at {}, not {target}",
                self.end
            ));
        }
        Ok(())
    }

    /// Positions on the first entry whose key is greater than or equal to
    /// `target`, which is an encoded internal key.
    ///
    /// Becomes invalid when every key in the block is smaller.
    pub fn seek_ge(&mut self, block: &Block<'_>, target: &[u8]) -> Result<()> {
        self.seek_ge_by(block, None, target)
    }

    /// The same, searching `summary` rather than the restart keys.
    ///
    /// # Panics
    /// If `summary` was made from another block (see [`Summary`]).
    pub fn seek_ge_summarized(
        &mut self,
        block: &Block<'_>,
        summary: &Summary,
        target: &[u8],
    ) -> Result<()> {
        self.seek_ge_by(block, Some(summary.of(block)), target)
    }

    fn seek_ge_by(
        &mut self,
        block: &Block<'_>,
        summary: Option<&Summary>,
        target: &[u8],
    ) -> Result<()> {
        self.forget();
        let parts = parts_of(block);
        if parts.entries.is_empty() {
            self.valid = false;
            return Ok(());
        }

        // The last restart whose key is at or before the target. Starting one
        // interval early only costs a few comparisons; starting one late skips
        // entries that belong to the answer.
        //
        // When even the first restart's key is past the target this settles on
        // 0, which is also the right place to start: the answer is then the
        // block's very first entry.
        //
        // At or before, rather than strictly before, is therefore a speed
        // choice, not a correctness one, and no test pins it: strictly, a
        // restart whose key equals the target starts the scan one interval
        // earlier and the forward scan below still arrives at the same entry.
        // The direction that would be wrong is starting late, and that is
        // pinned.
        let lo = last_restart(&parts, summary, target, false)?.unwrap_or(0);

        self.place(&parts, parts.restart_offset(lo)?, false)?;
        while key::compare(&self.key, target)?.is_lt() {
            self.next(block)?;
            if !self.valid {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Positions on the last entry whose key is strictly less than `target`.
    ///
    /// Becomes invalid when every key in the block is at or past it.
    ///
    /// **One pass over the interval the answer is in.** This was a `seek_ge`
    /// and a step back, which decoded that interval twice: forward to the
    /// first entry at or past the target, then again from its restart point,
    /// because prefix compression only runs forwards. Now the forward pass
    /// keeps what it decodes, as the rescan did, and steps back onto the last
    /// entry it kept, which took 7 to 9% off the CPU of a `floor` in cache.
    /// The cursor and what it keeps end the same as the two calls left them,
    /// so a step either way after it is unchanged.
    pub fn seek_lt(&mut self, block: &Block<'_>, target: &[u8]) -> Result<()> {
        self.seek_lt_by(block, None, target)
    }

    /// The same, searching `summary` rather than the restart keys.
    ///
    /// # Panics
    /// If `summary` was made from another block (see [`Summary`]).
    pub fn seek_lt_summarized(
        &mut self,
        block: &Block<'_>,
        summary: &Summary,
        target: &[u8],
    ) -> Result<()> {
        self.seek_lt_by(block, Some(summary.of(block)), target)
    }

    fn seek_lt_by(
        &mut self,
        block: &Block<'_>,
        summary: Option<&Summary>,
        target: &[u8],
    ) -> Result<()> {
        let parts = parts_of(block);
        // The last restart whose key is strictly before the target. Unlike in
        // `seek_ge`, strictly is correctness here: a restart whose key equals
        // the target has nothing before it in its interval, and the answer is
        // the last entry of the interval before. It is the restart a step
        // back from the first entry at or past the target would rescan from.
        let lo = if parts.entries.is_empty() {
            None
        } else {
            last_restart(&parts, summary, target, true)?
        };
        let Some(lo) = lo else {
            // No entry at all, or even the first is at or past the target.
            self.forget();
            self.valid = false;
            return Ok(());
        };

        #[cfg(test)]
        {
            self.rescans += 1;
        }
        let behind = self.behind.get_or_insert_default();
        behind.clear();
        let (_, mut end) = behind.keep_at(parts.entries, parts.restart_offset(lo)?)?;
        while end < parts.entries.len() {
            let at;
            (at, end) = behind.keep_at(parts.entries, end)?;
            if !key::compare(&behind.keys[at..], target)?.is_lt() {
                // One past the answer, which is the entry kept under it.
                behind.entries.pop();
                behind.keys.truncate(at);
                break;
            }
        }
        // The answer is on top: the entry before the first at or past the
        // target, or the block's last when every entry from the restart on
        // is before it, kept as `last` keeps it.
        self.take_top();
        Ok(())
    }
}

/// A [`Cursor`] over a **data** block, decoding internal keys and the
/// Pebblev3+ value prefix.
#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct DataCursor {
    inner: Cursor,
    format: TableFormat,
}

impl DataCursor {
    /// A data cursor positioned nowhere.
    ///
    /// `format` decides whether a `SET` value carries a prefix byte, so the
    /// wrong one shifts every value by a byte.
    pub fn new(format: TableFormat) -> Self {
        DataCursor {
            inner: Cursor::new(),
            format,
        }
    }

    /// Whether the cursor is on an entry.
    #[inline]
    pub fn is_valid(&self) -> bool {
        self.inner.is_valid()
    }

    /// Puts the cursor on no entry, keeping its buffers
    /// ([`Cursor::invalidate`]).
    pub fn invalidate(&mut self) {
        self.inner.invalidate();
    }

    /// Decodes values as a table of `format` holds them from here on,
    /// keeping its buffers: for a cursor taken from a table of one format to
    /// read blocks of another. The entry it is on, if any, is still the old
    /// block's, so this is for a cursor about to be positioned afresh or put
    /// on no entry.
    pub fn set_format(&mut self, format: TableFormat) {
        self.format = format;
    }

    /// The current entry's encoded internal key.
    #[inline]
    pub fn raw_key(&self) -> &[u8] {
        self.inner.key()
    }

    /// The current entry, with its key and value decoded.
    #[inline]
    pub fn entry<'b>(&self, block: &Block<'b>) -> Result<Entry<'b, '_>> {
        let key = InternalKey::decode(self.inner.key())?;
        let value = decode_value(self.format, key, self.inner.value(block))?;
        Ok(Entry { key, value })
    }

    /// The current entry's value, out of `data`, the bytes the block was made
    /// from, for a caller that has decoded the entry's key already, as `key`.
    ///
    /// What [`DataCursor::entry`] gives of the value, less the two things a
    /// caller stepping through a block has done by then: decoding the key,
    /// which it compared to get here, and making the [`Block`], whose restart
    /// array reading a value does not need ([`Cursor::value_in`]).
    ///
    /// # Panics
    /// If the cursor is not on an entry, or `data` is too short to be the
    /// block's bytes.
    #[inline]
    pub fn value_in<'b>(&self, data: &'b [u8], key: InternalKey<'_>) -> Result<Value<'b>> {
        debug_assert_eq!(
            InternalKey::decode(self.inner.key()).ok(),
            Some(key),
            "the key of the entry the cursor is on"
        );
        decode_value(self.format, key, self.inner.value_in(data))
    }

    /// Positions on the first entry.
    pub fn first(&mut self, block: &Block<'_>) -> Result<()> {
        self.inner.first(block)
    }

    /// Positions on the last entry.
    pub fn last(&mut self, block: &Block<'_>) -> Result<()> {
        self.inner.last(block)
    }

    /// Steps forward.
    #[allow(clippy::should_implement_trait)]
    #[inline]
    pub fn next(&mut self, block: &Block<'_>) -> Result<()> {
        self.inner.next(block)
    }

    /// Steps backward.
    #[inline]
    pub fn prev(&mut self, block: &Block<'_>) -> Result<()> {
        self.inner.prev(block)
    }

    /// Steps backward onto a kept entry, without the block, if it can
    /// ([`Cursor::prev_kept`]).
    #[inline]
    pub fn prev_kept(&mut self) -> bool {
        self.inner.prev_kept()
    }

    /// Positions on the first entry at or after `target`.
    pub fn seek_ge(&mut self, block: &Block<'_>, target: &[u8]) -> Result<()> {
        self.inner.seek_ge(block, target)
    }

    /// The same, searching `summary` rather than the restart keys.
    pub fn seek_ge_summarized(
        &mut self,
        block: &Block<'_>,
        summary: &Summary,
        target: &[u8],
    ) -> Result<()> {
        self.inner.seek_ge_summarized(block, summary, target)
    }

    /// Positions on the last entry before `target`.
    pub fn seek_lt(&mut self, block: &Block<'_>, target: &[u8]) -> Result<()> {
        self.inner.seek_lt(block, target)
    }

    /// The same, searching `summary` rather than the restart keys.
    pub fn seek_lt_summarized(
        &mut self,
        block: &Block<'_>,
        summary: &Summary,
        target: &[u8],
    ) -> Result<()> {
        self.inner.seek_lt_summarized(block, summary, target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockBuilder;
    use crate::key::Kind;

    /// Builds a block from `keys`, each key given a value derived from it.
    ///
    /// `same_key_prefix` is passed through so that a block with the
    /// `setHasSameKeyPrefix` high bit set on its restart offsets can be built:
    /// reading those offsets without masking the bit gives an offset tens of
    /// millions of bytes past the block, and the only way to notice is to have
    /// such a block to read.
    fn build(keys: &[Vec<u8>], restart_interval: usize, same_key_prefix: bool) -> Vec<u8> {
        let mut b = BlockBuilder::new(restart_interval);
        for key in keys {
            let value = format!("v:{}", key.len());
            b.add(key, value.as_bytes(), usize::MAX, None, same_key_prefix);
        }
        b.finish().to_vec()
    }

    /// Internal keys for `users`, all at the same sequence number.
    fn internal(users: &[&[u8]]) -> Vec<Vec<u8>> {
        users
            .iter()
            .map(|u| crate::key::encode(u, 7, Kind::Set))
            .collect()
    }

    /// Every entry in the block, read forwards with the cursor.
    fn forwards(block: &Block<'_>) -> Vec<Vec<u8>> {
        let mut c = Cursor::new();
        c.first(block).expect("first");
        let mut out = Vec::new();
        while c.is_valid() {
            out.push(c.key().to_vec());
            c.next(block).expect("next");
        }
        out
    }

    /// A seek either way, through `summary` when there is one.
    fn seek(
        c: &mut Cursor,
        block: &Block<'_>,
        summary: Option<&Summary>,
        target: &[u8],
        ge: bool,
    ) -> Result<()> {
        match (summary, ge) {
            (None, true) => c.seek_ge(block, target),
            (None, false) => c.seek_lt(block, target),
            (Some(summary), true) => c.seek_ge_summarized(block, summary, target),
            (Some(summary), false) => c.seek_lt_summarized(block, summary, target),
        }
    }

    /// Every entry in the block, read backwards with the cursor.
    fn backwards(block: &Block<'_>) -> Vec<Vec<u8>> {
        let mut c = Cursor::new();
        c.last(block).expect("last");
        let mut out = Vec::new();
        while c.is_valid() {
            out.push(c.key().to_vec());
            c.prev(block).expect("prev");
        }
        out
    }

    #[test]
    fn a_cursor_walks_a_block_the_same_both_ways() {
        let users: &[&[u8]] = &[
            b"a", b"ab", b"abc", b"b", b"bb", b"c", b"cc", b"ccc", b"d", b"e",
        ];
        let keys = internal(users);
        for interval in [1usize, 2, 3, 4, 16] {
            for same_prefix in [false, true] {
                let bytes = build(&keys, interval, same_prefix);
                let block = Block::new(&bytes).expect("block");
                assert_eq!(
                    forwards(&block),
                    keys,
                    "forward, interval {interval}, same_prefix {same_prefix}"
                );
                let mut reversed = keys.clone();
                reversed.reverse();
                assert_eq!(
                    backwards(&block),
                    reversed,
                    "reverse, interval {interval}, same_prefix {same_prefix}"
                );
            }
        }
    }

    #[test]
    fn seek_agrees_with_a_brute_force_search() {
        // The oracle is the key list itself: with the ordering settled in
        // key.rs, the answer to a seek is a one-line scan of a sorted slice,
        // so the cursor is checked against that rather than against itself.
        let users: &[&[u8]] = &[b"b", b"bb", b"bbb", b"d", b"dd", b"f", b"ff", b"h"];
        let keys = internal(users);

        // Probes before, between, on and after every key, plus keys sharing a
        // prefix, which is where prefix compression is most likely to confuse
        // a comparison.
        let mut probes: Vec<Vec<u8>> = Vec::new();
        for u in [
            b"".as_slice(),
            b"a",
            b"b",
            b"ba",
            b"bb",
            b"bba",
            b"bbb",
            b"bbbb",
            b"c",
            b"d",
            b"dd",
            b"e",
            b"f",
            b"ff",
            b"g",
            b"h",
            b"hh",
            b"z",
        ] {
            probes.push(crate::key::search_key(u));
            probes.push(crate::key::encode(u, 7, Kind::Set));
            probes.push(crate::key::encode(u, 0, Kind::Set));
        }

        for (interval, summarized) in [1usize, 2, 3, 16]
            .into_iter()
            .flat_map(|i| [(i, false), (i, true)])
        {
            let bytes = build(&keys, interval, false);
            let block = Block::new(&bytes).expect("block");
            let made = Summary::new(&block).expect("summary");
            let summary = summarized.then_some(&made);

            for probe in &probes {
                let want_ge = keys
                    .iter()
                    .position(|k| crate::key::compare(k, probe).expect("compare").is_ge());
                let mut c = Cursor::new();
                seek(&mut c, &block, summary, probe, true).expect("seek_ge");
                match want_ge {
                    Some(i) => {
                        assert!(c.is_valid(), "seek_ge should land, interval {interval}");
                        assert_eq!(c.key(), &keys[i][..], "seek_ge, interval {interval}");
                    }
                    None => assert!(
                        !c.is_valid(),
                        "seek_ge past the end should not land, interval {interval}"
                    ),
                }

                let want_lt = keys
                    .iter()
                    .rposition(|k| crate::key::compare(k, probe).expect("compare").is_lt());
                let mut c = Cursor::new();
                seek(&mut c, &block, summary, probe, false).expect("seek_lt");
                match want_lt {
                    Some(i) => {
                        assert!(c.is_valid(), "seek_lt should land, interval {interval}");
                        assert_eq!(c.key(), &keys[i][..], "seek_lt, interval {interval}");
                    }
                    None => assert!(
                        !c.is_valid(),
                        "seek_lt before the start should not land, interval {interval}"
                    ),
                }
            }
        }
    }

    #[test]
    fn a_seek_can_be_stepped_away_from_in_either_direction() {
        // A seek that leaves the cursor unable to walk on is the bug reverse
        // iteration actually has: the position looks right and the step after
        // it is wrong.
        let users: &[&[u8]] = &[b"a", b"c", b"e", b"g", b"i", b"k", b"m"];
        let keys = internal(users);
        for interval in [1usize, 2, 3] {
            let bytes = build(&keys, interval, false);
            let block = Block::new(&bytes).expect("block");

            for (i, key) in keys.iter().enumerate() {
                let mut c = Cursor::new();
                c.seek_ge(&block, key).expect("seek_ge");
                assert_eq!(c.key(), &key[..]);

                c.next(&block).expect("next");
                if i + 1 < keys.len() {
                    assert_eq!(c.key(), &keys[i + 1][..], "forward from {i}");
                    c.prev(&block).expect("prev");
                    assert_eq!(c.key(), &key[..], "back again to {i}");
                } else {
                    assert!(!c.is_valid(), "past the last entry");
                }

                let mut c = Cursor::new();
                c.seek_ge(&block, key).expect("seek_ge");
                c.prev(&block).expect("prev");
                if i > 0 {
                    assert_eq!(c.key(), &keys[i - 1][..], "backward from {i}");
                } else {
                    assert!(!c.is_valid(), "before the first entry");
                }
            }
        }
    }

    #[test]
    fn a_seek_lt_leaves_the_cursor_where_a_seek_ge_and_a_step_back_would() {
        // `seek_lt` was those two calls, and decodes once what they decoded
        // twice. What it must not change is where that leaves the cursor: on
        // the same entry, keeping the same entries behind it, so that a walk
        // either way from there goes where the two calls' walk went. Checked
        // on a fresh cursor and on one that was last in another block laid
        // out alike, whose kept entries sit at the same offsets.
        fn by_steps(c: &mut Cursor, block: &Block<'_>, target: &[u8]) {
            c.seek_ge(block, target).expect("seek_ge");
            if c.is_valid() {
                c.prev(block).expect("prev");
            } else {
                c.last(block).expect("last");
            }
        }
        fn at(c: &Cursor, block: &Block<'_>) -> Option<(Vec<u8>, Vec<u8>)> {
            c.is_valid()
                .then(|| (c.key().to_vec(), c.value(block).to_vec()))
        }

        for n in [1usize, 2, 23] {
            let keys = numbered(n);
            let others = named("j", n);
            let mut probes = vec![crate::key::search_key(b"a"), crate::key::search_key(b"z")];
            for i in 0..=n {
                let user = format!("k{i:02}");
                probes.push(crate::key::search_key(user.as_bytes()));
                probes.push(crate::key::encode(user.as_bytes(), 0, Kind::Set));
                probes.push(crate::key::encode(user.as_bytes(), 7, Kind::Set));
            }
            for interval in [1usize, 2, 3, 4, 16] {
                for same_prefix in [false, true] {
                    let block_of = |keys: &[Vec<u8>]| {
                        let mut b = BlockBuilder::new(interval);
                        for (i, k) in keys.iter().enumerate() {
                            b.add(k, format!("v{i}").as_bytes(), usize::MAX, None, same_prefix);
                        }
                        b.finish().to_vec()
                    };
                    let (bytes, other_bytes) = (block_of(&keys), block_of(&others));
                    let block = Block::new(&bytes).expect("block");
                    let other = Block::new(&other_bytes).expect("block");
                    let summary = Summary::new(&block).expect("summary");
                    for (p, probe) in probes.iter().enumerate() {
                        for (reused, summarized) in [(false, false), (true, false), (false, true)] {
                            let what = format!(
                                "{n} keys, interval {interval}, same prefix {same_prefix}, \
                                 probe {p}, reused {reused}, summarized {summarized}"
                            );
                            let mut want = Cursor::new();
                            by_steps(&mut want, &block, probe);
                            let mut got = Cursor::new();
                            if reused {
                                got.last(&other).expect("last");
                            }
                            let rescans = got.rescans;
                            seek(
                                &mut got,
                                &block,
                                summarized.then_some(&summary),
                                probe,
                                false,
                            )
                            .expect("seek_lt");
                            assert_eq!(at(&got, &block), at(&want, &block), "{what}");
                            assert_eq!(kept(&got), kept(&want), "kept, {what}");
                            assert_eq!(got.rescans - rescans, want.rescans, "rescans, {what}");
                            for (step, m) in "ppnpppnnnnpppnnnnnnnn".chars().enumerate() {
                                if m == 'p' {
                                    want.prev(&block).expect("prev");
                                    got.prev(&block).expect("prev");
                                } else {
                                    want.next(&block).expect("next");
                                    got.next(&block).expect("next");
                                }
                                assert_eq!(
                                    at(&got, &block),
                                    at(&want, &block),
                                    "step {step}, {what}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// How many entries the cursor keeps behind it, its own not among them.
    fn kept(c: &Cursor) -> usize {
        c.behind.as_ref().map_or(0, |b| b.entries.len())
    }

    /// `n` internal keys, `k00`, `k01` and so on, in order.
    fn numbered(n: usize) -> Vec<Vec<u8>> {
        named("k", n)
    }

    /// `n` internal keys, `{prefix}00` and on.
    fn named(prefix: &str, n: usize) -> Vec<Vec<u8>> {
        let users: Vec<Vec<u8>> = (0..n)
            .map(|i| format!("{prefix}{i:02}").into_bytes())
            .collect();
        let refs: Vec<&[u8]> = users.iter().map(|u| u.as_slice()).collect();
        internal(&refs)
    }

    #[test]
    fn stepping_back_rescans_once_an_interval() {
        // What brings a reverse scan near a forward one: the rescan a step
        // back needs happens once per restart interval, and each step after
        // it within the interval takes an entry the rescan kept.
        let keys = numbered(20);
        let bytes = build(&keys, 4, false);
        let block = Block::new(&bytes).expect("block");
        let mut c = Cursor::new();

        // `last` scans the final interval, 16 to 19, and keeps the three
        // before the entry it stops on, so the three steps back to its
        // restart entry rescan nothing.
        c.last(&block).expect("last");
        assert_eq!(c.key(), &keys[19][..]);
        assert_eq!((c.rescans, kept(&c)), (1, 3));
        for i in (16..19).rev() {
            c.prev(&block).expect("prev");
            assert_eq!(c.key(), &keys[i][..]);
            assert_eq!((c.rescans, kept(&c)), (1, i - 16), "at {i}");
        }
        // Nothing is kept behind a restart entry, so the next step back
        // rescans the interval before: 12 to 15.
        c.prev(&block).expect("prev");
        assert_eq!(c.key(), &keys[15][..]);
        assert_eq!((c.rescans, kept(&c)), (2, 3));

        // A step forward costs nothing and leaves them, no longer just
        // behind the cursor, so the step back after it rescans.
        c.next(&block).expect("next");
        assert_eq!(c.key(), &keys[16][..]);
        assert_eq!(c.rescans, 2);
        c.prev(&block).expect("prev");
        assert_eq!(c.key(), &keys[15][..]);
        assert_eq!((c.rescans, kept(&c)), (3, 3));
    }

    #[test]
    fn a_cursor_stepped_off_the_end_steps_back_onto_nothing_it_kept() {
        // `last` keeps the entries before the last one, the top of them
        // ending where the last starts, and a step forward off the end leaves
        // the cursor there, on no entry. Taking a kept entry then would move
        // a cursor that is on none: `prev_kept` says no, and `prev` leaves it
        // where it is, as it does any cursor that ran off an end.
        let keys = numbered(6);
        let bytes = build(&keys, 4, false);
        let block = Block::new(&bytes).expect("block");
        let mut c = Cursor::new();
        c.last(&block).expect("last");
        c.next(&block).expect("next");
        assert!(!c.is_valid(), "off the end");
        assert!(!c.prev_kept(), "nothing to step back onto");
        assert_eq!(kept(&c), 1, "what `last` kept, untouched");
        c.prev(&block).expect("prev");
        assert!(!c.is_valid(), "still off the end");
    }

    /// Keys shaped like the benchmark's, `/shard-0000/bucket-NN/key-N…`,
    /// which share most of their bytes with the key before them, and by how
    /// much changes from entry to entry. Every fifth user key also has an
    /// older version, which shares the whole user key and, when sharing is
    /// not capped there, part of the trailer. Each has a value of its own.
    fn long_shared(n: u64) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let mut keys = Vec::new();
        for i in 0..n {
            let user = format!("/shard-0000/bucket-{:02}/key-{i:010}", i % 64);
            keys.push(crate::key::encode(user.as_bytes(), 9, Kind::Set));
            if i % 5 == 0 {
                keys.push(crate::key::encode(user.as_bytes(), 5, Kind::Set));
            }
        }
        keys.sort_by(|a, b| crate::key::compare(a, b).expect("internal keys"));
        let values = (0..keys.len())
            .map(|i| format!("v{i}").into_bytes())
            .collect();
        (keys, values)
    }

    /// A block of `keys` and `values` at `interval`, its shared prefixes
    /// capped at the user key (Pebblev3 on) when `capped`, and uncapped as
    /// RocksDB writes them otherwise.
    fn block_of(keys: &[Vec<u8>], values: &[Vec<u8>], interval: usize, capped: bool) -> Vec<u8> {
        let mut b = BlockBuilder::new(interval);
        let mut prev: &[u8] = &[];
        for (k, v) in keys.iter().zip(values) {
            let max_shared = if capped {
                crate::block::max_shared_len(TableFormat::Pebblev4, prev, k)
            } else {
                usize::MAX
            };
            b.add(k, v, max_shared, None, false);
            prev = k;
        }
        b.finish().to_vec()
    }

    #[test]
    fn a_reverse_walk_rescans_each_interval_once_however_long_it_is() {
        // From an interval of one entry, where nothing is ever kept, through
        // the writer's 16, to a single restart for the whole block, where
        // the step back from the last entry keeps every entry before it. A
        // walk back from the last entry meets every entry, key and value,
        // and rescans each interval once, when it first steps back into it.
        let (keys, values) = long_shared(150);
        assert_eq!(keys.len(), 180);
        for interval in [1usize, 2, 16, 64, usize::MAX] {
            for capped in [false, true] {
                let bytes = block_of(&keys, &values, interval, capped);
                let block = Block::new(&bytes).expect("block");
                let what = format!("interval {interval}, capped {capped}");
                let mut c = Cursor::new();
                c.last(&block).expect("last");
                for i in (0..keys.len()).rev() {
                    assert!(c.is_valid(), "at {i}, {what}");
                    assert_eq!(c.key(), &keys[i][..], "at {i}, {what}");
                    assert_eq!(c.value(&block), &values[i][..], "at {i}, {what}");
                    // The entries kept are those before this one in its
                    // interval, and every interval from this one's to the
                    // last has been scanned once.
                    let restart = i / interval * interval;
                    let intervals = (keys.len() - 1) / interval - i / interval + 1;
                    assert_eq!(
                        (c.rescans, kept(&c)),
                        (intervals, i - restart),
                        "at {i}, {what}"
                    );
                    c.prev(&block).expect("prev");
                }
                assert!(!c.is_valid(), "off the front, {what}");
            }
        }
    }

    #[test]
    fn a_walk_that_turns_inside_an_interval_lands_where_the_keys_say() {
        // A step forward from an entry the cursor stepped back onto leaves
        // what is kept behind it, and the step back after that has to find
        // it no longer just behind the cursor: taken anyway, it lands two
        // entries back, or on an entry with the key of the one it left.
        // Walks start from `last`, from a seek either way and from a step
        // back, at points inside an interval and on its edges, and turn
        // back and forth, sometimes across an interval's edge.
        let (keys, values) = long_shared(150);
        let walk = "ppnpnnppppnppnnnpppppppppppppppppnnnnnnnnnnnnnnnnnnnppnnppp";
        for interval in [1usize, 2, 16, 64, usize::MAX] {
            for capped in [false, true] {
                let bytes = block_of(&keys, &values, interval, capped);
                let block = Block::new(&bytes).expect("block");
                for start in [keys.len() - 1, 0, 1, 15, 16, 17, 63, 64, 100, 128] {
                    for how in ["last", "seek_ge", "seek_lt", "prev"] {
                        let mut c = Cursor::new();
                        let mut at = match how {
                            "last" => {
                                c.last(&block).expect("last");
                                keys.len() - 1
                            }
                            "seek_ge" => {
                                c.seek_ge(&block, &keys[start]).expect("seek_ge");
                                start
                            }
                            "seek_lt" if start + 1 < keys.len() => {
                                c.seek_lt(&block, &keys[start + 1]).expect("seek_lt");
                                start
                            }
                            "seek_lt" => continue,
                            _ if start + 1 < keys.len() => {
                                c.seek_ge(&block, &keys[start + 1]).expect("seek_ge");
                                c.prev(&block).expect("prev");
                                start
                            }
                            _ => continue,
                        };
                        let mut on = Some(at);
                        for (step, m) in walk.chars().enumerate() {
                            if m == 'p' {
                                c.prev(&block).expect("prev");
                                on = on.and_then(|i| i.checked_sub(1));
                            } else {
                                c.next(&block).expect("next");
                                on = on.and_then(|i| (i + 1 < keys.len()).then_some(i + 1));
                            }
                            let what = format!(
                                "{how} to {at}, step {step} ({m}), interval {interval}, \
                                 capped {capped}"
                            );
                            match on {
                                Some(i) => {
                                    assert!(c.is_valid(), "{what}");
                                    assert_eq!(c.key(), &keys[i][..], "{what}");
                                    assert_eq!(c.value(&block), &values[i][..], "{what}");
                                }
                                None => {
                                    // Off an end, the walk is over: start it
                                    // again from the last entry.
                                    assert!(!c.is_valid(), "{what}");
                                    c.last(&block).expect("last");
                                    at = keys.len() - 1;
                                    on = Some(at);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_rescan_refuses_an_entry_sharing_more_than_the_key_before_it() {
        // What `place` refuses on the way forward, the rescan refuses on the
        // way back, where it assembles the keys it keeps itself: a restart
        // entry that claims a shared prefix, and an entry that claims more of
        // the key before it than that key has.
        let data = raw(&entry(3, 1, 0, b"a"), &[0]);
        let block = Block::new(&data).expect("a block");
        let err = Cursor::new()
            .last(&block)
            .expect_err("sharing with nothing");
        assert!(
            format!("{err}")
                .contains("entry at 0 shares 3 bytes with the 0 bytes of key before it"),
            "got {err:?}"
        );

        // A restart before the bad entry and one after it, so that `last`
        // starts past it and the step back is what meets it.
        let mut entries = entry(0, 1, 0, b"a");
        entries.extend_from_slice(&entry(5, 1, 0, b"b"));
        let third = entries.len() as u32;
        entries.extend_from_slice(&entry(0, 1, 0, b"c"));
        let data = raw(&entries, &[0, third]);
        let block = Block::new(&data).expect("a block");
        let mut c = Cursor::new();
        c.last(&block).expect("last, from the second restart");
        assert_eq!(c.key(), b"c");
        let err = c.prev(&block).expect_err("sharing too much");
        assert!(
            format!("{err}")
                .contains("entry at 4 shares 5 bytes with the 1 bytes of key before it"),
            "got {err:?}"
        );
    }

    #[test]
    fn a_cursor_moved_to_another_block_forgets_what_it_kept_in_the_last() {
        // Two blocks laid out alike, so that an offset in one is an offset in
        // the other: what the cursor kept in the first must not answer a step
        // back in the second because the cursor stands at the same offset.
        let (a, b) = (named("a", 20), named("b", 20));
        let (bytes_a, bytes_b) = (build(&a, 4, false), build(&b, 4, false));
        let block_a = Block::new(&bytes_a).expect("block");
        let block_b = Block::new(&bytes_b).expect("block");
        for how in ["first", "seek"] {
            let mut c = Cursor::new();
            c.last(&block_a).expect("last");
            if how == "first" {
                c.first(&block_b).expect("first");
                for _ in 0..19 {
                    c.next(&block_b).expect("next");
                }
            } else {
                c.seek_ge(&block_b, &b[19]).expect("seek_ge");
            }
            assert_eq!(c.key(), &b[19][..], "{how}");
            c.prev(&block_b).expect("prev");
            assert_eq!(c.key(), &b[18][..], "after {how}");
        }
    }

    #[test]
    fn an_invalidated_cursor_is_on_no_entry_and_places_itself_afresh() {
        // Invalidated on the last entry, with the rest of its interval kept
        // behind it: it is on nothing, a step either way stays on nothing,
        // and a seek places it as it would a new one, its step back included.
        let keys = numbered(20);
        let bytes = build(&keys, 4, false);
        let block = Block::new(&bytes).expect("block");
        let mut c = Cursor::new();
        c.last(&block).expect("last");
        c.invalidate();
        assert!(!c.is_valid(), "invalidated");
        c.next(&block).expect("next");
        assert!(!c.is_valid(), "next");
        c.prev(&block).expect("prev");
        assert!(!c.is_valid(), "prev");
        c.seek_ge(&block, &keys[10]).expect("seek_ge");
        assert_eq!(c.key(), &keys[10][..], "seek_ge");
        c.prev(&block).expect("prev");
        assert_eq!(c.key(), &keys[9][..], "a step back after the seek");
    }

    #[test]
    fn a_walk_that_turns_back_and_forth_lands_where_the_keys_say() {
        // A step back takes the entry kept under the current one, which is
        // only the right one while the cursor is where the rescan left it.
        // Every other move has to forget what was kept, or the step back
        // after it lands on an entry from where the cursor used to be.
        //
        // `l` last, `f` first, `s` a seek to the twelfth key, `n` next,
        // `p` prev; the walk runs off the end once and stays off.
        let keys = numbered(23);
        let values: Vec<Vec<u8>> = (0..keys.len())
            .map(|i| format!("v{i}").into_bytes())
            .collect();
        let walk = "lpppnppnnpppppnpfnnnnnpppnnnnnnnnnpppppppppspppnppplnnppp";
        for interval in [1usize, 2, 3, 4, 16] {
            for (same_prefix, summarized) in [(false, false), (true, false), (false, true)] {
                let mut b = BlockBuilder::new(interval);
                for (k, v) in keys.iter().zip(&values) {
                    b.add(k, v, usize::MAX, None, same_prefix);
                }
                let bytes = b.finish().to_vec();
                let block = Block::new(&bytes).expect("block");
                let made = Summary::new(&block).expect("summary");
                let summary = summarized.then_some(&made);
                let mut c = Cursor::new();
                let mut at: Option<usize> = None;
                for (step, m) in walk.chars().enumerate() {
                    match m {
                        'l' => {
                            c.last(&block).expect("last");
                            at = Some(keys.len() - 1);
                        }
                        'f' => {
                            c.first(&block).expect("first");
                            at = Some(0);
                        }
                        's' => {
                            seek(&mut c, &block, summary, &keys[11], true).expect("seek_ge");
                            at = Some(11);
                        }
                        'n' => {
                            c.next(&block).expect("next");
                            at = at.and_then(|i| (i + 1 < keys.len()).then_some(i + 1));
                        }
                        'p' => {
                            c.prev(&block).expect("prev");
                            at = at.and_then(|i| i.checked_sub(1));
                        }
                        _ => unreachable!(),
                    }
                    let why =
                        format!("step {step} ({m}), interval {interval}, summarized {summarized}");
                    match at {
                        Some(i) => {
                            assert!(c.is_valid(), "{why}");
                            assert_eq!(c.key(), &keys[i][..], "{why}");
                            assert_eq!(c.value(&block), &values[i][..], "{why}");
                        }
                        None => assert!(!c.is_valid(), "{why}"),
                    }
                }
            }
        }
    }

    #[test]
    fn a_trailer_orders_newest_first_within_one_user_key() {
        // Several versions of one key, which is the ordinary state of an LSM
        // block. Descending trailers mean a forward scan meets the newest
        // first, and a seek to the user key lands on it.
        let mut b = BlockBuilder::new(2);
        let versions: Vec<Vec<u8>> = [9u64, 5, 1]
            .iter()
            .map(|&seq| crate::key::encode(b"k", seq, Kind::Set))
            .collect();
        for v in &versions {
            b.add(v, b"x", usize::MAX, None, true);
        }
        let bytes = b.finish().to_vec();
        let block = Block::new(&bytes).expect("block");
        assert_eq!(forwards(&block), versions, "newest first");

        let mut c = Cursor::new();
        c.seek_ge(&block, &crate::key::search_key(b"k"))
            .expect("seek");
        assert_eq!(
            c.key(),
            &versions[0][..],
            "a seek to the user key lands on its newest version"
        );
    }

    #[test]
    fn the_search_trailer_is_pebbles_kind_max() {
        // SEARCH_TRAILER is written as a literal because `to_byte` is not a
        // const fn, so the number is checked here instead.
        assert_eq!(
            crate::key::SEARCH_TRAILER,
            (crate::key::SEQ_NUM_MAX << 8) | Kind::Excise.to_byte() as u64
        );
    }

    /// A block from entry bytes and restart offsets, neither of which has to
    /// make sense.
    ///
    /// `BlockBuilder` only produces blocks that do, which is what makes it
    /// useless for the checks below: every one of them is about bytes a
    /// writer would never emit, arriving off a disk that did not keep them.
    fn raw(entries: &[u8], restarts: &[u32]) -> Vec<u8> {
        let mut out = entries.to_vec();
        for r in restarts {
            out.extend_from_slice(&r.to_le_bytes());
        }
        out.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
        out
    }

    /// One entry's bytes. Lengths below 128 are single-byte varints.
    fn entry(shared: u8, unshared: u8, value_len: u8, rest: &[u8]) -> Vec<u8> {
        let mut e = vec![shared, unshared, value_len];
        e.extend_from_slice(rest);
        e
    }

    #[test]
    fn a_block_with_no_entries_leaves_the_cursor_nowhere() {
        let data = raw(&[], &[0]);
        let block = Block::new(&data).expect("a restart array and nothing else");
        let mut c = Cursor::new();
        c.first(&block).expect("first");
        assert!(!c.is_valid(), "first");
        c.last(&block).expect("last");
        assert!(!c.is_valid(), "last");
        let target = key::search_key(b"a");
        c.seek_ge(&block, &target).expect("seek_ge");
        assert!(!c.is_valid(), "seek_ge");
        c.seek_lt(&block, &target).expect("seek_lt");
        assert!(!c.is_valid(), "seek_lt");
    }

    #[test]
    fn stepping_an_unpositioned_cursor_does_nothing() {
        // Both are reached by a caller that steps without checking, which is
        // every caller that has just run off one end.
        let data = raw(&entry(0, 1, 0, b"a"), &[0]);
        let block = Block::new(&data).expect("a block");
        let mut c = Cursor::new();
        assert!(!c.is_valid());
        c.next(&block).expect("next");
        assert!(!c.is_valid(), "next");
        c.prev(&block).expect("prev");
        assert!(!c.is_valid(), "prev");
    }

    #[test]
    fn an_entry_sharing_with_a_key_that_is_not_there_is_refused() {
        // At a fresh placement there is no previous key, so a shared count is
        // not a short key but a lie about one.
        let data = raw(&entry(3, 1, 0, b"a"), &[0]);
        let block = Block::new(&data).expect("a block");
        let err = Cursor::new()
            .first(&block)
            .expect_err("sharing with nothing");
        assert!(
            format!("{err}").contains("shares 3 bytes with no previous key"),
            "got {err:?}"
        );
    }

    #[test]
    fn an_entry_sharing_more_than_the_previous_key_holds_is_refused() {
        // Continuing from a one-byte key, claiming five shared bytes. Taking
        // it at its word would read past the key and build one from whatever
        // followed it in memory.
        let mut entries = entry(0, 1, 0, b"a");
        entries.extend_from_slice(&entry(5, 1, 0, b"b"));
        let data = raw(&entries, &[0]);
        let block = Block::new(&data).expect("a block");
        let mut c = Cursor::new();
        c.first(&block).expect("first");
        let err = c.next(&block).expect_err("sharing too much");
        assert!(
            format!("{err}").contains("shares 5 bytes with a 1-byte previous key"),
            "got {err:?}"
        );
    }

    #[test]
    fn a_restart_point_outside_the_entries_is_refused() {
        // `Block::new` counts the restart array and checks it fits; it does
        // not read the offsets in it.
        let data = raw(&entry(0, 1, 0, b"a"), &[100]);
        let block = Block::new(&data).expect("the array fits");
        // `last` reads the final restart offset; `first` places at zero
        // without consulting one, so it would not meet this.
        let err = Cursor::new()
            .last(&block)
            .expect_err("a restart past the entries");
        assert!(
            format!("{err}").contains("points to 100, past the 4 bytes of entries"),
            "got {err:?}"
        );
    }

    #[test]
    fn a_restart_entry_that_claims_a_shared_prefix_is_refused() {
        // The binary search compares restart keys, so one that is not stored
        // whole would be compared truncated and send the search the wrong way
        // — which is a wrong answer rather than an error, unless it is caught
        // here.
        // Three restarts, so the search has a middle to land on: with one
        // or two it never asks for a restart key at all.
        let mut entries = entry(0, 1, 0, b"a");
        entries.extend_from_slice(&entry(2, 1, 0, b"b"));
        entries.extend_from_slice(&entry(0, 1, 0, b"c"));
        let data = raw(&entries, &[0, 4, 8]);
        let block = Block::new(&data).expect("a block");
        let err = Cursor::new()
            .seek_ge(&block, b"c")
            .expect_err("a restart key that is not whole");
        assert!(
            format!("{err}").contains("a restart entry stores its key whole"),
            "got {err:?}"
        );
    }

    #[test]
    fn stepping_back_from_an_entry_no_restart_precedes_ends_the_walk() {
        // The only restart starts at the second entry, so stepping back from
        // it finds nothing before it and the cursor runs off the front.
        let mut entries = entry(0, 1, 0, b"a");
        entries.extend_from_slice(&entry(0, 1, 0, b"b"));
        let data = raw(&entries, &[4]);
        let block = Block::new(&data).expect("a block");
        let mut c = Cursor::new();
        c.first(&block).expect("first");
        c.next(&block).expect("next");
        assert!(c.is_valid(), "the second entry");
        c.prev(&block).expect("prev");
        assert!(!c.is_valid(), "nothing precedes it");
    }

    #[test]
    fn an_entry_that_runs_past_the_block_is_refused() {
        // A hundred bytes of key where four bytes of entries exist. Under
        // 128, so the length is still the one-byte varint this helper writes.
        let data = raw(&entry(0, 100, 0, b"a"), &[0]);
        let block = Block::new(&data).expect("a block");
        let err = Cursor::new()
            .first(&block)
            .expect_err("an entry past the end");
        assert!(matches!(err, Error::Truncated { .. }), "got {err:?}");
    }

    #[test]
    fn a_summary_keeps_eight_bytes_after_the_prefix_restart_keys_share() {
        // A restart at every entry, so every key is summarized.
        let users: &[&[u8]] = &[b"pre/a", b"pre/abcdefgh1", b"pre/abcdefgh2", b"pre/b"];
        let keys = internal(users);
        let bytes = build(&keys, 1, false);
        let block = Block::new(&bytes).expect("block");
        let summary = Summary::new(&block).expect("summary");
        let (words, prefix) = summary.bytes.split_at(8 * users.len());
        assert_eq!(prefix, b"pre/");
        assert_eq!(
            words,
            b"a\0\0\0\0\0\0\0abcdefghabcdefghb\0\0\0\0\0\0\0".as_slice()
        );

        let narrow = |user: &[u8]| summary.narrow(user);
        // Leaving the prefix decides it, either way, and so does stopping
        // inside it.
        assert_eq!(narrow(b"pra"), Narrowed::Decided(None));
        assert_eq!(narrow(b"pre"), Narrowed::Decided(None));
        assert_eq!(narrow(b""), Narrowed::Decided(None));
        assert_eq!(narrow(b"prf"), Narrowed::Decided(Some(3)));
        // Between two restarts' eight bytes: no restart key to compare.
        assert_eq!(narrow(b"pre/aa"), Narrowed::Within(1..1));
        assert_eq!(narrow(b"pre/c"), Narrowed::Within(4..4));
        assert_eq!(narrow(b"pre/"), Narrowed::Within(0..0));
        // Ties: the two keys alike for eight bytes, and a key that pads to
        // what a shorter one does.
        assert_eq!(narrow(b"pre/abcdefgh"), Narrowed::Within(1..3));
        assert_eq!(narrow(b"pre/abcdefgh15"), Narrowed::Within(1..3));
        assert_eq!(narrow(b"pre/a\0"), Narrowed::Within(0..1));
    }

    #[test]
    fn a_summary_answers_as_the_restart_keys_do() {
        // Blocks built to land where the summary's eight bytes see least:
        // keys sharing long prefixes, ending inside the eight bytes or at
        // their edge, differing only in trailing zero bytes (which pad as
        // nothing does), and several versions of one user key, which tie at
        // every byte. Each seek is checked against the key list, through the
        // restart keys and through the summary, and so is a step either way
        // from where it lands.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let alphabet = [0u8, 1, b'a', b'b', 0xff];
        let (mut decided, mut between, mut tied) = (0usize, 0usize, 0usize);
        for round in 0..400 {
            let stem: Vec<u8> = (0..next(21)).map(|_| b'a' + next(3) as u8).collect();
            let mut users: Vec<Vec<u8>> = (0..1 + next(60))
                .map(|_| {
                    let mut u = stem.clone();
                    u.extend((0..next(13)).map(|_| alphabet[next(5) as usize]));
                    u
                })
                .collect();
            users.sort();
            users.dedup();
            let mut keys = Vec::new();
            for u in &users {
                for v in 0..1 + next(3) {
                    keys.push(crate::key::encode(u, 100 - v * 7, Kind::Set));
                }
            }
            let interval = [1usize, 2, 3, 16][next(4) as usize];
            let bytes = build(&keys, interval, round % 2 == 0);
            let block = Block::new(&bytes).expect("block");
            let summary = Summary::new(&block).expect("summary");

            let mut probes: Vec<Vec<u8>> = vec![Vec::new(), stem.clone()];
            if let Some((_, cut)) = stem.split_last() {
                probes.push(cut.to_vec());
            }
            for u in &users {
                probes.push(u.clone());
                let mut longer = u.clone();
                longer.push(0);
                probes.push(longer);
                if let Some((last, cut)) = u.split_last() {
                    probes.push(cut.to_vec());
                    let mut bumped = u.clone();
                    *bumped.last_mut().expect("not empty") = last.wrapping_add(1);
                    probes.push(bumped);
                }
            }
            let mut targets = Vec::new();
            for user in &probes {
                match summary.narrow(user) {
                    Narrowed::Decided(_) => decided += 1,
                    Narrowed::Within(range) if range.is_empty() => between += 1,
                    Narrowed::Within(..) => tied += 1,
                }
                targets.push(crate::key::search_key(user));
                targets.push(crate::key::encode(user, 0, Kind::Set));
                targets.push(crate::key::encode(user, 96, Kind::Set));
            }

            for target in &targets {
                let ge = keys
                    .iter()
                    .position(|k| crate::key::compare(k, target).expect("compare").is_ge());
                let lt = keys
                    .iter()
                    .rposition(|k| crate::key::compare(k, target).expect("compare").is_lt());
                for (want, forward) in [(ge, true), (lt, false)] {
                    for summary in [None, Some(&summary)] {
                        let what = format!(
                            "round {round}, interval {interval}, target {target:?}, \
                             seek_ge {forward}, summarized {}",
                            summary.is_some()
                        );
                        let mut c = Cursor::new();
                        seek(&mut c, &block, summary, target, forward).expect("seek");
                        let Some(i) = want else {
                            assert!(!c.is_valid(), "{what}");
                            continue;
                        };
                        assert_eq!(c.key(), &keys[i][..], "{what}");
                        let mut back = c.clone();
                        c.next(&block).expect("next");
                        let after = keys.get(i + 1).map(|k| &k[..]);
                        assert_eq!(c.is_valid().then(|| c.key()), after, "{what}");
                        back.prev(&block).expect("prev");
                        let before = i.checked_sub(1).map(|j| &keys[j][..]);
                        assert_eq!(back.is_valid().then(|| back.key()), before, "{what}");
                    }
                }
            }
        }
        // Each way the summary can answer was asked for, and often.
        assert!(
            decided > 1000 && between > 1000 && tied > 1000,
            "decided {decided}, between {between}, tied {tied}"
        );
    }

    #[test]
    fn a_summary_refuses_a_restart_entry_that_claims_a_shared_prefix() {
        // What a seek refuses when its search compares the entry, a summary
        // refuses when it is made, since it reads every restart entry.
        let (a, b, c) = (
            key::encode(b"a", 7, Kind::Set),
            key::encode(b"b", 7, Kind::Set),
            key::encode(b"c", 7, Kind::Set),
        );
        let mut entries = entry(0, a.len() as u8, 0, &a);
        let second = entries.len();
        entries.extend_from_slice(&entry(2, b.len() as u8, 0, &b));
        let third = entries.len();
        entries.extend_from_slice(&entry(0, c.len() as u8, 0, &c));
        let data = raw(&entries, &[0, second as u32, third as u32]);
        let block = Block::new(&data).expect("a block");
        let err = Summary::new(&block).expect_err("a restart key that is not whole");
        assert!(
            format!("{err}").contains("a restart entry stores its key whole"),
            "got {err:?}"
        );
    }

    #[test]
    fn a_summary_refuses_a_restart_key_too_short_to_be_an_internal_key() {
        let data = raw(&entry(0, 3, 0, b"abc"), &[0]);
        let block = Block::new(&data).expect("a block");
        let err = Summary::new(&block).expect_err("a three-byte internal key");
        assert!(matches!(err, Error::Truncated { .. }), "got {err:?}");
    }

    #[test]
    fn a_block_with_no_entries_is_summarized_as_nothing() {
        let data = raw(&[], &[0]);
        let block = Block::new(&data).expect("a restart array and nothing else");
        let summary = Summary::new(&block).expect("summary");
        let target = key::search_key(b"a");
        let mut c = Cursor::new();
        c.seek_ge_summarized(&block, &summary, &target)
            .expect("seek_ge");
        assert!(!c.is_valid(), "seek_ge");
        c.seek_lt_summarized(&block, &summary, &target)
            .expect("seek_lt");
        assert!(!c.is_valid(), "seek_lt");
    }

    #[test]
    #[should_panic(expected = "a summary made from another block")]
    fn a_seek_refuses_a_summary_of_another_block() {
        let one = build(&numbered(20), 4, false);
        let other = build(&numbered(21), 4, false);
        let summary = Summary::new(&Block::new(&other).expect("block")).expect("summary");
        let _ = Cursor::new().seek_ge_summarized(
            &Block::new(&one).expect("block"),
            &summary,
            &key::search_key(b"k"),
        );
    }
}
