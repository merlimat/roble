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

//! Deciding which tables to compact, and whether to compact at all (§9).
//!
//! The merge in `crate::compact` does what it is told. This is what tells
//! it: every level is scored against what it is allowed to hold, and the
//! worst offender is compacted into the level below. A level at or under its
//! allowance scores below one and is left alone.
//!
//! Compatibility constrains the files a compaction produces, not when it runs
//! or what it picks, so this is roble's own and is deliberately simpler than
//! Pebble's, which sizes levels dynamically against the lowest non-empty one.
//! Inside a level it picks as Pebble does: the table that takes the fewest
//! bytes of the level below along with it, for its size. In L1 one that costs
//! more to keep than to move goes before it ([`OutOfL0`]).
//!
//! **One thing it does not do**, and it is §9 asking rather than an
//! oversight: it reads no clock and draws no random number. A picker that did
//! either would make a seeded run stop replaying, and replay is how the
//! failure-path tests work at all (§10, §12). So what it decides is a
//! function of the version and of what the last compaction out of L0 read
//! ([`OutOfL0`]). That second part is the store's history, and replays with
//! it. It changes only when the version does, so asked twice about one
//! version the picker gives one answer.
//!
//! **What it drops whole** ([`hidden`]) turns as well on the range deletions
//! the store has learned of its tables, from the ones it wrote and the ones
//! it opened. That is a function of the store's history, and replays with it.
//!
//! **Which small tables are worth writing again as one** is decided here too
//! ([`worth_joining`]), from their sizes and their sequence numbers. No
//! compaction is picked for their sake: they join one that runs beside them
//! (`crate::compact`).
//!
//! **What runs it.** A flush, through [`Db::maybe_compact`]: a flush is
//! what fills L0, so it is where the store notices it has too much in it.
//! That waited on the cooperative execution of `crate::work`, because a
//! compaction that ran to completion while holding the thread was exactly
//! the latency spike units of work exist to avoid; now it merges a slice at
//! a time and the thread comes back between them, and the permit comes back
//! with it (§9): a merge holds a claim on its inputs and nothing else, so
//! the flush that scheduled it does not wait for it to finish. An *idle*
//! store drains its backlog in its own merge task, which asks the picker
//! again whenever the version changes (`Db::compaction_wanted`).
//!
//! **The score is a fraction, not a float.** Two levels are compared by
//! cross-multiplying, which is exact; a float would be deterministic in
//! practice and unprovable in principle, and this is the one component whose
//! whole job is to make the same decision twice.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use roble_format::manifest::NUM_LEVELS;
use roble_format::rangedel::Tombstone;

use crate::env::Fs;
use crate::error::Result;
use crate::open::Db;
use crate::version::{Table, Version, partition, starting_below};

/// How deep L0 may grow, in layers, before a write waits for it to drain.
///
/// Pebble's `L0StopWritesThreshold`, and the same twelve, counted the way
/// Pebble counts it: in sublevels (`l0_depth`), not in tables. Twelve
/// tables a read crosses in one seek are one layer and do not stop a write.
pub const L0_STOP_WRITES_THRESHOLD: u64 = 12;

/// How deep L0 may grow, in layers, before it is worth compacting.
///
/// Pebble's `L0CompactionThreshold`, counted in sublevels (`l0_depth`) like
/// the stop-writes line. L0 is counted rather than measured because its
/// tables overlap: what makes L0 expensive is that a read consults every
/// layer, whatever the tables in it weigh.
pub const L0_COMPACTION_THRESHOLD: u64 = 4;

/// How many bytes L1 may hold.
///
/// Pebble's `LBaseMaxBytes`, which it applies to the lowest non-empty level
/// rather than to L1 specifically.
pub const LBASE_MAX_BYTES: u64 = 64 << 20;

/// How much more each level may hold than the one above it.
pub const LEVEL_MULTIPLIER: u64 = 10;

/// What a level holds, in the units its allowance is given in.
fn held(version: &Version, level: u32) -> u64 {
    let tables = version.level(level);
    if level == 0 {
        return l0_depth(version);
    }
    tables.iter().map(|t| t.size).sum()
}

/// How deep L0 is: the layers its tables form, which is what a read of it
/// costs (§9, [`Version::l0_sublevels`]).
///
/// Not the number of tables. Ten tables flushed from disjoint key ranges are
/// one layer and one seek, and compacting them is not urgent; ten flushed
/// from the same range are ten seeks, and it is. The thresholds are Pebble's
/// and Pebble counts sublevels.
///
/// A bound that does not decode falls back to the number of tables, which is
/// the upper bound on the layers and the answer this gave before. It cannot
/// happen to a database that opened — the ordering check decodes every bound
/// — and a picker is not where one would want to find out.
pub(crate) fn l0_depth(version: &Version) -> u64 {
    version
        .l0_sublevels()
        .unwrap_or_else(|_| version.level(0).len()) as u64
}

/// A compaction the picker would run.
#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Pick {
    /// The level the tables come from.
    pub level: u32,
    /// The tables to compact, by file number.
    pub tables: Vec<u64>,
    /// What the level holds, in the units of its allowance.
    pub held: u64,
    /// What it is allowed to hold.
    pub allowance: u64,
}

impl Pick {
    /// How far past its allowance the level is, for a report to print.
    ///
    /// Never for a decision: those are made by [`Pick::worse_than`], which
    /// compares exactly.
    pub fn score(&self) -> f64 {
        self.held as f64 / self.allowance as f64
    }

    /// Whether this level is further past its allowance than `other`.
    ///
    /// Cross-multiplied rather than divided, so the comparison is exact and
    /// the same two levels compare the same way every time.
    fn worse_than(&self, other: &Pick) -> bool {
        (self.held as u128) * (other.allowance as u128)
            > (other.held as u128) * (self.allowance as u128)
    }
}

impl<F: Fs> Db<F> {
    /// The compaction worth running, if any level is past its allowance.
    ///
    /// Ties go to the level nearest L0, which is where a table being there
    /// costs the most: every read consults all of L0, and only the levels
    /// above the answer below it.
    #[doc(hidden)]
    pub fn pick(&self) -> Option<Pick> {
        let versions = self.version_set();
        let allowance = |level: u32| {
            if level == 0 {
                self.l0_compaction_threshold()
            } else {
                self.lbase_max_bytes()
                    .saturating_mul(LEVEL_MULTIPLIER.saturating_pow(level - 1))
            }
        };

        // L0 at the stop-writes line is not a score to weigh against the
        // others. A write is about to wait for L0 to drain, and no other
        // level this could compact instead would let that write through, so
        // L0 wins outright however far past its allowance anything else is
        // (§9, `crate::open::Db::make_room`).
        //
        // Pebble arrives at the same place from the other direction: a deep
        // L0 buys it *extra concurrent* compactions
        // (`compaction_picker.go`'s `l0ReadAmpCompactions`), so the L0 merge
        // runs alongside whatever was already going rather than instead of
        // it. A store that runs one compaction at a time has no second one
        // to add, so what it can do is make the one it has the L0 one.
        let in_l0 = held(&versions.version, 0);
        if in_l0 >= self.l0_stop_writes_threshold() {
            let tables = inputs_at(&versions.version, 0, self.store.out_of_l0.get());
            if !tables.is_empty() {
                return Some(Pick {
                    level: 0,
                    tables,
                    held: in_l0,
                    allowance: allowance(0),
                });
            }
        }

        let mut best: Option<Pick> = None;
        // The last level is not scored: there is nowhere below it to compact
        // into, so saying it is over its allowance would be saying something
        // nothing can act on.
        for level in 0..NUM_LEVELS - 1 {
            let held = held(&versions.version, level);
            let allowance = allowance(level);
            if held < allowance {
                continue;
            }
            let candidate = Pick {
                level,
                tables: inputs_at(&versions.version, level, self.store.out_of_l0.get()),
                held,
                allowance,
            };
            if candidate.tables.is_empty() {
                continue;
            }
            if best.as_ref().is_none_or(|b| candidate.worse_than(b)) {
                best = Some(candidate);
            }
        }
        best
    }

    /// How many bytes the levels hold above what their allowances let them.
    ///
    /// Pebble's compaction debt: the number that says a
    /// store is falling behind before anything stalls. L0 is counted in
    /// tables rather than bytes, so its excess is charged at what its tables
    /// weigh.
    pub fn compaction_debt(&self) -> u64 {
        let versions = self.version_set();
        let mut debt = 0;
        for level in 0..NUM_LEVELS - 1 {
            let tables = versions.version.level(level);
            if level == 0 {
                // In layers, like the allowance it is weighed against (§9),
                // and charged at what a layer weighs. Counting tables here
                // would report a store as behind for holding ten that a read
                // crosses in one seek.
                let depth = l0_depth(&versions.version);
                let over = depth.saturating_sub(self.l0_compaction_threshold());
                let each = tables
                    .iter()
                    .map(|t| t.size)
                    .sum::<u64>()
                    .checked_div(depth)
                    .unwrap_or(0);
                debt += over * each;
            } else {
                let held: u64 = tables.iter().map(|t| t.size).sum();
                let allowance = self
                    .lbase_max_bytes()
                    .saturating_mul(LEVEL_MULTIPLIER.saturating_pow(level - 1));
                debt += held.saturating_sub(allowance);
            }
        }
        debt
    }

    /// Restates the debt, for whatever is recording.
    pub(crate) fn saw_debt(&self) {
        self.store.metrics.saw_debt(self.compaction_debt());
    }

    /// Runs the compaction the picker chooses, if there is one, after
    /// dropping the tables a range deletion hides whole
    /// ([`Db::drop_hidden`]).
    ///
    /// The drop goes first because it costs one edit and reads nothing, and
    /// a level it empties is a level the picker need not weigh.
    ///
    /// Returns the output tables' file numbers, empty if nothing was worth
    /// compacting or if the merge dropped everything it read.
    #[doc(hidden)]
    pub async fn compact_once(&self) -> Result<Vec<u64>> {
        self.writable()?;
        self.drop_hidden().await?;
        let Some(plan) = self.plan_picked().await? else {
            return Ok(Vec::new());
        };
        self.run(plan).await
    }

    /// Plans the compaction [`Db::pick`] chose, if there is one and
    /// nothing else has claimed its tables.
    ///
    /// The picker is not told what is claimed, and so can choose tables a
    /// compaction already has. Standing down rather than waiting is the
    /// point of the narrowing: the caller asking is often a flush, and a
    /// flush that waited for a merge is what §9 set out to stop. The next
    /// flush asks again, against a version that has moved on.
    async fn plan_picked(&self) -> Result<Option<crate::compact::Plan<'_>>> {
        let pick = {
            let _change = self.changes().begin().await;
            self.pick()
        };
        let Some(pick) = pick else {
            return Ok(None);
        };
        self.plan(pick.level, &pick.tables).await
    }

    /// Runs one compaction on the store's own account, if there is one worth
    /// running and the caller did not ask to be left in charge.
    ///
    /// **One compaction, not every one the picker could find.** A flush adds
    /// a single table to L0 and a compaction of L0 takes all of it, so one
    /// per flush more than keeps up with the level a flush fills; below L0
    /// the levels trade off, because the picker's next choice is whichever
    /// is furthest past its allowance. What one per flush deliberately does
    /// *not* do is drain a store that has already fallen behind: a flush
    /// that compacted until nothing was pickable would make its caller wait
    /// out a backlog it did not create. Pebble answers that with its
    /// stop-writes thresholds — a write waits only once the backlog is
    /// dangerous — and roble still owes those (§9).
    ///
    /// **The failure is swallowed**, for the reason the obsolete sweep's is:
    /// the flush that called this is already durable, and calling it failed
    /// because the maintenance behind it did not run would be the larger
    /// lie. Nor is a compaction that keeps failing silent — the debt it is
    /// not paying off is `roble.compaction.debt`, which is the number that
    /// says a store is falling behind.
    pub(crate) async fn maybe_compact(&self) {
        if self.automatic_compactions_disabled() {
            return;
        }
        let _ = self.compact_once().await;
    }
}

/// What the picker remembers of the last compaction out of L0, to tell what
/// keeping a table in L1 costs (§9).
///
/// Only in memory. A store that has run none since it opened has all of it at
/// zero, and then no table costs anything to keep.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct OutOfL0 {
    /// The oldest sequence number it took out of L0.
    oldest: u64,
    /// The bytes it read of L0.
    l0: u64,
    /// The bytes it read of L1.
    l1: u64,
}

impl OutOfL0 {
    /// Of a compaction out of L0 that read `inputs`, each with its level.
    pub(crate) fn of(inputs: &[(u32, Table)]) -> OutOfL0 {
        let at = |level| inputs.iter().filter(move |(l, _)| *l == level);
        OutOfL0 {
            oldest: at(0).map(|(_, t)| t.smallest_seq_num).min().unwrap_or(0),
            l0: at(0).map(|(_, t)| t.size).sum(),
            l1: at(1).map(|(_, t)| t.size).sum(),
        }
    }

    /// Whether `table` costs more to keep in L1 than to move into L2, where
    /// it meets `over` bytes.
    ///
    /// The next compaction out of L0 is taken to write again the tables that
    /// the last one did. Such a table holds keys that were in L1 before, all
    /// older than what came out of L0, as well as keys that did come out of
    /// L0, so its sequence numbers tell. Any other costs nothing to keep.
    ///
    /// Both costs are the bytes read of the level below for each byte taken
    /// down into it: `l1 / l0` for the tables kept, and `over / size` to move
    /// this one. Compared by cross-multiplying, as the levels' scores are.
    fn costs_more_to_keep(&self, table: &Table, over: u64) -> bool {
        let written_again =
            table.smallest_seq_num < self.oldest && self.oldest <= table.largest_seq_num;
        written_again
            && (over as u128) * (self.l0 as u128) < (self.l1 as u128) * (table.size as u128)
    }
}

/// Which tables of `level` a compaction would take, `last` being the last
/// one out of L0.
fn inputs_at(version: &Version, level: u32, last: OutOfL0) -> Vec<u64> {
    let tables = version.level(level);
    if level == 0 {
        // All of L0. Its tables overlap each other, so compacting one means
        // pulling in every one that meets it, and in L0 that spreads until
        // it has usually taken the lot. Pebble expands from a seed file
        // instead and sometimes stops short; taking all of L0 is the same
        // answer without the bookkeeping, and L0 is bounded by the threshold
        // that got us here.
        return tables.iter().map(|t| t.file_num).collect();
    }
    // One table: the one whose overlap with the level below is the smallest
    // share of its own size. That overlap is what the merge reads and writes
    // again besides the table itself, so this is the pick that moves a byte
    // down for the fewest bytes written. It is RocksDB's
    // `kMinOverlappingRatio`, and Pebble's `pickCompactionSeedFile` picks
    // the same way.
    //
    // The largest table, which this used to take, looks like the cheaper
    // rule and is not one. A merge cuts its outputs by an estimate that
    // leaves out the filter written after it, so a table's size grows with
    // the entries it holds. Where writes land at many places at once, the
    // tables holding the most are the ones spread widest over the key space.
    // Picking those took the widest table at every turn, against a level
    // below it overlapped many times over, while the narrow tables between
    // them stayed where they were.
    //
    // Compared by cross-multiplying, as the levels' scores are. Tables with
    // the same share, which mostly means that they meet nothing below, cost
    // the same to move for each of their bytes. The largest of them goes
    // first, because it takes the level furthest down in one compaction.
    //
    // The lowest file number, which used to break every tie, keeps the wrong
    // tables. One that L0's compactions leave in place keeps its number and
    // costs nothing where it is, yet it always went first, and those that
    // each compaction writes again stayed. The number still decides between
    // tables of one size, so that it is not left to whatever order the
    // version happens to hold them in.
    //
    // Before any of these goes a table of L1 that costs more to keep than to
    // move. Every compaction out of L0 writes the tables of L1 it has keys
    // for again, and the share says nothing of that. By the share alone a
    // table that L0 has nothing for, and that meets nothing below, always
    // went first, and L1 filled up with the others.
    let below = version.level(level + 1);
    let all_below: u64 = below.iter().map(|t| t.size).sum();
    tables
        .iter()
        .map(|t| (overlap(t, below).unwrap_or(all_below), t))
        .min_by(|(over_a, a), (over_b, b)| {
            let first = |over, t| level == 1 && last.costs_more_to_keep(t, over);
            first(*over_b, b)
                .cmp(&first(*over_a, a))
                .then(
                    ((*over_a as u128) * (b.size as u128))
                        .cmp(&((*over_b as u128) * (a.size as u128))),
                )
                .then(b.size.cmp(&a.size))
                .then(a.file_num.cmp(&b.file_num))
        })
        .map(|(_, t)| vec![t.file_num])
        .unwrap_or_default()
}

/// A table this many times smaller than a full one is small: worth writing
/// again only to have fewer of them (§9).
const SMALL: u64 = 4;

/// How many times the largest of a run of small tables all of it has to be,
/// to be worth writing again as one (§9).
///
/// Each time a byte is written again for this it lands in a table about this
/// many times the one it was in, so it takes few times to fill one. A lower
/// number writes more often, and a higher one leaves more tables standing.
const JOIN: u64 = 8;

/// The most tables written again as one (§9).
///
/// A merge holds all of them open. Where they are joined as they come, a run
/// is worth it well before it has this many. A store that had none joined for
/// a while may hold hundreds, and is rid of them over several compactions.
const MOST: usize = 32;

/// Of `tables`, neighbours in one level, the runs worth writing again as one
/// table, `full` being the size a compaction into L1 cuts its outputs at.
///
/// A run is of small tables, and is worth it once together they about fill a
/// table, or are [`JOIN`] times the largest of them. The first writes a byte
/// once more in all where the tables are not tiny, and the second keeps tiny
/// ones, which would take thousands to fill a table, from piling up.
///
/// Each table of a run is newer than the one before it, which is how keys
/// that only grow leave them, and no later key comes between those. Where
/// keys come in no order the next may land anywhere, and would take all of
/// what the small tables had become along, where it took none of them.
///
/// No run is of more than [`MOST`] tables. They come in the order of their
/// keys.
///
/// `full` is L1's at every level. What L1 cuts is small to a level further
/// down, and a table is moved there for not being written again.
pub(crate) fn worth_joining(tables: &[&Table], full: u64) -> Vec<Range<usize>> {
    let small = full / SMALL;
    // The runs to look at, the first one last.
    let mut left = Vec::new();
    let mut end = 0;
    for growing in tables.chunk_by(|a, b| a.largest_seq_num < b.largest_seq_num) {
        left.push(end..end + growing.len());
        end += growing.len();
    }
    left.reverse();

    let mut runs = Vec::new();
    while let Some(run) = left.pop() {
        let Some(at) = run.clone().max_by_key(|&i| tables[i].size) else {
            continue;
        };
        let largest = tables[at].size;
        let all: u64 = tables[run.clone()].iter().map(|t| t.size).sum();
        // Short of a full table by a small one, which the next might not fit.
        if largest >= small || all < (full - small).min(JOIN * largest) {
            // There may still be one on either side of its largest table.
            left.push(at + 1..run.end);
            left.push(run.start..at);
        } else if run.len() > MOST {
            let middle = run.start + run.len() / 2;
            left.push(middle..run.end);
            left.push(run.start..middle);
        } else {
            runs.push(run);
        }
    }
    runs
}

/// The tables of `there`, the level below `table`'s, that are worth writing
/// again with it as one, where it meets none of them and would be moved in
/// between: small ones on either side of it ([`worth_joining`]).
pub(crate) fn landing_beside<'t>(
    table: &Table,
    there: &'t [Table],
    full: u64,
) -> Result<&'t [Table]> {
    let at = starting_below(there, table.smallest_user_key()?)?;
    let small = |t: &&Table| t.size < full / SMALL;
    let from = at - there[..at].iter().rev().take_while(small).count();
    let to = at + there[at..].iter().take_while(small).count();
    let mut with_it: Vec<&Table> = there[from..to].iter().collect();
    with_it.insert(at - from, table);
    let run = worth_joining(&with_it, full)
        .into_iter()
        .find(|run| run.contains(&(at - from)));
    // The run without `table` itself, which is not in `there`.
    Ok(run.map_or(&[], |run| &there[from + run.start..from + run.end - 1]))
}

/// The bytes of `below` a compaction of `table` would take along with it.
///
/// The test is the one `crate::compact` joins the level below by, bounds
/// inclusive at both ends, so this is what that merge will read. `below` is
/// a level under L0, whose tables are disjoint and in key order, so the ones
/// meeting `table` are a run found by two binary searches.
///
/// A bound that does not decode makes its caller count the whole level
/// below, which is the most it could be. It cannot happen to a database that
/// opened, as with [`l0_depth`].
fn overlap(table: &Table, below: &[Table]) -> Result<u64> {
    let (lo, hi) = (table.smallest_user_key()?, table.largest_user_key()?);
    let from = partition(below, |t| Ok(t.largest_user_key()? < lo))?;
    let to = partition(below, |t| Ok(t.smallest_user_key()? <= hi))?;
    Ok(below[from..to.max(from)].iter().map(|t| t.size).sum())
}

/// A table's range deletions as the picker weighs them: each stretch of keys
/// they cover, in key order, with the newest deletion over it.
///
/// A range-deletion block holds fragments, and a stretch that several
/// deletions cover is one fragment per deletion, stacked. Whether a key under
/// the stretch is deleted turns on the newest of them alone, so that is all
/// that is kept.
#[derive(Debug)]
pub(crate) struct Deletions {
    stretches: Vec<Stretch>,
}

/// Keys `start..end`, deleted at `newest` and every sequence number below it.
#[derive(Debug)]
struct Stretch {
    start: Vec<u8>,
    end: Vec<u8>,
    newest: u64,
}

impl Deletions {
    /// A table's, from its range deletions in the order its block holds them,
    /// or `None` if it has none.
    ///
    /// `None` too if they are not fragments in key order. No table roble or
    /// Pebble writes holds any other kind, and a table that did is better
    /// left where it is than reasoned about here.
    pub(crate) fn of(tombstones: &[Tombstone]) -> Option<Deletions> {
        let mut stretches: Vec<Stretch> = Vec::new();
        for t in tombstones {
            if let Some(last) = stretches.last_mut() {
                if t.start == last.start && t.end == last.end {
                    last.newest = last.newest.max(t.seq_num);
                    continue;
                }
                if t.start < last.end {
                    return None;
                }
            }
            if t.start >= t.end {
                return None;
            }
            stretches.push(Stretch {
                start: t.start.clone(),
                end: t.end.clone(),
                newest: t.seq_num,
            });
        }
        (!stretches.is_empty()).then_some(Deletions { stretches })
    }

    /// Its stretches in runs of ones that abut, each run with no gap in it.
    ///
    /// A table below can lie under a run without lying under any one stretch
    /// of it, which is how deletions made one after another, each over the
    /// next stretch of keys, come to meet.
    fn runs(&self) -> impl Iterator<Item = &[Stretch]> {
        self.stretches.chunk_by(|a, b| a.end == b.start)
    }
}

/// The tables under L0 that a range deletion in a level above them hides
/// entirely, as `(level, file number)` in level and key order — but none
/// that `claimed` says a compaction has.
///
/// Every key such a table holds is deleted, so no read of the version can
/// see any of it, and it can leave the version without being read or
/// rewritten: Pebble's delete-only compaction (`checkDeleteCompactionHints`
/// in `compaction.go`). The deletions weighed are those the store has learned
/// of its tables (`known`, [`Deletions`]), from the tables it wrote and the
/// ones it has opened since it opened, and only those of tables still in
/// the version, so a deletion that has since moved down weighs from where it
/// is now.
///
/// Two things Pebble checks are not checked here:
///
/// - **A snapshot.** Pebble's snapshot is a sequence number, and keeps the
///   keys it can see by keeping a compaction from dropping them. A roble
///   snapshot holds the version it was taken on, and the sweep keeps every
///   table that version names (§5, `crate::obsolete::Pinned`), so a table
///   this takes out of the current version is still there for any snapshot
///   that can see into it.
/// - **The oldest deletion of a run.** Pebble merges a table's abutting
///   deletions into one and requires a table below to be older than the
///   oldest of them. Deletions made one after another over the next stretch
///   of keys each time are the ones that abut, and keys written in between
///   are newer than the first, so that rule leaves exactly those keys'
///   tables in place. Here a table has to be older only than the newest
///   deletion over each stretch its keys lie in ([`hides`]).
pub(crate) fn hidden(
    version: &Version,
    known: &BTreeMap<u64, Deletions>,
    claimed: impl Fn(u64) -> bool,
) -> Result<Vec<(u32, u64)>> {
    let mut found = BTreeSet::new();
    // The last level holds nothing a deletion in it could hide below.
    for level in 0..NUM_LEVELS - 1 {
        for above in version.level(level) {
            let Some(deletions) = known.get(&above.file_num) else {
                continue;
            };
            for run in deletions.runs() {
                let (start, end) = (run[0].start.as_slice(), run[run.len() - 1].end.as_slice());
                // Each level below L0 holds disjoint tables in key order, so
                // the ones that could lie under the run start at or after its
                // start, and stop at the first starting at or past its end.
                for below in level + 1..NUM_LEVELS {
                    let tables = version.level(below);
                    let from = partition(tables, |t| Ok(t.smallest_user_key()? < start))?;
                    for table in &tables[from..] {
                        if table.smallest_user_key()? >= end {
                            break;
                        }
                        if !claimed(table.file_num) && hides(run, table)? {
                            found.insert((below, table.file_num));
                        }
                    }
                }
            }
        }
    }
    Ok(found.into_iter().collect())
}

/// Whether every key `table` holds lies under `run`, and is older than the
/// deletion over the stretch it lies in.
///
/// Under the run is from its first stretch's start up to but not including
/// its last one's end, which a table ending at the sentinel there ends
/// before: its own deletion was cut to end where the run does
/// ([`Table::largest_is_exclusive`]). The table's own deletions count among
/// what it holds, through its bounds and its sequence numbers, so a table
/// that was itself hiding something deeper is dropped only for a deletion
/// that hides the same keys and is newer.
fn hides(run: &[Stretch], table: &Table) -> Result<bool> {
    let lo = table.smallest_user_key()?;
    let hi = table.largest_user_key()?;
    let exclusive = table.largest_is_exclusive()?;
    let (start, end) = (run[0].start.as_slice(), run[run.len() - 1].end.as_slice());
    if lo < start || hi > end || (hi == end && !exclusive) {
        return Ok(false);
    }
    // The stretches the table's keys lie in: those ending past its first key
    // and starting at or before its last, or strictly before where its last
    // bound is the sentinel. A table under none holds nothing to hide.
    let mut under = false;
    for s in run.iter().filter(|s| {
        s.end.as_slice() > lo
            && (s.start.as_slice() < hi || (s.start.as_slice() == hi && !exclusive))
    }) {
        if s.newest <= table.largest_seq_num {
            return Ok(false);
        }
        under = true;
    }
    Ok(under)
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use roble_format::key::{self, Kind, SEQ_NUM_MAX};
    use roble_format::manifest::{NewTable, VersionEdit};

    use super::*;
    use crate::version::{BYTEWISE_COMPARER, VersionSet};

    fn deletion(start: &str, end: &str, seq_num: u64) -> Tombstone {
        Tombstone {
            start: start.as_bytes().to_vec(),
            end: end.as_bytes().to_vec(),
            seq_num,
        }
    }

    /// A table of keys `lo..=hi` at sequence numbers `seqs`, ending at the
    /// sentinel at `hi` when `sentinel` is set.
    fn table(file_num: u64, lo: &str, hi: &str, seqs: (u64, u64), sentinel: bool) -> NewTable {
        NewTable {
            level: 0,
            file_num,
            size: 100,
            smallest: key::encode(lo.as_bytes(), seqs.1, Kind::Set),
            largest: if sentinel {
                key::encode(hi.as_bytes(), SEQ_NUM_MAX, Kind::RangeDelete)
            } else {
                key::encode(hi.as_bytes(), seqs.0, Kind::Set)
            },
            smallest_seq_num: seqs.0,
            largest_seq_num: seqs.1,
            marked_for_compaction: false,
            creation_time: 0,
        }
    }

    /// What the version would hold for `t`.
    fn meta(t: &NewTable) -> Table {
        Table {
            file_num: t.file_num,
            size: t.size,
            smallest: t.smallest.clone(),
            largest: t.largest.clone(),
            smallest_seq_num: t.smallest_seq_num,
            largest_seq_num: t.largest_seq_num,
            marked_for_compaction: false,
            creation_time: 0,
        }
    }

    fn at(level: u32, mut t: NewTable) -> NewTable {
        t.level = level;
        t
    }

    fn version(tables: Vec<NewTable>) -> Version {
        let mut set = VersionSet {
            comparer_name: BYTEWISE_COMPARER.to_string(),
            min_unflushed_log_num: 0,
            next_file_num: 100,
            last_seq_num: 1000,
            version: Rc::new(Version::new()),
        };
        set.apply(&VersionEdit {
            new_tables: tables,
            ..VersionEdit::default()
        })
        .expect("apply");
        (*set.version).clone()
    }

    fn deletions(of: &[Tombstone]) -> Deletions {
        Deletions::of(of).expect("deletions")
    }

    fn known(of: &[(u64, &[Tombstone])]) -> BTreeMap<u64, Deletions> {
        of.iter().map(|(f, d)| (*f, deletions(d))).collect()
    }

    #[test]
    fn a_table_costs_something_to_keep_only_in_l1_and_only_if_written_again() {
        // Two tables of 100 bytes, 11 over 150 bytes of the level below and
        // 12 over none and old, so 11 goes first only if it costs more to
        // keep.
        let over = NewTable {
            size: 150,
            ..table(21, "a", "b", (0, 0), false)
        };
        let picked = |level, last| {
            let v = version(vec![
                at(level, table(11, "a", "c", (10, 60), false)),
                at(level, table(12, "n", "p", (1, 5), false)),
                at(level + 1, over.clone()),
            ]);
            inputs_at(&v, level, last)[0]
        };
        // 151 bytes of L1 for each 100 of L0, against 150 of L2 for its 100.
        let last = OutOfL0 {
            oldest: 40,
            l0: 100,
            l1: 151,
        };
        assert_eq!(picked(1, last), 11);
        assert_eq!(picked(1, OutOfL0 { l1: 150, ..last }), 12, "as much");
        assert_eq!(picked(1, OutOfL0::default()), 12, "nothing remembered");
        assert_eq!(picked(2, last), 12, "L0 is not compacted into L2");

        // It holds sequence numbers 10 to 60. Written again, it holds some
        // from before the last compaction and some that one took out of L0.
        assert_eq!(picked(1, OutOfL0 { oldest: 11, ..last }), 11);
        assert_eq!(picked(1, OutOfL0 { oldest: 10, ..last }), 12, "all new");
        assert_eq!(picked(1, OutOfL0 { oldest: 60, ..last }), 11);
        assert_eq!(picked(1, OutOfL0 { oldest: 61, ..last }), 12, "all old");
    }

    #[test]
    fn stacked_fragments_keep_the_newest_and_anything_but_fragments_is_left_out() {
        let d = deletions(&[
            deletion("a", "c", 9),
            deletion("a", "c", 4),
            deletion("c", "d", 2),
        ]);
        let newest: Vec<u64> = d.stretches.iter().map(|s| s.newest).collect();
        assert_eq!(newest, [9, 2]);
        assert!(Deletions::of(&[]).is_none(), "none at all");
        assert!(
            Deletions::of(&[deletion("a", "c", 9), deletion("b", "d", 4)]).is_none(),
            "overlapping and not stacked"
        );
        assert!(
            Deletions::of(&[deletion("c", "d", 9), deletion("a", "b", 4)]).is_none(),
            "out of key order"
        );
        assert!(Deletions::of(&[deletion("b", "b", 9)]).is_none(), "empty");
    }

    #[test]
    fn a_table_is_hidden_only_under_a_run_and_older_than_each_deletion_over_it() {
        // Two deletions made one after the other, the second over the keys
        // after the first's, and the keys `k3..` written between them.
        let d = deletions(&[deletion("k1", "k3", 50), deletion("k3", "k5", 80)]);
        let run = d.runs().next().expect("one run");
        assert_eq!(d.runs().count(), 1, "the two abut");
        let hides = |t: NewTable| hides(run, &meta(&t)).expect("hides");

        assert!(
            hides(table(1, "k1", "k2", (1, 10), false)),
            "under the first, older"
        );
        assert!(
            hides(table(1, "k3", "k4", (60, 70), false)),
            "under the second, newer than the first and older than the second"
        );
        assert!(
            hides(table(1, "k2", "k4", (1, 40), false)),
            "under both, older than both"
        );
        assert!(
            !hides(table(1, "k2", "k4", (1, 60), false)),
            "a key under the first is newer than it"
        );
        assert!(
            !hides(table(1, "k0", "k2", (1, 10), false)),
            "starts before the run"
        );
        assert!(
            !hides(table(1, "k3", "k5", (60, 70), false)),
            "holds a key at the run's end, which is outside it"
        );
        assert!(
            hides(table(1, "k3", "k5", (60, 70), true)),
            "ends at the sentinel there, before the end"
        );
        assert!(
            !hides(table(1, "k1", "k2", (1, 50), false)),
            "as new as the deletion is not older"
        );
    }

    #[test]
    fn the_levels_below_a_deletion_lose_what_it_hides_and_nothing_else() {
        // L0 holds the deletions, L1 and L2 the tables under them. A gap
        // between `k4` and `k5` splits the deletions into two runs.
        let v = version(vec![
            at(0, table(10, "k1", "k9", (90, 95), true)),
            at(1, table(11, "k1", "k2", (1, 10), false)),
            at(1, table(12, "k3", "k6", (1, 10), false)),
            at(1, table(13, "k7", "k8", (1, 10), false)),
            at(2, table(21, "k1", "k3", (1, 5), false)),
            at(2, table(22, "k5", "k5", (1, 5), false)),
            at(2, table(23, "k8", "k9", (1, 5), false)),
        ]);
        let gapped: &[Tombstone] = &[deletion("k1", "k4", 90), deletion("k5", "k9", 95)];
        let found = hidden(&v, &known(&[(10, gapped)]), |_| false).expect("hidden");
        // 12 spans the gap, and 23 holds `k9`, the second run's end.
        assert_eq!(found, [(1, 11), (1, 13), (2, 21), (2, 22)]);

        // Claimed tables stay, and the tables a deletion's own level holds
        // are not below it.
        let found = hidden(&v, &known(&[(10, gapped)]), |f| f == 13).expect("hidden");
        assert_eq!(found, [(1, 11), (2, 21), (2, 22)]);
        let in_l1: &[Tombstone] = &[deletion("k1", "k4", 90)];
        let found = hidden(&v, &known(&[(11, in_l1)]), |_| false).expect("hidden");
        assert_eq!(found, [(2, 21)], "only the levels below 11's");
    }

    /// A table of one key, at one sequence number.
    fn of(file_num: u64, key: &str, size: u64, seq_num: u64) -> Table {
        let table = table(file_num, key, key, (seq_num, seq_num), false);
        Table {
            size,
            ..meta(&table)
        }
    }

    /// Which of a stretch of tables of these sizes, each newer than the one
    /// before it, are worth writing again as one, where a full table is 400:
    /// the sizes of each run.
    fn joined(sizes: &[u64]) -> Vec<&[u64]> {
        let tables: Vec<Table> = (1..).zip(sizes).map(|(n, s)| of(n, "k", *s, n)).collect();
        let tables: Vec<&Table> = tables.iter().collect();
        let runs = worth_joining(&tables, 400).into_iter();
        runs.map(|run| &sizes[run]).collect()
    }

    #[test]
    fn small_tables_are_worth_joining_once_they_about_fill_a_table() {
        assert_eq!(joined(&[75, 75, 75, 74]), Vec::<&[u64]>::new());
        assert_eq!(joined(&[75, 75, 75, 75]), [[75; 4]]);
        // A quarter of a full table is not small, and none beside it is worth
        // writing with it. It parts those on either side of it.
        assert_eq!(joined(&[100, 100, 100, 100]), Vec::<&[u64]>::new());
        assert_eq!(joined(&[75, 75, 100, 75, 75]), Vec::<&[u64]>::new());
        let apart = [90, 90, 90, 90, 350, 80, 80, 80, 80];
        assert_eq!(joined(&apart), [&apart[..4], &apart[5..]]);
    }

    #[test]
    fn tiny_tables_are_worth_joining_at_eight_times_the_largest() {
        assert_eq!(joined(&[2; 7]), Vec::<&[u64]>::new());
        assert_eq!(joined(&[2; 8]), [[2; 8]]);
        // What the last ones became is too large to be written again for
        // these few, and they wait for more of them.
        assert_eq!(joined(&[16, 16, 2, 2, 2]), Vec::<&[u64]>::new());
        let more = [16, 16, 2, 2, 2, 2, 2, 2, 2, 2];
        assert_eq!(joined(&more), [&more[2..]]);
        // Until there are eight of those too.
        let most = [[16; 7].as_slice(), &[2; 8]].concat();
        assert_eq!(joined(&most), [&most[..]]);
    }

    #[test]
    fn no_more_than_a_few_tables_are_joined_at_once() {
        assert_eq!(joined(&[2; MOST]), [[2; MOST]]);
        assert_eq!(joined(&[2; 100]), [[2; 25]; 4]);
        // Each half is weighed by itself. The large one of the first is not
        // worth writing again with the few that are left beside it.
        let uneven = [[90].as_slice(), &[2; 59]].concat();
        assert_eq!(joined(&uneven), [&uneven[1..30], &uneven[30..]]);
    }

    #[test]
    fn small_tables_are_worth_joining_only_where_each_is_newer_than_the_last() {
        // Where each run starts and ends, of tables of these ages.
        let joined = |ages: &[u64]| -> Vec<(usize, usize)> {
            let tables: Vec<Table> = ages.iter().map(|age| of(1, "k", 90, *age)).collect();
            let tables: Vec<&Table> = tables.iter().collect();
            let runs = worth_joining(&tables, 400).into_iter();
            runs.map(|run| (run.start, run.end)).collect()
        };
        assert_eq!(joined(&[1, 2, 3, 4, 5, 6, 7, 8]), [(0, 8)]);
        // Two sets of keys that grow, one after the other.
        assert_eq!(joined(&[2, 4, 6, 8, 1, 3, 5, 7]), [(0, 4), (4, 8)]);
        // One that grows, where the keys beside it came in no order.
        assert_eq!(joined(&[9, 2, 1, 3, 4, 5, 6, 0]), [(2, 7)]);
        assert_eq!(joined(&[4, 8, 1, 5, 7, 2, 6, 3]), []);
    }

    #[test]
    fn a_table_lands_beside_the_small_ones_it_is_worth_writing_with() {
        // `f` to `i`, with a large table on either side and more small ones
        // past those.
        let there = [
            of(1, "a", 90, 10),
            of(2, "b", 300, 20),
            of(3, "f", 60, 30),
            of(4, "g", 60, 40),
            of(5, "h", 60, 50),
            of(6, "i", 60, 60),
            of(7, "k", 300, 70),
            of(8, "l", 90, 80),
        ];
        let beside = |key: &str, size: u64, age: u64| -> Vec<u64> {
            let landed = landing_beside(&of(9, key, size, age), &there, 400).expect("bounds");
            landed.iter().map(|t| t.file_num).collect()
        };
        for (key, age) in [("e", 25), ("f+", 35), ("h+", 55), ("j", 65)] {
            assert_eq!(beside(key, 60, age), [3, 4, 5, 6], "at {key}");
        }
        assert_eq!(beside("g+", 50, 45), [0u64; 0], "not enough yet");
        assert_eq!(beside("g+", 100, 45), [0u64; 0], "not small itself");
        assert_eq!(beside("g+", 60, 99), [0u64; 0], "newer than the next");
        assert_eq!(beside("a+", 60, 15), [0u64; 0], "one small one beside it");
        assert_eq!(beside("z", 60, 90), [0u64; 0], "after them all");
    }
}
