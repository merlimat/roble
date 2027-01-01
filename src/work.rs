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

//! Pacing a long job so the thread it runs on stays usable (§9).
//!
//! Two jobs are long enough to need it, and both run on the owning thread:
//! the merge a compaction runs, and the walk of the memtable a flush writes
//! out. One that held the thread from its first key to its last would stop
//! every read and every write on that core for as long as it took — which is
//! the objection to doing either cooperatively, and the answer is to make
//! them cooperative in fact and not only in name: do a slice, hand the
//! executor back, resume.
//!
//! **A unit is work, not time.** The pacer counts entries, not milliseconds,
//! because §10 keeps a store off the clock, and a job that yielded on a timer
//! would stop a seeded run replaying. Counting
//! what was done gives the same slices every run, on every machine. A large
//! value counts as more than one entry ([`entry`]), since what it takes to
//! compress and checksum it is work too, and a table's filter, which can only
//! be built once its last key is in, is built in slices of its own
//! ([`build_filter`]).
//!
//! Yielding is not free — it is a wake and a trip back through the executor —
//! so the unit is large enough that the trip is noise against the merging
//! either side of it, and small enough that nothing waits long. What it is
//! *not* is a guarantee: a unit takes as long as its work takes, which on a
//! slow or busy core is several times what it is on a fast one. The number a
//! caller can set is the lever for that.

use std::future::poll_fn;
use std::task::Poll;

use roble_format::sst::TableWriter;

/// How many entries a merge, or the walk of a memtable, gets through before
/// it offers the thread back.
///
/// Measured on one core of an Apple M-series machine, a merge of 64-byte
/// values gets through 512 entries in about 85 us of CPU, and 4,096 of them
/// took 0.65 ms. On a busy 2-vCPU x86 server those 4,096 took 4 to 8 ms.
/// Compressing the output is the largest part of it. Yielding eight times as
/// often made no difference to what a whole merge costs that could be
/// measured.
///
/// This is how long a task that is ready to run waits. How long a completed
/// I/O does is up to the runtime as well: compio-executor 0.1.5 runs up to 61
/// slices before it polls the driver, which hides the unit from an I/O
/// altogether, and 0.1.4 does with more than one merge on the thread
/// (DESIGN.md §9).
pub const COMPACTION_UNIT: u64 = 512;

/// How many bytes of key and value cost a merge about what an entry does
/// before its bytes are counted.
///
/// Measured with values of 64 bytes to 4 KiB: about 150 ns an entry, and
/// another 0.2 ns for each byte of it that is compressed and checksummed.
const ENTRY_BYTES: usize = 512;

/// How many keys go into a filter in about the time a merge takes over one
/// entry, on the low side: 3 ns a key against 150 ns.
const FILTER_KEYS: u64 = 32;

/// What an entry with `bytes` of key and value counts for: one, and one more
/// for each [`ENTRY_BYTES`] of it.
///
/// So a unit is a number of entries while they are small, and is bounded in
/// bytes when they are not.
pub(crate) fn entry(bytes: usize) -> u64 {
    1 + (bytes / ENTRY_BYTES) as u64
}

/// Counts work done, and yields each time a unit of it is.
pub(crate) struct Pacer {
    unit: u64,
    done: u64,
}

impl Pacer {
    /// A pacer that yields every `unit` of work, or never when `unit` is
    /// zero — which is what a caller asks for by setting it so.
    pub(crate) fn new(unit: u64) -> Self {
        Pacer { unit, done: 0 }
    }

    /// Takes account of one more piece of work, and says whether a unit is
    /// up. For a caller that has something to put down before it yields.
    pub(crate) fn count(&mut self, work: u64) -> bool {
        self.done += work;
        let up = self.unit != 0 && self.done >= self.unit;
        if up {
            self.done = 0;
        }
        up
    }

    /// Takes account of one more piece of work, yielding if a unit is up.
    pub(crate) async fn did(&mut self, work: u64) {
        if self.count(work) {
            yield_now().await;
        }
    }
}

/// Builds the filter of a table whose last entry is in, a slice at a time.
///
/// Left to `TableWriter::finish` it is one piece of work that grows with the
/// table: 0.3 ms for the 100,000 small records of an 8 MiB table, and 7 ms
/// for the million of a deep level's.
pub(crate) async fn build_filter(writer: &mut TableWriter, pacer: &mut Pacer) {
    if pacer.unit == 0 {
        return;
    }
    let keys = usize::try_from(pacer.unit.saturating_mul(FILTER_KEYS)).unwrap_or(usize::MAX);
    while writer.build_filter(keys) {
        pacer.did(pacer.unit).await;
    }
}

/// Hands the executor back, to be woken straight away.
///
/// A ready task behind this one gets its turn before this one resumes, which
/// is the whole of "cooperative". Written out rather than taken from a
/// runtime crate because compio has none and the whole of it is four lines.
pub(crate) async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        // Woken before returning `Pending`, so the executor runs whatever is
        // ready and then comes back here rather than parking.
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}
