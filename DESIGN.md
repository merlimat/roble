# roble — design

> Status: **M1, M2 and M3 are complete, and M4 has started.** This document fixes
> the compatibility target (§3), the decisions that differ from encina's (§4),
> and the order the work goes in (§13).
>
> **M1, the format crate.** `roble-format` encodes and decodes Pebble's files,
> each structure pinned against Go Pebble rather than against a reading of it:
> sstables both ways, range deletions, the bloom filter bit-for-bit,
> value-block resolution, none/Snappy/Zstd and both checksums, the batch
> representation byte-for-byte, record framing in both wire formats, version
> edits, and the file and marker names. `roble sst dump` and `roble manifest
> dump` print them.
>
> **M2, reading.** The env, filesystem and disk of §10, with a compio
> implementation and an in-memory one that can fail or crash at any single
> operation. `open`, which reads a database directory — its markers, its
> MANIFEST replayed into a version — and refuses one it cannot read whole (§6).
> Seeking inside a table: internal-key ordering, a block cursor that searches
> the restart array and steps either way without borrowing its block, and index
> descent through one or two levels. The table and block caches of §8, shared
> per thread, so a table is opened once and a block fetched once. And over all
> of it, `get` with the five comparisons of §6 and `scan` in both directions,
> bounded, with point deletes and range tombstones applied.
>
> Each is judged against Go Pebble: whole databases under `tests/golden/` that
> Pebble's own reader describes, seek probes and read probes and scan walks
> that Pebble answers and roble has to reproduce exactly.
>
> **M3, writing**, has started with the **memtable**: a skiplist over an arena,
> keyed by internal key, its links indices rather than pointers so the
> structure needs no `unsafe`, its shape a function of a seed so a run replays
> (§9). This is the first thing roble writes, and so the first place §12's
> model-based tests against a `BTreeMap` are worth having: the oracle is only
> interesting because a skiplist reaches the same answer by a different route.
>
> It takes a **batch**: entry `i` of a batch committed at `s` gets `s + i`,
> which is what makes a later write in the same batch win, and range deletions
> go to a list of their own rather than among the point keys. `write` applies
> one, and **`get` and `scan` see what it wrote** — shadowing a table's older
> value, hiding it with a delete, covering it with a range tombstone.
>
> A scan is a snapshot, and cheaply: it records the sequence number it began
> at and ignores anything above. A write during a scan takes a higher number
> and is invisible to it, with nothing copied and nothing reference-counted.
>
> And the **WAL**: `write(batch, sync)` frames the batch into the log, syncs
> it when asked and only then applies it to the memtable, so nothing is
> readable that is not recoverable. `open` replays the logs the version edits
> leave unflushed, taking each batch's own sequence number, cuts the last log
> where the replay stopped, and carries on writing there.
>
> And **flush**: the memtable written out as a table, the table and the log
> that follows it made durable, and then a version edit appended to the
> MANIFEST — after which the table is the database's and the old log is
> retired. **Collecting what the database no longer refers to** closes that
> last step: a flush deletes the log it replaced, and an open deletes the
> table an interrupted flush left behind. Nothing else goes, and a name roble
> cannot parse is never touched.
>
> And **rotation**, which keeps the MANIFEST from being the thing a reopen
> waits on: past 128 MiB a flush starts a fresh one holding a single snapshot
> edit of the whole version, then moves `marker.manifest.*` to it. The marker
> is the one-way door, and it moves last — the new MANIFEST is a file nothing
> refers to until it does, and the old MANIFEST and the old marker are
> obsolete the moment it has.
>
> And **indexed batches**, which Oxia reads back through themselves before
> committing (§6), so this is not optional. A batch has no sequence numbers
> while it is being built — those are handed out at commit — so each of its
> entries stands in at `SEQ_NUM_BATCH | i`, Pebble's `SeqNumBatchBit`: above
> every number a committed entry can hold, and ascending in the order the
> entries were written. The merge then needs no special case at all, and the
> one rule added is that a number carrying that bit is visible to the scan
> reading through it. The index is a memtable like any other, so the batch is
> a merge source like any other.
>
> And **the WAL off**, which is not an absence but a different place for
> durability to come from, and the configuration Oxia runs: a write reaches
> the memtable and nothing else, `flush` is the only promise the store makes,
> and a `sync` is refused rather than ignored. A log already holding records
> is still replayed, because those writes were acknowledged whatever this
> store has since been told.
>
> Six gates hold it up. **A crash replays** to the last synced write with the
> WAL on, and **to the last flush with it off** — both tested, since the
> second is the one Oxia runs. **Go Pebble replays the log roble wrote**,
> when nothing has been flushed, so every key it finds came out of the log.
> **Go Pebble reads the table roble wrote, through the MANIFEST roble
> appended**, when the same writes have been flushed — the MANIFEST's
> `min_unflushed_log_num` has moved past roble's log by then, so Pebble does
> not replay it and the keys can only have come from the table. **That closes
> M3's round trip.** **Go Pebble reads a database through a MANIFEST roble
> wrote from nothing**, after a rotation. **Go Pebble reads what roble wrote
> with the WAL off**, where the table and the MANIFEST edit are the only
> things that happened. And the last guards the deletions: **Go Pebble reads
> a database roble has deleted from**, after roble opens one and does nothing
> but collect.
>
> **M4, compaction**, has started with the **merge**: tables of one level
> compacted into the level below, pulling in every table there whose range
> they meet, keeping the newest version of each key and dropping the rest.
> Three things may go — a superseded version, a key a newer range tombstone
> covers, and a deletion with nothing left below it to hide — and the third
> is the one that resurrects keys when it is wrong, so it asks the version
> rather than reading the level number. Overlapping tombstones are fragmented
> into the shape a range-deletion block holds, and the output is **split at a
> target file size** — which is what puts a range deletion across a boundary,
> clipped so that the table before it ends at the **exclusive sentinel** and
> the table after begins at that very user key. Two tables of one level may
> meet at a key without overlapping, and roble's own overlap check had been
> reading the bound as inclusive and so would have refused a database Pebble
> wrote. **Go Pebble reads tables roble compacted out of others, meeting at
> exclusive bounds.**
>
> And the **picker**: every level scored against what it is allowed to hold —
> L0 by table count, the rest by bytes — and the worst offender compacted into
> the level below, ties going to the level nearest L0. It reads no clock and
> draws no random number, because a seeded run has to replay (§10), and the
> score is a fraction compared by cross-multiplication rather than a float,
> because making the same decision twice is the whole of its job. **Go Pebble
> reads a database roble spread across levels by itself.**
>
> And a compaction is **cooperative in fact**: it merges a slice, hands the
> executor back and resumes, so a merge of a million keys is a million keys'
> worth of work rather than a million keys' worth of waiting for everything
> else on the core. The slice is counted in entries rather than milliseconds,
> because a job that yielded on a timer would stop a seeded run replaying.
>
> And **metrics**, through OpenTelemetry with [nanometer] handles, as encina
> does: a store creates them when it opens and records nothing at all without
> a meter provider. Writes, lookups, scans, flushes, compactions, what each
> level holds and what the directory takes on disk, with the two counters a
> write amplification needs. [METRICS.md](METRICS.md) lists them, and what is
> still owed: the caches' usage, disk I/O, an estimate of the records held,
> and the two write stalls, which arrive with the waiting they count.
>
> [nanometer]: https://docs.rs/nanometer
>
> How each claim is held up: `compat/sst-roundtrip` has Go Pebble read every
> table roble writes; `harness/golden-sst` and `harness/record-files` go the
> other way, the latter with a real WAL and MANIFEST; `harness/batch-repr`
> compares batch bytes. The golden corpus also holds a table roble must
> **refuse**, so the refusals of §3 are exercised rather than asserted. The
> one part with no Go counterpart is the dump commands' own presentation, and
> their tests check only that they add nothing to what is pinned (§13).

roble is an embedded, ordered key-value store for Rust, built on the
[compio](https://github.com/compio-rs/compio) completion-based runtime. It is a
log-structured merge tree whose on-disk files and whose operations are
compatible with [Pebble](https://github.com/cockroachdb/pebble), so that a
Pebble database and a roble database are the same database.

Its first user is a Rust implementation of [Oxia](https://github.com/oxia-db/oxia)'s
data server, where it replaces Pebble behind the `kvstore.KV` interface. roble
takes encina's approach to threads and I/O — one `!Send` store per thread, its
own cache, all I/O through a trait the caller can implement — and applies it to
someone else's file format.

## 1. Workload

Read from `oxia-db/oxia` at `oxiad/dataserver/database/kvstore/`, which is the
contract roble has to meet.

| Aspect | Shape |
|---|---|
| Keys / values | Keys are byte strings: Oxia's `compare.Encoder` encodes a user key so that bytewise order gives its hierarchical, `/`-aware order. Values are protobuf records, mostly a few hundred bytes. |
| Writes | One batch per replicated write, applied atomically: `Put`, `Delete`, `DeleteRange`. A batch is read back through itself before it commits, so batches are indexed (§6). |
| Reads | Point lookups, and lookups under a comparison: floor, ceiling, lower, higher. Forward and reverse range scans. Prefix iteration that also reads the keys outside the prefix, by seeking. |
| Deletes | Point deletes, and `DeleteRange` over key ranges. |
| Shape of a node | Hundreds of shards per process, one store per (namespace, shard), all sharing one block cache. Memtables are 4 MiB, blocks 16 KiB, bloom filters 10 bits per key. |
| Durability | **Oxia disables Pebble's WAL** (`DisableWAL: !UseWAL` in `kv_pebble.go`: "WAL is kept outside the KV store"). Oxia's replication log is the source of truth; the store need only be durable at `Flush()`, and Oxia replays everything after that. `SyncData` decides whether a commit syncs, for every commit alike. roble takes both as one store setting: `Wal::Synced` by default, and `Wal::Off` is what Oxia sets (§4). |
| Snapshots | `db.Checkpoint(dir)`, whose files are streamed to a follower in 1 MiB chunks and written straight into a fresh database directory, which is then opened. |
| Compression | L0 uncompressed, L1 and below Snappy. No merge operator. |
| Key-encoding conversion | Oxia converts a database to the configured key encoding inside `pebble.Open`, writing the new one with 64 KiB blocks and `GoodCompression`, and leaves an `oxia-key-encoding-format` marker in the database directory — a file Pebble knows nothing about, which `Checkpoint` output then also carries (§3, §12). |

Three consequences shape everything below. First, **snapshots move raw files
between implementations**, so file-format compatibility is a correctness
requirement for a mixed Go/Rust cluster, not a migration convenience. Second,
**Oxia's data path runs without a WAL**, so running without one has to be a
first-class configuration rather than a degraded mode — which is not the same as
roble not having a WAL at all (§4). Third, **the files in a live database were
not all written by the current configuration**: a converted database holds
64 KiB blocks and a compression profile that the steady-state options never
produce, which is why §3 separates what roble reads from what it writes.

## 2. Why compatibility, and what it costs

An LSM is not obviously the right structure for this workload — encina's
copy-on-write B+tree would serve it well, and §2 of encina's design says why.
roble is an LSM because *the files must be Pebble's*, and that decides the
structure. The data structure is a consequence of the compatibility
requirement, not a conclusion about the workload.

What compatibility buys:

- **An existing cluster upgrades in place.** A Rust data server opens the
  database a Go one left behind, with no export, no dual write and no downtime.
- **A mixed cluster works.** Oxia moves a shard by checkpointing it and
  streaming the files; a Go leader can seed a Rust follower and the reverse.
- **The way back stays open.** If roble is wrong about something, Go Pebble can
  open the database and serve it.
- **Existing tooling works.** The `pebble` command inspects roble's files, which
  is also how roble's own tests are judged (§12).

What it costs, stated plainly:

- **The format is someone else's, and it moves.** Pebble ratchets format major
  versions; each one may add a structure roble would have to implement.
- **Bug-for-bug fidelity is the bar for reads.** Writing files Go Pebble accepts
  is the easier half. Reading every file Go Pebble might have written — value
  blocks, two-level indexes, obsolete-key bits, four compression algorithms,
  recycled logs — is the harder one, and a gap shows up as a corruption error on
  a follower, far from its cause. Narrowing what roble *writes* (§3) cuts the
  work; it does not cut this.
- **Some of roble's preferences are not available.** It cannot choose a node
  format that suits its data, as encina does, nor skip a bloom filter it doesn't
  want, without writing files Go Pebble reads differently.

The pin in §3 is what makes this bounded rather than open-ended.

## 3. The compatibility target

roble targets exactly what Oxia asks Pebble for, and refuses the rest.

| Item | Value | From |
|---|---|---|
| Pebble | `github.com/cockroachdb/pebble/v2` v2.1.7 | `oxiad/go.mod` |
| Format major version | `FormatVirtualSSTables` | `kv_pebble.go` |
| Max table format | **Pebblev4** — row-oriented blocks, value blocks, `DELSIZED` tombstones, range keys, virtual sstables. What the format permits, not what roble implements: the table below says which of these it declines | `FormatMajorVersion.MaxTableFormat` |
| Comparer | `leveldb.BytewiseComparator` | default; Oxia sets none for new databases |
| Merger | `pebble.concatenate`, unused | no merge operator is configured |
| Block size | 16 KiB | `kv_pebble.go` |
| Filter | `rocksdb.BuiltinBloomFilter`, 10 bits per key | `bloom.FilterPolicy(10)` |
| Compression, steady state | none (L0) and Snappy (L1+) | `kv_pebble.go` |
| Compression, converted databases | none (L0) and `GoodCompression` (L1+), which at this pin means **Zstd data blocks and Snappy index blocks when the converting node is arm64, and all Snappy otherwise** — because `GoodCompression` embeds `fastestCompression`, that is MinLZ off arm64, and Pebble downgrades a MinLZ-using profile to Snappy whole below Pebblev6 (§3). So the file still depends on the writer's CPU, just not in the way the profile reads | `kv_pebble_formats.go` |
| Block size, converted databases | 64 KiB | `kv_pebble_formats.go` |

**Not in the target**, because the pin excludes them: columnar blocks
(Pebblev5), the footer checksum and blob value handles (Pebblev6), footer
attributes (Pebblev7), WAL sync chunks (`FormatWALSyncChunks`, above the pin, so
a log at the pin uses recyclable chunks), WAL failover to a secondary directory,
disaggregated or shared storage, and **MinLZ**, which Pebblev6 introduces and
which Pebble will not write below it (see the compression note below).

roble refuses a database whose format major version is above its pin, and a
table whose format is above Pebblev4, with a clear error rather than a partial
read. **Treat the pin as part of roble's public contract**: if Oxia raises it,
that is a roble release, not a configuration change.

### What roble reads, writes and refuses

The rule: **roble reads what an Oxia database can contain, and writes the
narrowest set of structures Go Pebble accepts.** Where a structure cannot appear
in such a database, roble refuses it rather than carrying a read path for it —
except where reading costs a couple of match arms and refusing would cost a live
shard, which is the case for `SINGLEDEL` and `DELSIZED`.

| Structure | Read | Write |
|---|---|---|
| sstable, Pebblev4 down to Pebblev1 | yes | Pebblev4 only |
| In-place value prefix byte on `SET` (Pebblev3+) | yes | yes |
| Two-level index blocks | yes | **no**; one index block, however long |
| Value blocks and value handles | yes | **no** |
| Range-deletion blocks, v2 (`rocksdb.range_del2`) | yes | yes |
| Range-deletion blocks, v1 (`rocksdb.range_del`) | **error** | never written |
| Bloom filter blocks (full key, bytewise `Split`) | yes | yes |
| The Pebblev4 obsolete bit | yes, honoured | **never set** |
| Block properties | yes, unknown collectors skipped | the minimum Go accepts (M1) |
| `SINGLEDEL`, `DELSIZED` | yes | never created; a compaction carries one Pebble wrote, a `SINGLEDEL` over an older version as `DELETE` |
| MANIFEST version edits | yes | yes |
| `marker.manifest.*`, `marker.format-version.*` | yes | yes |
| `OPTIONS-*`, `LOCK`, file naming, obsolete-file deletion | yes | yes |
| WAL records and batch repr | yes | yes, recyclable chunks |
| Checkpoint directories | yes | yes |
| Files roble does not recognise | left alone, never deleted | never written |
| Range-key blocks (set, unset, delete) | **error** | never written |
| Virtual sstables (a file entry over part of a backing file) | **error** | never written |
| A comparer other than `leveldb.BytewiseComparator` | **error** | never written |
| MERGE keys | error | never written |
| Columnar blocks, blob files | error | never written |
| WAL failover segments (`NNNNNN-NNN.log`) | error | never written |

**Why range keys, virtual sstables and the legacy comparer are refused rather
than read.** Oxia creates none of them, so a file holding one means an
assumption has broken, and a loud error is worth more than a best-effort read.

- **Range keys.** Oxia calls no range-key API anywhere in the repository.
  Refusing them takes the range-key iterator out of the read path entirely
  (§5, §6), which is the largest single saving on this list.
- **Virtual sstables.** Only `Excise` and `IngestAndExcise` create one, and Oxia
  calls neither; the shard split streams a snapshot the child filters by hash
  range, rather than excising (`SHARD_SPLIT_DESIGN.md`). The MANIFEST reader
  still parses backing-table entries far enough to recognise one and refuse it.
- **`oxia-slash-spans`.** Every Oxia from 0.15 on converts the database when it
  opens it, so a Rust server does not meet an unconverted one. roble asserts the
  comparer name and refuses anything else. That also removes a trap: a bloom
  filter is built over `Comparer.Split(key)`, and `oxia-slash-spans` sets `Split`
  to return 0 where bytewise returns `len(key)` — mixing the two gives a silent
  "not found" for a key that is really there.

**Why the write side is narrower.** Writing a structure means getting it right
or corrupting a Go reader; reading one means getting it right or failing loudly.

- **No value blocks.** Pebble sends a value to one when
  `setHasSamePrefix && valueLen > 0`, where the prefix is `key[:Split(key)]` —
  under bytewise, the whole user key. So a value block appears only where the
  same user key repeats within one output table, which takes an open snapshot
  keeping an older version alive. Rare in Oxia, and never necessary to write.
- **The obsolete bit is never set.** It is an optimization that lets a reader
  skip a key; set it wrongly and Go Pebble skips a live one — wrong results, in
  the other implementation, with no corruption error anywhere. Always-zero is
  correct and legal.
- **No two-level index.** Every table gets a single-level index, one block
  however long, which is valid Pebble at any size. Pebble partitions its index
  once it outgrows `IndexBlockSize`, which defaults to the block size, 16 KiB,
  and Oxia sets neither. A deep table does outgrow it: Oxia leaves
  `TargetFileSizes` at Pebble's default, 2 MiB at L0 and doubling per level, so
  an L6 table runs to 128 MiB, and with the bench's keys its index is 0.46 MiB
  uncompressed and 1.3 to 3.8 MiB under Snappy, where Pebble would write 29 to
  238 partitions. Partitions would buy roble nothing, because its table reader
  fetches every one when it opens a table and flattens them into the one index
  the table cache holds (§8). A two-level file would cost it a read per
  partition at open and save none. Partitions pay only for a reader that loads
  them as it needs them: Go Pebble after a rollback, or a roble reader built
  the same way, which is the change to make before writing them.
- **The value prefix byte is block decoding, not a value-block detail.** In a
  Pebblev3+ table every `SET` value is one prefix byte followed by the value,
  value block or not. A Pebblev2 table has no such byte, so the reader branches
  on table format — and that is why reading the older formats stays in, since a
  long-lived database keeps them in its deep levels.

Compression: roble reads and writes none, Snappy and **Zstd**. It writes them as
Pebble's `NoCompression`, `SnappyCompression` and `ZstdCompression` profiles do
at Pebblev4 (`sstable/layout.go`): data and index blocks compressed, the
filter, range-deletion, properties and metaindex blocks never; a block that
compression shrank by less than 12% stored as built (`MinReductionPercent`);
and the profile name, `Snappy` or `ZSTD`, in `rocksdb.compression`. Go Pebble
reads both back entry for entry (`compat/sst-roundtrip`'s `snappy` and `zstd`
fixtures, each a mix of compressed and as-built blocks).
The block indicator is RocksDB's numbering, not Pebble's internal `Algorithm`
enum: zstd is **7** and MinLZ is 8, while 2 to 6 are zlib, bzip2, lz4, lz4hc and
xpress, which Pebble never writes. Reading 2 as zstd — the obvious guess, since
`internal/compression`'s own enum does number Zstd 2 — gets every Zstd block
wrong.

A Zstd block is `uvarint(uncompressed_len)` followed by a standard Zstd frame
(`internal/compression/zstd_nocgo.go`), RocksDB's convention, which Pebble
keeps. A bare frame would decode happily with a stock reader, so this is a
detail that only fails on real files. roble decodes through libzstd (the `zstd`
crate), into a buffer sized from the prefix, as Pebble's own `DecompressInto`
does, and encodes through it too. It used `ruzstd` to decode until it had to
write Zstd: ruzstd's encoder implements only its fastest level, which is not
the Zstd Pebble writes, and a measurement of Zstd against Snappy wants the
real thing on both sides.

**MinLZ is refused, because it cannot occur at the pin.** Pebble checks whether
the table format supports the compression profile and, below Pebblev6, replaces
the *whole profile* with Snappy — not just the MinLZ part
(`sstable/options.go`: `tableFormatSupportsCompressionProfile`, called from
`ensureDefaults`). Measured at Pebblev4, writing with each profile:

| Profile asked for | Data blocks | Index blocks |
|---|---|---|
| `NoCompression` | none | none |
| `SnappyCompression` | snappy | snappy |
| `ZstdCompression` | zstd | zstd |
| `MinLZCompression` | **snappy** | **snappy** |
| `GoodCompression`, arm64 | **zstd** (one snappy, adaptive) | **snappy** |
| `FastCompression`, arm64 | snappy | snappy |

So Oxia's conversion profile (§1) yields Zstd data blocks and Snappy index
blocks when the converting node is arm64, and all-Snappy when it is anything
else, because there `GoodCompression` embeds MinLZ and is therefore downgraded
whole. Either way no MinLZ block reaches a table at this pin, and a table that
holds one was written by something outside the target (§3).

`compat/minlz` stays. It is cheap, it is a genuine cross-implementation check,
and MinLZ becomes live the moment the pin moves to Pebblev6 — at which point the
`minlz` crate is already known good: 12 payloads at both levels, 24 pairs
decoding byte-for-byte, 588 malformed inputs erroring without a panic. What it
does *not* do is gate M2, which is what this document previously claimed.
**roble's default is Oxia's configuration** (§1): L0 uncompressed, L1 and
below Snappy. `Options::compression` sets what a compaction writes, L1 and
below — none, Snappy, or Zstd at a level; a flush writes L0 uncompressed
whatever it says. §14 has the measurements behind the choice.

### The normative reference

Pebble's Go source at the pinned tag is the specification; there is no other.
Each module of the format crate names the Go file and symbol it implements, so a
reader can check it, and so a Pebble upgrade has a list of things to re-read.
The anchors that matter most:

| roble | Pebble at v2.1.7 |
|---|---|
| internal keys, kinds, trailers | `internal/base/internal.go` — `InternalKeyKind*`, `InternalTrailerLen = 8` |
| footer | `sstable/table.go` — `rocksDBFooterLen` (53 bytes), `pebbleDBMagic` |
| table formats | `sstable/format.go` — the (magic, version) tuple per format |
| block trailer | `sstable/block` — `TrailerLen = 5`: one compression byte, four checksum bytes |
| format major versions | `format_major_version.go` — `MaxTableFormat` |
| version edits | `internal/manifest/version_edit.go` |
| markers | `internal/base` and `vfs/atomicfs` |
| batch repr | `batchrepr` — 8-byte sequence number, 4-byte count, then entries |
| log records | `record/record.go` — 32 KiB blocks; three wire formats, `legacyHeaderSize = 7` (the MANIFEST), `recyclableHeaderSize = 11`, the extra four bytes being the log number (the WAL at the pin), and `walSyncHeaderSize = 19` (above the pin, refused) |
| bloom filter | `bloom/bloom.go` — RocksDB's full-file filter: 64-byte lines, then one probe-count byte and a u32 line count. Its hash folds the trailing one to three bytes in **sign-extended**, `uint32(int8(b))`, to match RocksDB; unsigned gives different bits for any key whose tail is ≥ 0x80 |
| metaindex names | `sstable/table.go` — `rocksdb.properties`, `rocksdb.range_del2` (and `rocksdb.range_del` for the refused v1), `pebble.range_key`, `pebble.value_index`, `fullfilter.<policy>`. None of the range ones is spelled the way its feature is |
| WAL file names | `wal/wal.go` — `makeLogFilename`: `NNNNNN.log`, and `NNNNNN-NNN.log` only under failover |
| EOF trailer | `record/log_writer.go` — a closed log ends with an eleven-byte recyclable header whose checksum is **zero** and whose log number is one greater than the file's. A reader must test the log number *before* the checksum, or every closed log looks corrupt at its end |
| unflushed logs | `internal/manifest/version_edit.go` — `MinUnflushedLogNum`, which says what a reopen must replay |

Key kinds roble handles: `DELETE` 0, `SET` 1, `SINGLEDEL` 7, `RANGEDEL` 15,
`SETWITHDEL` 18, `DELSIZED` 23, and the Pebblev4 obsolete bit, 64. Refused:
`MERGE` 2, and the range-key kinds `RANGEKEYDEL` 19, `RANGEKEYUNSET` 20 and
`RANGEKEYSET` 21. `SINGLEDEL` and `DELSIZED` are read but never created: Oxia
creates neither, and reading them costs two match arms where refusing them would
cost a dead shard if Pebble ever produced one on its own. A compaction does
write one it read, when the key has something below the output level for the
deletion to hide, as it would any other deletion; `tests/read.rs` and
`compat/wal-replay --kinds` check that Pebble's answers over those tables, and
after Pebble compacts them, are the ones it gave over its own. And a `SET`
that a flush or a compaction writes over an older `DELETE`, `SINGLEDEL` or
`DELSIZED` of its key, which it drops, is written as `SETWITHDEL`, as
Pebble's `setNext` does. No read can tell the two apart; a later
`SingleDelete` can, when Pebble compacts it next. One that meets a
`SETWITHDEL` acts as a Delete. One that meets a plain `SET` cancels only that
Set, and an older value still in a deeper level comes back (`read-probes
single-delete`). For the same reason a `SINGLEDEL` written over any older
version of its key that the flush or compaction drops is written as a
`DELETE`. Left a `SINGLEDEL`, Pebble would let it cancel the next Set below
and uncover the one under that; Pebble's own `singleDeleteNext` turns one
that meets a deletion or a `SETWITHDEL` into a `DELETE` as well (`read-probes
stays-deleted`). A `SINGLEDEL` with nothing older beside it stays one.
A `DELSIZED` that a flush or a compaction carries is written as it was read,
size and all, even when the key it sized is dropped beneath it. Pebble's
compaction spends the size on the first key the tombstone drops
(`deleteSizedNext`): it clears the size when that key's size matches it, and
writes a `DELETE` when it does not, counting a missized deletion, or when the
size was spent before. No read can tell these apart; only that count and
Pebble's table statistics do.

## 4. Decisions

| Topic | Decision |
|---|---|
| Format | Pebble's, pinned at §3. roble defines no format of its own, and has no format version of its own. |
| Durability | **A WAL, synced by default.** A write appends the batch repr to the log as one record, syncs it if the store's `Wal` setting is `Synced`, and then applies it to the memtable; `flush()` writes a table, installs the version edit, and retires the logs that edit covers. The setting is the store's and not each write's, as Oxia configures Pebble: `Wal::Synced` (the default), `Wal::Buffered` (appended, left to the OS to sync), or `Wal::Off`, which skips the log entirely and is what Oxia sets: then `flush()` is the only durability point. A WAL is an integral part of an LSM rather than a feature of this workload, and roble has to read Pebble's logs regardless, so it is in v1 (M3) rather than deferred — but the no-WAL path is tested as a first-class configuration, because it is the one Oxia runs (§1). |
| Threading | One `!Send` store per thread, as encina: a compio runtime's, or whatever runs an env the caller implements. No locks or atomics outside wakers. Oxia already shards; a shard's store is owned by one thread. |
| Memory | **Caches belong to the thread, not the store** (§8): the block cache and the table cache are created per thread and shared by every store on it, within one budget. This differs from encina, where each store has its own, and follows Oxia, where hundreds of shards share one cache. No `mmap`. Direct I/O is the goal and not yet the state: it needs aligned frames under the block cache (§8, §10), so v1 reads through the page cache, as Pebble does. |
| Compaction | Cooperative on the owning thread by default, paced in units of work as encina paces a large merge, so a seeded run replays. Offload to a pool is a capability of the env, not a default (§9). |
| Allocation | No allocation on the read path for an uncompressed block, which is cached as read — every L0 block. A compressed block, L1 and below by default, costs a second buffer per miss: the read, which is dropped, and the block it decompresses into, which the cache keeps. Batches, iterator state and compaction buffers reuse their memory. |
| Keys and values | Byte strings, ordered bytewise. Limits are Pebble's, not roble's. Values are written in place; roble reads the value blocks Go writes but produces none (§3). **No custom comparator at all**: roble asserts the comparer name in the MANIFEST is `leveldb.BytewiseComparator` and refuses the database otherwise, `oxia-slash-spans` included. |
| Snapshots | A snapshot pins a version and a sequence number, as Pebble's does. `checkpoint()` produces a directory Go Pebble opens. |

## 5. Architecture

```text
write(batch) ─► WAL append ─► memtable (arena skiplist) ──► flush ──► new sstable ──► version edit
                 (sync?)             │                                                     │
                 NNNNNN.log          └──► immutable memtables                              ▼
                                                                                   MANIFEST + marker
open ─► replay the logs the MANIFEST leaves unflushed ─► memtables                         │
                                                                                           │
get / scan ─► iterator tree ─► memtables, L0 sublevels, L1..L6 ─┐                          │
                                                                ▼                          ▼
                                                    table cache ─► block cache ─► file I/O
                                                   (open readers)   (per thread, budget)
compaction ◄── picker (scores) ──► merge inputs ──► new sstables ──► version edit
```

- **The WAL is one log file at a time**, `NNNNNN.log`, holding batch reprs in
  record chunks. A write is logged before it is in a memtable, so nothing is
  readable that is not recoverable; a memtable rotation rotates the log, and a
  flush retires every log the version edit's minimum unflushed log number leaves
  behind. With `Wal::Off` nothing is logged and `flush()` is the only
  durability point; a log a WAL wrote before is replayed at the open and
  retired by the first flush (§4, §6).
- **Memtables are skiplists over an arena**, keyed by internal key (user key,
  sequence number, kind). Range deletions are kept apart from the point keys,
  as in Pebble, so a point read never walks tombstones it doesn't need. Pebble
  gives them a skiplist of their own; roble keeps them in a list sorted by
  start key, which serves that reason at a memtable's scale — a 4 MiB arena
  holds few tombstones, and they are searched rather than walked. A second
  skiplist replaces it the day a workload shows it needs one. **A node is
  one record in the arena** — header, forward links, key — so a hop through
  the list lands in one place, where it used to touch four: the node, its
  links, the next node and that node's key. Searching a memtable is what a
  read pays before it reaches any table, and once a memtable outgrows the CPU's
  caches each of those four places is a trip to memory: at the 240,000 entries
  YCSB B leaves in a 64 MiB memtable, it was a third of every operation. A seek
  is now 1.55x faster at 60,000 entries and 1.23x at 240,000, and YCSB B and D
  in cache 1.19x and 1.26x (`bench/`, one core and 512 MiB).

  **Two kinds of key skip that search, and the list is the same for it**: the
  nodes and links a search would have built, which a test compares byte for
  byte.

  - **A key past every other is linked after the last node of each level**,
    which the memtable keeps. Writes in key order are all such keys, and so
    is Oxia's notification of each write, which sorts past the records. A
    load in key order spends 0.72 of the CPU a record it did at a 4 MiB
    memtable and 0.68 at 64 MiB. Among writes that land anywhere it is within
    the noise: the way to the end of the list is the part of it already in
    the CPU's caches.
  - **A read of one key finds its newest version by the key's hash**, in a
    table the memtable keeps of them: a slot, then the versions from there
    on. Where a store takes writes this was the larger part of a point read.
    In YCSB D in cache the memtable's share of the CPU went from 18% to 4% at
    a 4 MiB memtable and from 37% to 5% at 64 MiB.
  - **Only a store that reads single keys keeps the table.** It costs every
    write a hash and a slot, which a load paid 2 to 4% of its CPU for at a
    4 MiB memtable and 6 to 8% at 64 MiB or with its keys in order, for
    nothing. So a memtable starts one
    only when the memtable before it kept one, or was searched by a read of
    one key; a store that is only written to or scanned never pays, and a
    batch's index never does. The first memtable such a read meets is
    searched as before.

  In CPU an operation, against the store without either: Oxia's mix (N in
  `bench/README.md`) 0.89, YCSB D 0.87 at a 4 MiB memtable and 0.85 at 64
  MiB, YCSB A 0.91 at 64 MiB and unchanged at 4 MiB, a load of keys in no
  order 0.98 to 0.99, and `get`, `floor` and `scan-short` over a settled
  store, whose memtable is empty, within 1.5% (`bench/`, one core and 512
  MiB, five rounds beside two copies of the store before). What it does not
  touch is the write of a key that is new and not the last, which still
  searches. A third shortcut was measured and left out: a newer version of a
  key the memtable holds, linked right before the one it replaces. It took
  YCSB A to 0.82 at a 64 MiB memtable, where two writes in three are such
  keys, and did nothing at 4 MiB.

  A store that has reached `Options::memtable_size` — 4 MiB, Pebble's
  `MemTableSize` — writes a
  memtable out on the next write, before that write's batch is applied, and the
  arena is released when its table is written. That is **the only thing that
  bounds a store's memory**: nothing else writes a memtable out unless a caller
  asks (§6).

  **The budget is the backstop, and the line sits an eighth below it.** A
  write that pays for a flush waits for a table to be built, written and
  synced, which at 64 MiB is a tenth of a second. So a store with a task
  waiting on `Db::flush_wanted` is told there is a memtable to write out
  at seven eighths of the budget; that task freezes it and writes it out
  while the writes carry on into the fresh one behind it, and the last eighth
  is what they carry on into. The budget itself is unchanged and still counts
  **every** memtable, the frozen one included — a store whose flushes stop
  keeping up fills the reserve too, and then the write that finds it full
  writes a memtable out itself, exactly as before. The swap is bounded
  because the budget is.

  An eighth and not a half. Two memtables sharing the budget evenly halves
  the tables a flush writes, and halving them doubles how often L0 reaches
  the depth the picker compacts it at: a third of a store's write throughput,
  measured, for room nothing uses. The memtable being written out is the one
  that filled; the one in front needs only the writes of a single flush.
  roble cannot do better than a fraction here, because how long a flush takes
  is a question about the clock and §10 does not let a store ask it — and the
  two move together anyway, since a larger budget means a longer flush *and* a
  larger eighth. A store with nobody to hand a flush to never reaches the line
  for any purpose, so it keeps the whole budget for one memtable and writes
  the tables it always did.
- **Versions are immutable, and reference counted.** A version is the set of
  files per level, held as an `Rc<Version>`. A flush or a compaction produces
  a version edit, which is appended to the MANIFEST and then applied — into a
  copy when anything else holds the current version, so a reader holding an
  older version is unaffected, and a scan or a snapshot costs one reference
  count, as an encina iterator does. The sweep below keeps every table a
  held version names: when an edit replaces a version something still holds,
  the store keeps a `Weak` to it (`crate::obsolete::Pinned`), and the sweep
  takes in the tables of each one still alive. That is Pebble's rule — it
  counts the version and collects a file once no live version names it —
  and RocksDB's `SuperVersion`. The count used to be kept per **table**
  instead, by a scan holding an open reader for every table it might read,
  which made every scan open all of them up front (§6).
- **Files are immutable, so there is nothing to lock.** A block is found through
  the table cache (an open reader per file, with its index and filter) and the
  block cache (decoded blocks, keyed by file number and offset). A
  **compaction consults the block cache but does not fill it**: it reads every
  block of its inputs once and never returns, so leaving them behind would
  evict what reads depend on and replace it with bytes nobody will ask for
  again. Pebble draws the same line, reading a compaction's blocks into a
  buffer pool instead of the cache.
- **Reads assemble an iterator tree**: one iterator per memtable and per level,
  merged by internal key, with range-deletion iterators layered over them, and
  the sequence number of the snapshot deciding what is visible.
  This is the part with no encina counterpart and the most room to be slow;
  §6 says what it must not do.

  A scan opens **only the tables the merge reaches**: each level below L0
  is one lazy iterator over the stretch of its tables the scan's bounds
  reach, as Pebble's `levelIter` and RocksDB's `LevelIterator` are; each L0
  table is a level of its own, one table long. A seek lands in the one table
  of a level that can hold its target, and when that table lies wholly past
  where the level is going — or a step runs off the end of one table into
  the next — the level does not open it but waits there, standing in the
  merge with the table's bound from the version, which no entry of the table
  passes. The table is opened only if that bound reaches the top of the
  heap. So making a scan costs a binary search a level and opens nothing,
  and positioning it opens at most one table a level, and none in a level
  whose landing table cannot hold the answer. The version it holds is what
  keeps the tables it has not reached yet on disk, and the price is
  Pebble's: a scan over a handful of keys keeps every table of its version
  from the sweep for as long as the cursor is open. Range deletions come
  from the table each level last opened, as Pebble's come from each level's
  current file: a tombstone lies within its own table's bounds, and since a
  level does not open its next table until the merge reaches that table's
  bound, the table it has open is the one whose tombstones can cover the key
  being decided. Pebble holds a level on its table the same way, by
  interleaving the tombstones' bounds among the point keys.
- **One change at a time to what a store is made of**, and it is enforced
  rather than hoped for (`crate::change`). A flush, a compaction, a MANIFEST
  rotation and the obsolete sweep each take a permit first, and
  `append_version_edit` will not take an edit without one — so a path added
  later cannot forget to ask. The rule is stronger than "one flush and one
  compaction", which is what §5 used to say: each of these reads the version,
  does I/O, and then writes an answer derived from what it read, and two of
  them interleaved at an await produce a database that does not open. Two
  flushes take the same file number and write the same table over each other;
  a sweep that lists the directory between a flush's table and that flush's
  edit collects the table as an interrupted flush's leftovers.

  A **compaction** holds it to decide what it will read and to record what it
  wrote, and **not for the merge in between** (§9). A merge is the longest
  thing a store does, and a permit held across it is one every flush waits
  out — being cooperative inside it does not help, because what a waiter
  wants is the permit and not a slice of the thread. What stands in for the
  permit while a merge runs is a **claim** on the tables it is reading
  (`crate::change::Compacting`, which is Pebble's `compacting` flag on a
  file): a second compaction the picker points at the same tables stands
  down, rather than merging them twice and having its edit delete tables the
  first edit already deleted. Standing down rather than waiting is the point,
  because the caller asking is usually a flush.

  Two of a compaction's reads of the version are what the two holds are for.
  Deciding reads it to choose inputs; numbering the outputs reads it for
  `next_file_num`, which the edit then spends — so those two and the edit are
  one hold, and anything that read the same version in between would have
  read the same numbers. The key ranges of the levels *below* the output are
  read in the first hold and used in the second, which is sound because a
  compaction running meanwhile only moves keys downward: the ranges can be
  read too wide, which keeps a tombstone that could have gone, and never too
  narrow, which would drop one that was still hiding something.

  A **write** does not take the permit, and must not: a write would be
  queueing behind every flush, rotation and sweep the store does, and a write
  is the one operation that never stops. What makes a
  write safe against a flush instead is that the flush **freezes** the
  memtable before its first await, which is Pebble's answer and the machinery
  the memtable write stall will need (§9). Writes from then on go to a fresh
  memtable and, with a WAL, a fresh log, so the table being built holds
  neither of them and the log the edit retires holds neither. A read looks in
  both memtables, and the frozen one stays readable until the edit naming its
  table has landed.

  Freezing *waits*, which is the part that is easy to miss. A write appends
  its record to the log, waits for that, and only then applies it to the
  memtable — the order that keeps anything readable recoverable (§6). A flush
  that froze in between would build its table from a memtable the write had
  not reached yet, and retire the log holding the record: the write returned
  `Ok`, and both copies of it are gone. So there is **one write at a time**,
  `crate::change::Writers`, and a freeze does not swap until no write holds
  it.

  With a WAL, a flush holds that permit itself, and for longer: from a sync
  of the log it is moving past, through creating the next log and syncing the
  directory, to the swap. A log that a later one follows is replayed strictly,
  by roble and by Pebble's `strictWALTail` alike, because it was complete when
  the next one was made. Without a sync on every write (`Wal::Buffered`) that
  is so only once the flush has synced it — skipped, a machine crash after
  the new log's name is durable can keep part of the old log's last record,
  and neither engine opens the directory — and a write landing between that
  sync and the swap would undo it. Pebble holds commits off for the same span
  (`makeRoomForWrite` under `commit.mu`), and its `rotateWAL` closes the old
  log, which syncs it and writes the EOF trailer, before creating the next.
  roble writes no trailer: a synced log that ends on a record boundary reads
  as cleanly finished to both readers. A flush that fails after that sync and
  before the swap may still have left the next log's name durable — on a
  real filesystem a create alone can — so until a swap moves the store off
  the old log, every write to it is synced whatever the `Wal` setting. Pebble
  panics there instead; roble's failed flush is one the next flush retries.

  That permit is also what keeps two writes off each other, and that is the
  same fact rather than a second one. A write reads the sequence number it
  will stamp and the offset it will append its record at, waits for the disk,
  and only then applies to the memtable. Two writes overlapping there read
  the same of each, and both go wrong: the second's record lands on top of
  the first's, so `write` returned `Ok` for a record the next open has no
  trace of; and both batches carry the same sequence number, so two entries
  for one key become one, a snapshot cannot tell the two writes apart, and
  the MANIFEST's last sequence number is a write short of what the memtable
  holds. Pebble serializes the same span for the same reason — its WAL append
  happens under `commitPipeline.mu`, with only the memtable apply left
  concurrent. roble has one thread, so there is nothing to gain by splitting
  the two, and a write holds the permit from end to end.

  A freeze is the one part of a flush that a failure does not undo: the store
  is writing to the fresh memtable and the fresh log from then on, whatever
  becomes of the rest. So the new log's file number is spent at the swap
  rather than at the edit, and a flush that fails leaves a memtable frozen for
  the next flush to write out rather than freeze over. That next flush then
  freezes and writes out the memtable that replaced it as well, so a flush
  that returns has written out every write made before it began, failure or
  not — with the WAL off nothing else makes those writes durable, and a
  checkpoint, which flushes and carries no log, would otherwise leave them
  out.
- **A level's tables may touch but not overlap.** Two tables of one level may
  share a user key at their bounds when the first ends there *exclusively* —
  its largest key being a range deletion's end at the largest sequence number
  there is, which a tombstone excludes. This is Pebble's rule from
  `manifest.CheckOrdering`, and it is the ordinary result of a compaction
  split inside a range deletion, so reading the bound as inclusive refuses
  databases Pebble writes.
- **A level's tables are held in key order.** They are ordered by smallest
  bound, compared as an internal key: user key, then trailer descending. That
  is the order a lookup binary-searches. The encoded bytes of a bound sort
  the same way only until one user key is a prefix of another. Then the
  shorter key's trailer meets the longer key's next byte, and `w0`, whose
  trailer starts with a Set's kind byte, 1, sorted after `w0\0\0`. A level
  held in that order answered "not found" for `w0`. The same Pebble function
  checks the order before the overlap, walking the level as it is held.
  roble's check after every replay and every edit does the same.
- **Obsolete files are deleted only after the edit that retired them is
  durable**: at the end of a flush, and at an open, where the MANIFEST just
  replayed is as durable as it gets. A table goes when the current version
  names it at no level, **no version a scan or a snapshot holds names it,
  and no reader is open for it** — the table cache's
  own reader is let go of first, as Pebble evicts from its table cache at the
  same point, so that a file waits for whoever is reading it rather than for
  cache pressure; a log goes when its number is below
  `min_unflushed_log_num`; a MANIFEST goes when the manifest marker names a
  different one; a marker goes when a higher iteration of a name roble moves
  is there; everything else stays, including every name roble cannot parse. The directory is **not** synced afterwards, as Pebble does not
  either — an unlink a crash undoes brings back a file that is still obsolete,
  and the next sweep finds it again. Getting this wrong either leaks files or
  makes a reader read a deleted one, so it is checked by the invariant checker
  after every step (§12).

## 6. Operations

Each maps to a method of Oxia's `kvstore.KV` or `kvstore.WriteBatch`.

### `write(batch, sync)`

A `WriteBatch` encodes operations into **Pebble's batch repr** — an 8-byte
sequence number, a 4-byte count, then kind/key/value entries — in an arena that
`clear()` empties without releasing. Using Pebble's encoding rather than one of
roble's own is deliberate: Oxia checksums the batch bytes and compares that
checksum across replicas, so a Go batch and a roble batch of the same operations
must be the same bytes.

That encoding pays twice over, because **the WAL record is the batch repr**: the
bytes Oxia checksums are the bytes appended to the log, with no re-encoding
between the batch and the file. A batch hands those bytes back through
`as_bytes()` rather than a checksum of its own: Oxia's `Checksum` is a
*running* CRC-32 Castagnoli that chains one batch onto the next and is masked
only when it is finally read (`oxiad/common/crc`), and that convention belongs
to the replication protocol rather than to a store.

A log Pebble wrote can hold one entry no batch roble builds has: `LogData`,
kind 3, data for whoever reads the log and nothing to apply. Pebble leaves it
out of the header's count, gives it no sequence number, and steps over it when
it applies a batch, and Pebble writes one itself, alone in a batch, when a
checkpoint asks for the log to be synced first (`WithFlushedWAL`). The batch
reader steps over it the same way; a table never holds one, so the kind itself
stays refused everywhere else. `compat/differential` found it, the first time
roble opened a checkpoint Pebble took that way.

Two details of that contract are measured rather than assumed. Oxia checksums
the **whole** repr, header included (`db.go`: `batch.Checksum(previousChecksum)`),
and it does so **before** `Commit`, so the eight header bytes that hold the
sequence number are still zero at checksum time — Go Pebble's repr for an
empty batch is twelve zero bytes. roble therefore leaves the sequence number
zero until commit stamps it, and stamping it touches nothing but the header.
And which kinds carry a value is not inferable from the kind: `SETWITHDEL`
does not, while `DELSIZED` does (`batchrepr.Reader.Next`).

A write assigns sequence numbers, appends the repr to the log as one record,
syncs the log if the store's `Wal` setting is `Synced`, and then applies the
entries to the memtable — in that order, so nothing is ever readable that a
replay would not recover. One write at a time, because that span is where the
sequence number and the log offset are both chosen and both committed to (§5).
With `Wal::Off` the log step is skipped and durability is `flush()`'s job alone
(§4).

A write whose append or sync fails is not applied and commits to neither: the
next write takes the same sequence numbers and puts its record where the failed
one began. The failed record may be in the file all the same, so before the
write hands back its error it cuts the file back to the end of the last record a
write committed to, as an open cuts the log it carries on in. Left there, the
record was trouble whatever came next. Written over, a shorter record left its
tail behind, and the log stopped reading to its end once a flush had left it
behind a newer one. Synced — a flush syncs the log it moves past — the record
was durable, and a replay brought back a write its caller was told had failed,
at the sequence number the write after it took too: a delete of the same key
lost to it. And with the store dropped or closed first, the next open replayed
it as the last record of the last log. A cut that fails as well, or a write
dropped while it waits on the disk, leaves the record for the next write or the
flush to cut before it touches the log; a store that goes away before then still
leaves it for its next open. The cut is not synced on its own, since the log's
next sync makes it durable, so a machine that dies first may keep whatever of
the record a failed sync got onto the device. The simulated disk cannot show
that: its failed sync makes nothing durable. Pebble never writes over a record,
because its log writer only appends, and it does not carry on after a failed
sync: it writes nothing more to that log, and every synced write after it fails.
roble carries on in the same log, and the cut is what that costs. The torn log
and the lost delete each take two faults, a write and then an operation of a
flush, which is why `tests/failure.rs` sweeps the pair, with the write failing
and with it dropped while it waits to sync.

**Durability is the store's, not each write's.** Oxia configures Pebble once
— `UseWAL` and `SyncData` — and makes every commit with those write options,
so a per-write flag would be one argument on every call that Oxia never
varies. It would also have one combination that means nothing: a synced write
with no log to sync, which an earlier version refused at run time, as Pebble
does (`DB.Apply`: "pebble: WAL disabled"). As one `Wal` setting with three
values there is nothing to refuse.

A write that finds the store **at** `Options::memtable_size` writes a memtable
out before applying its own batch, which rotates the log with it (§5). Pebble
asks instead whether the batch *fits*, and so never exceeds the size; roble
applies the batch that crosses the line whole, so the bound is the budget plus
one batch, and it needs no second path for a batch larger than the whole
budget. Every memtable counts toward the budget, one a failed flush left frozen
included, so the write after such a flush is the one that retries it.

**The arena itself does have an end.** Every offset into it is a `u32`, so it
holds 4 GiB at most, and a record placed past that would get offsets that wrap
onto other records' bytes. So a memtable counts the most each batch applied to
it can take: its keys and values, and each record's header and links at the
tallest height, which is how Pebble bounds an entry (`memTableEntrySize`). A
write weighs its batch against that before the batch is numbered or logged. It
writes the memtable out first when the batch would not fit, and refuses a batch
that would not fit an empty one. An indexed batch refuses the entry that would
make it too large to commit. Replay applies every log not yet flushed to one
memtable and is held to the arena alone, not to the worst case. One log's
batches each fitted when written, and so fit again. Several logs whose records
do run past the end refuse to open; Pebble writes memtables out during a replay
instead. A store comes to any of this with batches of gigabytes, or with a
budget of hundreds of megabytes of small records: the budget counts keys and
values, and a small record's header and links are several times its size.

Before the batch rather than after, and that is the whole of the ordering: a
flush that fails fails a write that has not happened, so a caller handed the
error can write the same batch again. The other way round the batch would be in
the log and in the memtable and reported as failed, and a caller doing the
obvious thing would write bytes the store already had. The flush is the
caller's to pay for, in the write that asked for the room, and its time is in
`roble.write.duration` because that is what the write cost. It is not a stall —
nothing is waiting, the work is being done. The stalls of §9 are the writes
that wait for somebody else's flush, and are still owed.

roble writes recyclable chunks, as Go does at the pin, but **does not recycle log
files**: a rotation creates a new one. Reading a recycled file is still required,
since Go recycles, and that is what the log number in the chunk header is for.

**Indexed batches.** Oxia reads a batch back through itself (`Get`, `FindLower`,
`KeyRangeScan`, `RangeScan` on the batch) before committing it, so a batch keeps
a skiplist index over its own repr, and its iterators merge the batch with the
store's view. This is Pebble's indexed batch, and it is not optional.

A scan over a batch reads the batch as it was when the scan was made, as
Pebble's iterator does until `SetOptions` refreshes it. The batch's entries
carry stand-in numbers in the order they were written, and the scan holds the
next one beside the store's sequence number, so an entry the batch is given
later is skipped as a later write to the store is. A scan made afterwards sees
it. roble has no `SetOptions`.

`put_with(key, len, |buf| …)` reserves space in the arena and lets the caller
write the value into it, which is what Oxia's `PutMarshalable` needs to marshal
protobuf once instead of twice.

### `get(key, comparison)`

Five comparisons, as encina: equal, floor, ceiling, lower, higher. Equal is a
point lookup — bloom filter per table, then one block read. **A table no newer than
the best version found so far is not opened at all**: its largest sequence
number bounds everything in it, so nothing there can beat that version or
delete it. A memtable holds only writes no table has taken yet, so a key a
memtable holds is answered without touching a table — what Pebble and RocksDB
get by stopping at the first source that has the key, here from the sequence
numbers rather than from the order the sources are searched in. A memtable
that files its newest versions is asked by the key's hash and not searched
(§5). It is the
whole difference for a key that is read because it was just written: YCSB A
in cache ran 1.75x faster for it, and B 1.33x (`bench/`, one core and 512 MiB).
**Nor is a table searched that a covering range tombstone makes too old.** The
lookup takes the newest tombstone covering the key from the memtables, and
then from each table it opens, newest first and before that table's filter;
a table no newer than it holds only versions it deletes. So a get of a
deleted key reads no data block for it, as RocksDB stops at its
`max_covering_tombstone_seq` and Pebble's `getIter` at the first covering
tombstone. The other four are a
seek: `SeekGE` for ceiling and higher, `SeekLT` for floor and lower, over the
full iterator tree, since the answer may be in any level.

A floor lookup is where an LSM is worst and where Oxia leans hardest: unlike
encina's single descent, it probes every level, and a tombstone may send it
further back. The iterator tree must therefore skip whole blocks by index key
rather than walking entries, and must not read a table whose key range excludes
the seek.

Reads lend their key and value to a closure, as encina's do, so a cached
uncompressed block is read without copying.

**As built, `get` returns the key and value owned rather than lending them.**
The closure exists to avoid copying out of a cached block, and there is no
block cache yet: every read today fetches the bytes afresh, so the closure
would hand out a borrow of something about to be dropped and save nothing. It
arrives with the cache, which is also when it starts to pay.

Neither search can now fail to make progress, and not by checking: a scan's
step always advances at least the iterator whose key it just returned, so the
loop that skips deleted keys ends when the iterators do. The earlier version
did need a check — it re-derived its bound each time round, and a table whose
keys disagreed with the bounds its MANIFEST entry gives it would have spun
forever. Structure is a better guarantee than a check, and this is the kind of
thing worth saying out loud when a guard disappears.

**The four ordered comparisons are a scan, positioned once and read.** They
were their own merge for a while, re-seeking every candidate table once per
key they rejected, so a long run of deleted keys cost a seek per table per
key. A scan steps instead, and skipping deleted keys is its job rather than
`get`'s. Equal keeps its own path, because it is the one comparison a bloom
filter can answer and a scan does not consult filters — it is asking about a
range.

(A table is no longer read whole. The table cache holds an open reader with
its footer, index, filter and tombstones, and data blocks are fetched one at a
time by handle.)

**Building the scan costs a seek a level, not a table.** It used to cost
more than reading it. Bounded only on the side the comparison decides, a
`floor` scan reached every table that starts below the probe — half the
store, around a hundred and twenty tables at six million records — and opened
each, built it an iterator and copied it a bound, because holding a table
open was how a scan kept it from the sweep. A profile on one pinned core put
**52.6%** of a `floor` in building that scan and **32.7%** in the seek that
answered, which touches one table a level.

Pebble and RocksDB avoid the cost the same way, and roble now does too. Each
pins a version by reference count when an iterator is made (`readState`,
`SuperVersion`) and gives every level below L0 a lazy iterator that opens only
the table a seek lands in (`levelIter`, `LevelIterator`), so making any
iterator costs a few allocations however many tables the store holds, and
neither has a path special to `floor`. A roble scan holds an `Rc<Version>`,
the sweep keeps every table a held version names (§5), and a level opens a
table only when the merge reaches it (`crate::scan`).

**Opening only when the merge reaches it is what made `floor`'s window
redundant**, and opening on landing alone did not. #134 had `floor` and
`lower` scan a window just below the probe first, inside one table of every
level, falling back to the half-open scan only when nothing in the window was
visible; that took `floor` from 66,069 to 210,140 a second (3.18x), 0.93x of
RocksDB. Lazy levels that opened every table a seek landed in made building
the half-open scan cheap — 8.3% of a lookup down to 4.0% — but ran `floor` at
0.77x of the window, because the seek grew from 62% to 73%: L1 held nineteen
tables scattered over the keyspace at six million records, against L2's 189,
so a backward seek usually landed in one ending far below the probe and read
and decoded its last block for a key another level beat. The window had
skipped that seek by starting past such a table. A level that waits at the
table instead, with its bound in the heap, skips it for every scan in either
direction, so the four ordered comparisons are one scan each again and the
window is gone.

Measured over the same six-million-record store on one pinned core, five
rounds alternating against the build with the window: `scan-short` went from
25,059 to 44,232 a second (**1.77x**) and YCSB-E from 25,540 to 43,448
(**1.70x**), which is 0.48x to 0.85x and 0.50x to 0.85x of RocksDB measured in
the same session. `floor`, with no window, was **1.03x** of the window in every
round, level with RocksDB. `get`, which builds no scan, and a full scan were
unmoved (1.00x, 1.02x).

**A kept `GetBuf` makes an ordered comparison allocate nothing.** A scan has
more to build than a point lookup — a source a level and a memtable, a heap,
its bounds, the key it seeks to, a block cursor a table it opens — and a
`floor` built one and dropped it on every call, 24 allocations, 30 for a
`ceiling`. A `GetBuf` now keeps one scan parked between calls and rebuilds it
in its own allocations, so once warm the four ordered comparisons allocate
nothing, as `Equal` already did (`tests/allocations.rs`). Parked, it holds
nothing of the store — no version, table or memtable — so keeping the buffer
keeps no file from the sweep. A level once kept less than that: sought again
past a range deletion to where it has no table, it let the block cursor of
the table it had been on go with that table's iterator, and the next rebuild
warmed a fresh one, buffers and all — nine allocations a round of the test's
probes, through a `lower`, which the test did not ask for then. A level on
no table now keeps the cursor for the next table it opens. A table's
iterator let its cursor go twice more, each time to be on no entry. A seek
past its last block, which is where one lands between the table's last
point key and the end of a range deletion past it, put a new cursor in
place of its own; and an iterator built over a table holding nothing but a
range deletion took a new one in place of the one it was handed, which the
level carried on to the next table it opened. Both now put the cursor they
have on no entry and keep it, and the test probes a store with each kind of
table: 70 allocations a round apiece without that. And a cursor kept from a
table of one format was replaced on a table of another, since the format
decides whether a `SET` value carries a prefix byte. A store carried over
from Pebble keeps tables of older formats until they are rewritten. There
`Equal` made a new cursor whenever it searched a table of the other format
from the last, and a scan whenever a level was handed one of the other
format: a level moving between its own tables, and, with the rebuild handing
the cursors back in reverse order, every ordered lookup where the levels'
formats differed. A cursor now takes the format of the table it is handed
to. The test's store holds a Pebblev2 table Go wrote, beside and under
Pebblev4 ones, where 600 `Equal` lookups allocated 400 times and 4,960
ordered ones 28,720 times without that.
### `delete_range(start..end)`

A range tombstone, written to the memtable's range-deletion skiplist and then to
a table's range-deletion block — **only** there, never interleaved with point
keys, so a reader that walks data blocks alone sees a table with tombstones as
though it had none. Within the block they are fragmented: sorted by start key,
with equal starts sharing an end and carrying strictly decreasing sequence
numbers, which Pebble enforces when writing and roble enforces in both
directions. Unlike encina, which drops covered subtrees and
leaves nothing behind, every later read in that range checks the tombstone until
compaction drops it. That is the cost the format chooses for us (§2). What a
scan does not pay is a step for each key the tombstone hides: once it decides
one, every level the tombstone wholly hides is sought past the range in one
move, as Pebble's merging iterator does (`crate::scan`). Wholly hidden is the
level order for a tombstone in L1 or below — every deeper level's keys in its
range are older — and the version's sequence numbers for one in a memtable or
L0, whose tables below are checked to be older than it. So a floor or a scan
crossing a deleted range costs a seek a level, where it once stepped and read
through every key of the range. A seek whose target a tombstone covers does
not even read the block it lands in: the sources are sought newest first, L0's
tables among them, and the tombstones of those already sought are carried to
the rest, so a level one wholly hides is sought to the edge of its range
rather than to the target, as RocksDB's and Pebble's merging iterators seek.
Sought to the target, the level read the block there only to find its keys
deleted, and past the block cache that was a read from the device for each
such seek. A memtable's keys are still stepped: it
records no sequence numbers to skip them by, and holds a memtable's worth. A
point lookup of a deleted key stops at the tombstone in the same way, reading
no block of the tables it makes too old (`get` above).

**A range that ends where it starts, or before, deletes nothing, and is no
error.** Pebble's `DeleteRange` takes one without looking, so a log Pebble wrote
can hold one, and a Go batch has bytes for it that a roble batch has to match
(`write` above). So the batch writes it, it takes its sequence number, and the
memtable drops it, as Pebble does on reading its range deletions
(`keyspan.Fragmenter.Add`). A table holds none, and its writer refuses one.

### Iterators

Forward and reverse, bounded, over a snapshot. `seek_ge` / `seek_lt` /
`next` / `prev`.

**Off an end, a step back turns round, as Pebble's does.** A scan that runs
off the end of its range is on no key, and `prev` from there lands on the last
key in range; one that runs off the start lands on the first with `next`. A
step the way the scan went stays off, and a scan made and not yet positioned
is going forward, so its `prev` lands on the last key and its `next` on
nothing. Pebble's `Iterator` keeps the way it went when it runs out (`pos`)
and turns with a seek to its bound; roble's scan keeps the way its sources
face and turns with `first` or `last`, which seek the same way. A scan an
error left on no key refuses to step instead (§12).

**The snapshot is a sequence number.** A scan takes the highest sequence
number in use when it is made and ignores anything above it, so a write that
happens while it is open is simply not its business. Nothing is copied and
nothing is reference counted: sequence numbers only go up, and a table's
contents are all older than any scan, so the rule has to be applied in exactly
one place — the memtable. An explicit `snapshot()` handle keeps that number
and holds the version with it, which is below. Reverse iteration over an LSM is more expensive than forward,
which Oxia's `KeyRangeScanReverse` uses; it is worth measuring early.

There are two reasons it is dearer, and they compound. Within a block,
prefix compression only runs forwards, so stepping back means rescanning from
the restart point before the current entry. Across blocks, a backward step at
the start of a block has to load the previous one and walk it to its end,
where a forward step loads the next and stops at its first entry.

**The rescan happens once per restart interval, not once per step.** It
decodes every entry from the restart point to the one before the cursor, and
the cursor keeps them, so each later step back within the interval copies a
key it has already assembled; walking to the end of a block keeps the last
interval the same way. Rescanning on every step was two thirds of a reverse
scan over a store in cache, and held it to 0.63x RocksDB's; keeping the
entries doubled it, to 1.39x, and past memory from 0.63x to 1.22x. Pebble's
`blockIter` and RocksDB's `DataBlockIter` keep the same entries.

**The memtable steps back by a link.** A skiplist's links run forwards, so a
step back over the memtable searched from the top for the predecessor of a
copy of the current key: a descent and an allocation per entry, three
quarters of a reverse scan over a memtable of 200,000 entries. Each record
also holds the record before it at level zero, as Pebble's `arenaskl` does,
and a step back follows that. The scan went from 5.0M entries a second to
7.4M, 1.47x, for four bytes a record; forward scans, loads and YCSB A did not
move (`bench/`, one core and 512 MiB).

**A snapshot is the number and the version.** A scan holds a version too
(§5), but it is a cursor, bounded, and a lookup is not something a cursor
does. A snapshot is what a caller says when it means to read the whole store
at one instant: it holds the version, the memtables and the sequence number,
and opens nothing when it is made. Holding the version keeps the sweep off
every table it names; a lookup opens the tables whose bounds contain its key,
and a scan of the snapshot the tables its seeks land in, as a store's scan
does. It used to open every table of the version up front, because holding
the readers was how it kept the files.

That pair — a bounded cursor over one instant, and a lookup for any key at all
over the same instant — is Oxia's `KeyPrefixIterator` with `Lookup`, which it
uses to read a value while scanning an index. The lookup is a point lookup and
not a scan positioned once, so that the bloom filters still rule out the tables
that cannot hold the key; Oxia arrives at the same place from the other side,
seeking a cloned iterator with `SeekPrefixGE`. Filters answer about point keys
only, so a range tombstone is searched for without them.

**A snapshot's lookup is the store's, at the snapshot's sequence number.** It
had one of its own, which copied the versions it stepped over, searched every
table that might hold the key however old, with an iterator made for each,
and made and dropped a scan for each ordered comparison: some ten allocations
for a key it found, three or four for one it did not, and up to thirty-six
for an ordered comparison. That is the read Oxia makes for the record behind
every index entry it scans, on a path that must not allocate. The store and a
snapshot are now two views of one read (`crate::read`), each saying where its
version and memtables come from and how far it sees. The store sees
everything. A snapshot sees nothing above its sequence number, which matters
only in its memtables, since they go on being written to after it is made: a
lookup steps past the versions above that number and passes over the range
tombstones above it, and needs no such step in a table, because none in the
snapshot's version was written after it. So `Snapshot::get_into` reads into a
kept `GetBuf` as `Db::get_into` does — the same filters, the same tables left
unopened as too old, the same parked scan — and once warm allocates nothing
under any comparison, found or not (`tests/allocations.rs`). `Snapshot::get`
is that read into a buffer of its own.

The prefix itself is not roble's. Oxia's goes through its own key encoder,
which can map one prefix to several ranges, and a plain byte prefix is the
range `[p, p+1)`. roble offers the view and the range; the bounds are the
caller's to compute from its own encoding.

Iterators read ahead, as encina's do, and share a read with another iterator
that wants the same block (§8).

### `flush()`, `snapshot()`, `checkpoint(dir)`

A flush writes in an order chosen so that a crash in the middle of one changes
nothing: the table and its name are made durable, then the log that will follow
it, and only then is the version edit appended to the MANIFEST and synced.
Until that last step the new table is a file nothing refers to and the old log
still holds every write, so a crash leaves the database exactly as it was.
After it, the table is the database's and the rest is bookkeeping a replay
would redo. The one-way door is the MANIFEST write, and it is one record.

A table's **key bounds and sequence-number bounds are not the same thing**. A
range deletion's upper bound is the sentinel — its end key at the largest
sequence number there is — which bounds the keys and is not a sequence number
the table holds. Pebble's own tables show the split: `seq=15..17` beside a
largest key of `#72057594037927935 rangedel`. Folding the sentinel into the
sequence range produces a table claiming a sequence number above anything the
MANIFEST ever committed, which is what §6's version check refuses.

**A flush writes the newest version of each key and leaves the rest out**, as a
compaction does and for the same reason: nothing can ask the table for an older
one. A read of the store as it stands wants the newest, and a scan or snapshot
made before the flush holds the memtable itself rather than the table written
from it, so a flushed table is only ever read at a sequence number past every
entry in it — the snapshot that could sit between two versions is one that
never reads the table. Pebble keeps a version for each snapshot open across
its flush, because its snapshots read the current tables at an old sequence
number; roble's hold what they were made with, which is what lets it keep
none. Under a skewed workload this is most of a memtable: with YCSB's Zipf
draws about two of every three updates land on a key the same memtable already
holds, and writing those cost the flush their encoding, checksums and bytes
and the compaction after it the reading of them back only to drop them.

`flush()` **freezes** the memtable — nothing more is added to it, and writes go
to a fresh one and, with a WAL, a fresh log — then writes it as a table, appends
the version edit carrying the new minimum unflushed log number, and syncs: the
point at which Oxia's data becomes durable. The freeze comes first, before
anything is awaited, so that a write arriving in the middle of a flush is
neither left out of the table nor retired with the log (§5). The minimum the
edit carries is the log the store is writing to when the edit is appended, which
is the one the freeze installed. The logs below that number are then
obsolete, and are deleted like any other obsolete file — including one Pebble
had kept back to recycle, which roble does not do and so has no use for.

With the WAL off there is no such log, and the minimum is the flush's own table
number instead: past every log the open found, and a number no log will ever
take. A log a WAL wrote before the store was reopened without one is then
retired by the first flush, whose table holds its records. Left behind the
minimum, it would be replayed at every open beneath tables already holding
those records, and a key deleted since would come back once a compaction
dropped its tombstone. Pebble retires such a log in its open, which flushes
what it replayed.

Past `Options::max_manifest_bytes` — 128 MiB, Pebble's `MaxManifestFileSize` —
that same flush **rotates** the MANIFEST: a fresh file holding one snapshot edit of the
whole version, and then `marker.manifest.*` moved to name it. The marker moves
last and is the one-way door; roble syncs the directory between creating the new
marker and letting the old one go, so no crash can land with no marker at all.
**Every writable open rotates too**, before it deletes or appends anything
(the MANIFEST it read may hold edits the disk does not, below). A database the
open has just created is the exception, since the creation synced its one edit.

`snapshot()` pins a sequence number and the version with it, by holding the
`Rc<Version>`: a table a held version names is one the sweep leaves alone
(§5). `checkpoint(dir)` writes a
directory Go Pebble opens: hard links to the live tables, a fresh MANIFEST
holding one edit that describes the version — the same edit a rotation writes,
and the same claim — and the two markers. Oxia streams that directory, so it
is the single most important interop test (§12), and `compat/wal-replay` hands
Pebble one to open read-only.

**No `OPTIONS-*`,** which this document used to say there would be. roble
writes none and reads nothing from one, and Pebble does not need one: it
writes its own when it opens a directory read-write, and checks a previous one
only if it finds one. **And no logs.** A checkpoint **flushes first**, so
there is nothing for a log to carry — which is what makes it right with the
WAL off, where a log would not be there to carry it anyway. The minimum
unflushed log number the edit records then names a log the checkpoint does not
hold, which is the same thing as a log holding nothing to roble's replay and
to Pebble's.

Links rather than copies, because a table is immutable once written: the
checkpoint and the store share the bytes until one of them deletes its name
(§10, `Fs::link`, which falls back to a copy where a link cannot be made).

### `destroy()` and `disk_usage()`

`destroy()` is Oxia's `KV.Delete`, which it calls when a shard leaves the node:
every file of the database removed, `LOCK` included. It takes the store by
value, which does two things. The lock is held until the last name is gone, so
there is no moment at which the database is half there and unowned — Oxia's
closes first and removes afterwards, which leaves that window open. And it
needs no permit, unlike every other change: an outstanding borrow forbids the
move, and the store's own background tasks are wound down — the flush or merge
in flight finished, both tasks ended — before the first file goes, so there is
no way to ask for a destroy while the store is busy. A `Scan` or a `Snapshot` may outlive it, holding readers and no
borrow; they write nothing, so the removal is none of their business. It does
not flush on the way out, as
Oxia's `Close` does: a memtable written into a table that is removed in the
same call is work for nobody. The table cache's readers go before the names,
because a filesystem reclaims nothing while a file is open, and a destroy that
freed the names and not the space would be only half of one. The directory
itself stays, empty: `Fs` has no way to remove a directory, and a method on it
is a method every embedder has to write (§10).

**A destroy can stop anywhere, and the next open finishes it.** The files go one
at a time, and a database left with a part of them would look like a damaged one
and be refused for good. Oxia opens a shard's store to delete it, so it could
never delete that one. So a destroy first makes the database an empty one, by a
MANIFEST with no table in it and every log retired, which its marker makes
current as in a rotation. Both are numbered past everything in the directory, so
nothing the database consists of is written over. Then go the old files with the
format marker, then the manifest marker, then the rest, `LOCK` last, with the
directory synced between. A stop leaves the whole database, an empty one whose
obsolete files an open sweeps, or no marker and a MANIFEST that nothing names,
beside which a creation goes ahead. Open and create took each of these before
there was any of this, and Pebble does too. The one exception is a disk with no
room for that MANIFEST or its marker: removing a database is how room is made,
so there the files go without them, as they did before, and a stop can leave a
part of a database that no open takes.

`disk_usage()` is Oxia's `DiskSpaceUsage`: the bytes of every file in the
directory, which is the measurement `roble.disk.size` reports and the call that
refreshes it. Pebble reaches the number from the other side, adding up the
sizes it tracks, which is a sum of what it believes rather than of what is
there. It walks the directory, so it is a call to make when something asks and
not one to make on a timer — Oxia memoizes Pebble's for five seconds for that
reason.

### Opening and recovery

`open()` reads `marker.format-version.*` and `marker.manifest.*`, replays the
MANIFEST into a version, and then replays, in order, every log the version edits
leave unflushed, applying each record to a fresh memtable.

A directory with a manifest marker and no format marker is what Pebble leaves
when it is killed in its own creation, which writes the format marker last. Its
next open reads such a directory as a creation to finish, provided it holds
nothing (`ErrorIfNotPristine`), and roble's does the same: read at the pin, and
refused if the version names a table or a log holds a record — refused before
the open has swept, cut or created anything. A writable open then writes the
marker at the pin, iteration one, as roble's own creation does. A `CURRENT`
file is still refused outright: it is how a database written before markers
names its MANIFEST, and the format that database was written in cannot be
known. The next sequence
number is the highest the replay saw, or the MANIFEST's last sequence number when
there was nothing to replay — it never goes backwards, or a write Oxia replays
could lose to a tombstone that outlives it.

A torn record at the tail of the last log is the ordinary shape of a crash and
ends the replay; a torn record anywhere else, or a chunk whose log number belongs
to an older file, is corruption. **roble refuses a log it cannot replay rather
than opening without it**: ignoring one silently discards writes that were
already acknowledged. With `Wal::Off` nothing reaches a log, so the database
opens as of the last flush; a log a WAL wrote before the store was opened
without one is still replayed, until the first flush retires it (`flush()`).

The MANIFEST ends the same way. A crash between appending an edit and syncing
it can leave the file ending partway through that edit, cut short or with its
unwritten tail read back as zeros, and the edit was never acknowledged: the
version is the one before it, and whatever it would have flushed is still in
the logs. Pebble opens such a MANIFEST too (`versionSet.load` stops at the
first record that does not read). An edit appended after the torn bytes would
be one the next replay stopped short of, and a writable open appends to no
MANIFEST it read: it moves to a fresh one first.

**And what the replay read may not be on the disk.** An edit is written and
then synced. A store killed between the two, or whose sync failed, leaves the
edit in the file for the next open to read back from the page cache, while a
crash after that open would still take it away. Acting on it is the danger. The
sweep deletes what the edit retired, the log a flush moved past or the tables a
compaction merged, and after a crash the MANIFEST would name them again, gone.
That is a synced write lost, or a database that will not open. So a writable
open writes the version it replayed into a fresh MANIFEST and syncs it before
it sweeps or appends anything. Pebble's open gets there when it has replayed
anything, by flushing it before its sweep, since the first edit after a load
starts a new MANIFEST. roble carries on in the log it replayed, so it rotates
itself, and does so whether or not there was anything to replay. Damage
*before* the end is still refused, where Pebble would stop there as well: an
edit that fails to read with written bytes after it was not torn by a crash,
and stopping at it would drop the edits after it — whose tables the sweep
would then delete, with the logs they replaced already gone. The test is that
the written bytes from the failed chunk on, less trailing zeros, fit inside
that chunk. Edits naming long keys run to dozens of the MANIFEST's 32 KiB
blocks, and `tests/large_keys.rs` tears one at every block boundary.

### Reading beside a writer

`open_read_only(env, dir, options)` opens a database to read while another
process holds it open to write, as encina's `ReadOnlyDb` does. It walks the
same steps as `open_with` but three: it takes no lock, creates nothing
(`create_if_missing` is not acted on), and sweeps nothing obsolete. It replays
the MANIFEST and the logs into a memtable of its own, opens every file to read
only, and refuses everything that would change the directory — `write`,
`flush`, `compact`, `compact_once`, `rotate_manifest`, `checkpoint`,
`remove_obsolete_files`, `destroy` — with `Error::ReadOnly`. It reads the
database as of the open and does not follow the writer after it.

**The writer does not know it is there**, so nothing holds back the writer's
deletions for it, and the reader must expect a file it needs to go. The answer
is the simplest honest one: **a reader that needs a file the writer has retired
fails with `Error::Stale`, and the caller opens again**, a bounded number of
times. The new open reads the version that is current, which names files that
are there. Each case:

- **A table, a log or the MANIFEST that has gone** by the time the reader opens
  it is stale rather than an I/O error. The writer deletes only what no version
  it can still read names, so for a store with the lock such a file is damage
  and stays an error; for a reader it is a version that has moved on. A table
  is opened when a read first reaches it, so this can come from a `get` or a
  scan long after the open. The MANIFEST goes at every writable open now,
  which replaces it with a fresh one (§6), so a reader racing a writer's open
  meets this often. Only the open of a file is checked this way: a
  file already open keeps its bytes on a POSIX filesystem, so `FileFs` reads
  it to the end. Where a deleted file stops reading, as in the simulated
  filesystem, such a read fails as the I/O error it is, not as stale.
- **The table check is skipped.** An open with the lock refuses a version that
  names a table the directory does not hold. A reader lists the directory
  before it reads the MANIFEST, so a flush in between names a table the listing
  never saw. The listing stays first all the same, because the logs to replay
  come from it: a newer listing beside an older MANIFEST would replay only the
  newer log and leave a hole without an error. A table that really has gone
  shows up when a read reaches it.
- **A record that does not read** is stale in the MANIFEST, which the writer
  may be appending to, and in a log that is not the last. A flush creates the
  next log before the writes in flight on the old one have finished, so the
  reader can find that older log torn.
- **An older log that grew while the newer ones were read** is stale too. The
  reader can read the older log, miss a write that lands in it afterwards, and
  then see later writes in the newer log, which is a hole. So once the replay
  is done, the reader checks that every log but the last is still the length
  it read. If it is, any write still to land there comes after everything the
  reader saw.
- **A log that comes up short of the length the reader took** is stale too.
  The writer cuts a log back to its last record: a writable open cuts the log
  it carries on in, and a write whose append or sync fails cuts away what it
  left past it, or the write or flush after it does (`write(batch, sync)`,
  above). A reader reads a log by taking its length and then reading that
  many bytes, so a cut between the two leaves it asking for bytes the file no
  longer has. The first writable open with a WAL of a directory Pebble closed
  makes such a cut, since Pebble ends every log it closes with an eleven-byte
  EOF trailer that is not a record, and so does one after a crash that tore a
  record. Unlike a deletion, a cut reaches a file that is already open, so for
  a log it is the read that is checked and not only the open. The new open
  finds the log as the cut left it. A cut after the read is caught by the
  length check above when the log is not the last; a write's cut reaches such
  a log only after a flush failed between creating the next log and moving to
  it. On the last log nothing catches it, and an open's cut needs nothing to:
  it removes only what any replay stops before. A failed write's cut can come
  too late, though: a reader that read the log while the write waited on its
  sync has replayed its record, and keeps a write whose caller was told it
  failed.

Real damage looks the same as a race to a reader, and is told apart by
persisting: it fails every open, and the error says what it met. So does a
writer that retires files faster than a reader can open the database — one
flushing every millisecond, which retires a log each time, outruns a reader
that has to start a process first — and then the retries run out on a race
rather than on damage. A scan that resumes in a new open after the last key
it returned is not one snapshot: the entries before the retry are as of one
open, and those after it as of the next.

### Creating a database

`open_with(.., Options::new().create_if_missing(true))` writes a database where
there is none, as Pebble's `CreateIfMissing` does. **It is a setting and not a
`create()` of its own because Oxia's call site cannot tell the two cases
apart**: `newKVPebble` builds a path from the namespace and shard and hands it
to `pebble.Open`, whether the shard has been on this node all along or arrived
a moment ago. A caller that cannot distinguish them should not have to, and
keeping the decision inside the open also keeps it under one lock, where two
opens racing to create one directory cannot both write it.

It is off by default, so an `open()` of the wrong path says so rather than
handing back an empty store, and an open that may not create never makes the
directory either.

What gets written is the least a database can be: `MANIFEST-000001` holding one
snapshot edit of an empty version — the same edit a rotation writes, of a
version set with nothing in it — an empty `000002.log`, and iteration one of
both markers. Pebble reaches almost the same place from further away, creating
at `FormatMinSupported` and upgrading, which is why its own directories carry
`marker.format-version.000003.016`; a marker's iteration says only which of
several is current, and `compat/wal-replay --checkpoint` has been making that
claim about a roble-written iteration one since M4.

**The log is there so the directory is complete when the creation returns.**
With the WAL on, a `write` that could not be recovered is not acknowledged (§4).
An open that finds no log to resume creates one, as Pebble's open does, because
a Pebble killed in its own open can leave such a directory ("Opening and
recovery"); but a created database does not lean on that, and reads as whole
before anything has opened it.

**The manifest marker goes last**, after the format version, because it is the
marker that makes a directory read as a database: until everything it names is
in place it must not be written. `checkpoint` does the same, for the same
reason — written the other way round, a checkpoint interrupted between the two
left a directory an open read as a database whose format version had never been
recorded. Pebble's own creation does write them that way round, and an open
finishes what it leaves only when it holds nothing ("Opening and recovery"), so
a checkpoint interrupted that way round is refused as soon as it holds data.

**A directory with no manifest marker is created in only if it holds nothing
anyone wrote.** Every database file there has to be one that a creation or a
destroy leaves when it stops: `LOCK`, a MANIFEST, an empty log, or
`marker.format-version.000001.016`. Those are written whole again, or swept as
the open ends. To refuse them would leave a directory no open will ever read
again, for a failure between the two markers.

Anything else is refused before a file is written or removed, and the operator
clears the directory: a table, a log that is not empty, a later iteration of a
marker, a `CURRENT` or an `OPTIONS` file. That may be a database that lost its
manifest marker, or both, to a copy or a removal that stopped, and a creation
would drop what is left of it without a word. No creation leaves such a
directory, and no destroy does but one that ran out of room ("`destroy()` and
`disk_usage()`"). A file no database owns decides nothing and is left alone:
Oxia keeps one of its own in the directory, written before the open that creates
the database.

Pebble refuses less: a log with a record in it, and not a table, which it
deletes. The price of refusing more is that a removal that stopped there, whose
rest used to be made a new database, now has to be finished by hand.

Two numbers are worth stating. The MANIFEST takes file number 1 and the log 2,
as Pebble's do, and the edit says 3 comes next, so the first flush numbers its
table past the log rather than beside it. And the first key written to a
created database is numbered **10**: Pebble keeps 0 for a key a compaction has
proven to be the last of its kind and 1 to 9 for uses it has not found yet, so
an open clamps the next sequence number up to `base.SeqNumStart` whatever the
MANIFEST says — and roble clamps in the same place, since without it a database
with nothing committed, created by roble or by Pebble, would number its first
key 1. The constant is not importable, so `harness/db-fixture`'s `db-created`
fixture pins it: a database Pebble made and wrote one key to, whose table reads
`seq=10..10`.

**The directory's own name is made durable as well.** Syncing a directory makes
the names in it durable, and not its own: a power loss that takes that takes the
whole database, however old it is, and Oxia's member then forgets a term it
acknowledged. So the directory is created with its missing parents and each
parent is synced, up to the closest one that was there already, included, as
Pebble's `mkdirAllAndSyncParents` does. Every writable open does it, also of a
directory that is there, because whoever made it may have died before the sync;
`checkpoint` does it for its own. A read-only open syncs nothing, as Pebble's.

Unlike Pebble's, one level is made at a time and its name is synced before the
next is made, and the name of the closest directory that was there already is
synced first, so its parent has to be one that can be synced too. Made all at
once, a creation that stops before its last sync leaves directories whose names
are not durable, and the open after it finds the database's directory there and
syncs its parent alone: the levels above stay as they are for good. Made one at
a time, a stop leaves at most one such name, that of the deepest directory,
which is the one the next open syncs.

As built, the replay stops at the first record of the **last** log that does
not read, and the store carries on writing from there — first cutting the file
to that point, which drops what was half-written and was never acknowledged. A
record that does not read in an *earlier* log is corruption and refused,
because a later log exists only if that one was finished. Nor does a log end
cleanly where a chunk under another log's number begins, the bytes of a
recycled file's earlier life or a damaged number, or with fewer bytes than a
header ending a block the file does not fill: Pebble's reader ends a log
cleanly only at its EOF trailer, a block's zero padding, or the end of the
file after a record or a full block, and its replay refuses an earlier log
that ends any other way. Both readers know the trailer by its log number
alone, tested before the chunk's length, so a chunk stamped as the trailer
where a record starts ends the log whatever length it claims.

One difference from Pebble's reader is kept on purpose. A valid middle or last
chunk where a record should start, which Pebble's skips to read on from the
next record (`nextChunk`), roble's refuses: the first part of that record is
gone, and reading on would drop the record without a word, the kind of hole
the rules above close.

The cut is what makes that last rule safe to apply to a log the store carried
on in. Written over rather than cut, a torn record longer than what replaces
it, or the bytes of a file's earlier life when the log is one Pebble recycled,
stays past the store's last record; the next flush creates a newer log before
its edit retires this one, and a crash between left a log that was finished,
by this rule, and does not read to its end — which Pebble refuses too, since
it replays every log but the newest strictly (`strictWALTail`). Pebble never
meets this, because it never appends to a log it replayed: its open flushes
what it replayed and starts a fresh log. `compat/differential` found it by
killing roble in such a flush. A write whose append or sync fails leaves the
same kind of bytes past a running store's last record, and they are cut the
same way (`write(batch, sync)`, above).

The cut is made where the last record that reads ends, which is not always
where the reader ended the log: past that record it steps over what it takes
for a block's padding. Carried on past that, the store put its next record
where no reader looks for one, and the writes a reopen took were gone at the
next. A store carrying on where a record ends may find too little of the block
left for a header, and pads it out first, as that record's own writer did.

And when there is no last log to carry on in, a writable open creates one, as
Pebble's does. Pebble's open moves the MANIFEST past every log it replayed
before it creates the next, so killed in between it leaves a directory with
no log at or past the minimum; `compat/differential` found that too, by
killing Pebble in its open.

That rule is looser than §6 states in one way, and the looseness is
deliberate: it tolerates a torn record anywhere in the last log, not only at
its tail. Telling a torn tail from damage in the middle of the same file would
mean deciding what the bytes after it were supposed to be, and stopping at the
last record that reads is the answer that keeps every record the replay could
read.

What it does not keep, since the cut, is the bytes after the damage: records
that might have read past a record damaged in the middle of the last log are
cut away by a writable open, where before they lay on disk until the store's
own writes covered them. Nothing reads them either way — the replay has
stopped before them, and the store's next record goes where they begin — so
the cut loses nothing a reader could have had; it does remove what someone
examining the file by hand afterwards might have wanted. A read-only open cuts
nothing.

Note that `Wal::Off` leaves an **empty log file** behind rather than no log
file, so the question an opener asks is whether a log holds a record, not
whether one exists — Oxia's own configuration has a log file in the directory,
holding nothing but the eleven-byte EOF trailer. A store writes into that log
rather than starting a new one, which is why no new file number is needed and
no MANIFEST has to be written before a write can be logged. A store with
`Wal::Off` writes nothing to it, and its first flush retires it with every
other log the open replayed (`flush()`), so a directory it has flushed holds
no log at all — and an open that writes with a WAL creates one, as it does for
any directory with no log at or past the minimum.

## 7. The format crate

`roble-format` encodes and decodes Pebble's files. It has no I/O, no async, no
runtime, and no knowledge of an engine, which is what makes it fuzzable and
testable against golden files on its own, and what makes the first milestone
useful before anything else exists.

```text
format/src/
  key.rs            internal keys: user key, sequence number, kind, trailer
  block/mod.rs      row-oriented block builder and in-place reader, including
                    the Pebblev3+ value prefix byte on every SET
  block/restart.rs  restart arrays, prefix compression, seek within a block, and
                    stepping either way. The cursor holds a position and is
                    handed the block per call rather than borrowing it, which
                    is what lets the block cache own the bytes and an iterator
                    hold both (§8)
  value_block.rs    value blocks, value handles, and the value index — read only.
                    The metaindex value is a block handle *plus* three width
                    bytes, without which the index cannot be read
  filter.rs         rocksdb.BuiltinBloomFilter
  props.rs          properties block, metaindex, block properties
  footer.rs         footer, magics and versions per table format
  rangedel.rs       v2 range-deletion blocks
  sst/reader.rs     table reader: footer, metaindex, index, blocks
  sst/writer.rs     table writer
  batch.rs          Pebble batch repr
  manifest.rs       version edits; the new-file tag and the backing-table tags are
                    how a range-key or virtual table announces itself, and both are refused
  record.rs         32 KiB block record framing: legacy (MANIFEST), recyclable
                    (WAL), and the EOF trailer that ends a closed log
  files.rs          file names, NNNNNN.log, marker.manifest.*, marker.format-version.*
```

Blocks are **searched in place**, as encina's nodes are: a reader binary-searches
the restart array and then scans within a restart interval, without decoding the
block into owned values. This is what lets an uncompressed cached block be the
bytes that came off the disk.

**A block the cache holds is searched through a summary of its restart keys**
(`Summary` in `block/restart.rs`). A binary search over the restart array
reads one restart key per step, each in its own part of the block, and in a
block the CPU has not cached each read is a miss that waits for the
comparison before it to say where the next one is. On the benchmark's 16 KiB
blocks, with seven restart points each, a seek took 0.74 µs in such a block
and 0.12 µs in one the CPU held: about four misses in a row, the interval
included. The summary keeps, for each restart key, the eight bytes of its
user key that follow the prefix all of them share, as a big-endian integer,
and that prefix once; the search compares the integers and reads restart keys
only where the target's eight bytes tie with one's. It is made at a block's
first seek, when the block has usually just been read, and kept beside the
block in the cache (§8). It took the same seeks to 0.47 and 0.10 µs. Over
the benchmark's in-cache store, five rounds in rotated order against the
build before it: `get` 1.14x, `floor` 1.08x, `scan-short` 0.99x, and a full
scan, which never reads a summary, 0.97x, where a second copy of the build
before it ran 1.00x, 1.00x, 1.02x and 0.98x. Past the block cache, with the
store in the page cache and the same five rotated rounds, `get` was 1.02x and
`floor` 1.04x of the mean of two copies of the build before it, which
differed by 4% between themselves: building a summary at nearly every seek
there does not show. The summary is handed to the seek beside the block
rather than carried inside the `Block` view: that view is made on every scan
step, and grown by a field it ran the full scan at 0.89x.

**Two more changes to the seek measured nothing, and were left out.**
- Reading a byte of every line of the interval before scanning it overlaps
  the scan's misses. It saved 0.01–0.02 µs of a seek in a block the CPU had
  not cached, cost 0.01 µs in one it held, and over the in-cache store the
  difference was inside the noise.
- Comparing each scanned entry only from the byte where it can first differ
  from the target, which prefix compression makes known, timed the same as
  comparing it whole: 102.9 ns against 102.9 in a block the CPU held, and
  461 against 464 in one it did not.

## 8. Memory and caches

**Caches belong to the thread.** A `Caches` value is created per runtime thread
and passed to every store opened on it through `Options`, holding:

- a **block cache**, keyed by (file number, offset), with a budget in bytes
  and S3-FIFO eviction (below);
- a **table cache**, open readers with their index and filter blocks, bounded by
  count — **unbounded by default**, as RocksDB's `max_open_files` is, because
  a bound smaller than the store is a cliff: a store with more tables than the
  cache reopens one on nearly every lookup, and reopening a table is its
  footer, metaindex, properties, index, filter and tombstones rather than a
  file handle. At 243 tables against a budget of 128 that cost `floor`
  fifty-five times. The budget remains settable and a deployment should set
  it, because an open reader still costs a file descriptor: hundreds of shards
  of a few hundred tables each will pass a default `ulimit -n` of 1024.

Both are keyed by **store and file number**, not by file number alone. File
numbers are per database, so two shards on one thread both have a table
000007; a cache keyed by the number alone hands one shard the other's table,
which is a wrong answer rather than an error. Pebble has the same problem and
solves it the same way, with a per-database cache id.

The table cache evicts with CLOCK rather than LRU, as encina's leaf cache does:
a second-chance bit per entry and a hand that sweeps, which costs one bit and
no reordering on a hit, where an LRU would write to shared state on every read.
An entry arrives with its bit clear, so only a hit buys it a reprieve from the
sweep, and only one. An entry larger than the whole budget is not cached at
all, by either cache, since evicting everything to make room for one oversized
thing is worse than not caching it.

**The block cache evicts with S3-FIFO** (Yang et al., SOSP 2023). It keeps
what CLOCK costs on a hit, which is a count in the entry and nothing moved, and
adds what a cache in front of the page cache needs:

- A block comes into a small FIFO, 5% of the budget. When it reaches the end
  it moves on to the main queue if it was read while it waited. Otherwise it
  leaves, and its key goes into a ghost queue that remembers as many keys as
  main holds blocks. The ghost holds keys alone, outside the budget.
- A block that misses while its key is in the ghost comes back straight into
  main.
- Main is a FIFO with reinsertion: a block read since it last reached the end
  goes round again with one hit fewer, counting up to three, and one not read
  leaves.
- A scan's read-ahead holds every block of its window, held or not. A block
  held already stays where it is, with its hits.

**The page cache is why.** A miss here is a read the kernel answers from its
own cache when it can, so a block both hold is memory spent twice. A lookup
past memory brings in mostly blocks that are read once, and a CLOCK keeps each
of those for about as long as the kernel keeps its pages. Held twice, they
push out the blocks that are read again. In the small queue a block read once
leaves after a twentieth of the budget, while its pages are still in the page
cache, and main keeps the blocks read again.

A short probation alone is not enough, and the ghost is for that. A segmented
CLOCK whose probation held 5% of the budget read as little as RocksDB past
memory, until the lookups moved: a block read again only after it had left
probation never got back in, so the old hot blocks stayed. After a `get` phase
over another distribution, YCSB C needed 1.22x the device reads of the same mix
after one over its own, and D 1.42x, against RocksDB's 1.02x. With the ghost,
such a block gets in on its second miss.

**Measured past memory** (six million records, one core, a 512 MiB cgroup,
three rounds, each figure the median of the rounds' ratios), against RocksDB
with the same block cache: device reads over the whole YCSB phase, and
operations a second, CLOCK then S3-FIFO.

| block cache | YCSB | device reads | rate |
|---|---|---|---|
| 8 MiB | C | 1.28 → 1.27 | 0.95 → 0.96 |
| | D | 1.51 → 1.52 | 0.89 → 0.90 |
| 128 MiB | C | 1.30 → **1.06** | 0.88 → **1.04** |
| | D | 1.39 → **1.11** | 0.90 → **1.05** |
| 256 MiB | C | 1.15 → **1.02** | 0.91 → **1.02** |
| | D | 1.14 → **0.99** | 0.93 → **1.05** |
| | E | 0.96 → 0.95 | 0.97 → 0.97 |
| | F | 1.05 → 1.01 | 1.01 → 1.03 |
| 352 MiB | C | 1.06 → **0.99** | 0.98 → **1.04** |
| | D | 1.04 → **0.94** | 1.03 → **1.10** |

In the standard bench beyond memory (`bench/run.sh`, three rounds), `get` ran
1.17x main's rate, `floor` 1.21x, and YCSB C and D 1.10x and 1.13x.

Most of the gain is the block cache missing less: at 256 MiB, 7% fewer reads
reached the kernel in C and 14% fewer in D, and the page cache answered a few
more of the rest. Past memory, an operation also cost up to 13% less CPU; in
memory the CPU is level (0.99x in C and D, where CLOCK against itself
measured 1.01x and 0.99x). After a `get` phase over another distribution,
S3-FIFO needed 1.08x (C) and 0.98x (D) the device reads of the same mix after
one over its own, against RocksDB's 1.11x and 0.97x. At 8 MiB the page cache
does nearly all the caching, the two policies are level, and most of the gap
is the kernel's read-ahead (below). The small queue's share is half the
paper's 10%: in a diagnostic build that could set either, with the advice
below taken, 5% went to the device 1 to 3.5% less often at 128 to 352 MiB,
and the two were level at 8 MiB.

**Taken: telling the kernel the reads are random.** Every table is advised
`POSIX_FADV_RANDOM` as it is opened, before its first read
(`Disk::advise_random`, a hint that does nothing off Linux). RocksDB advises
the same on every table it opens, and Pebble opens its tables with
`vfs.RandomReadsOption`. Unadvised, the kernel could read ahead past a block a
lookup missed, and with an 8 MiB block cache that was most of the gap above: a
lookup read 1.8x RocksDB's bytes from the device in C and 2.0x in D, and the
pages it brought in for nothing took the place of pages later lookups would
have found. The store's other files, which it reads start to end, are not
advised.

**A compaction reads ahead for itself**, since the advice turns off the
read-ahead it relied on. A forward step that lands on a block it does not hold
reads that block and the ones after it in one call, while they sit together
and fit `COMPACTION_READAHEAD` — 2 MiB, RocksDB's default
`compaction_readahead_size` — and keeps the bytes on the iterator, out of the
block cache, until it has stepped through them (`OpenTable::block_once`). The
first block, a seek and a step back read one block: `merge` positions every
input before it reads on in any, and spans read there would all be held at
once. A span goes with its last block, so a merge holds one for each input it
is part way through: one per L0 sublevel it takes and one for the level below,
which is five (10 MiB) at L0's compaction threshold and up to thirteen at its
stop-writes line.

**Measured** as above, against RocksDB with the same block cache, S3-FIFO alone
(measured again beside it) and then with the advice and the spans:

| block cache | YCSB | device reads | rate |
|---|---|---|---|
| 8 MiB | C | 1.30 → **1.00** | 0.96 → **1.04** |
| | D | 1.49 → **1.02** | 0.95 → **1.02** |
| 128 MiB | C | 1.05 → **0.94** | 1.04 → 1.08 |
| | D | 1.12 → **0.98** | 1.06 → 1.05 |
| 256 MiB | C | 1.01 → 0.99 | 1.03 → 1.04 |
| | D | 1.00 → 0.97 | 1.06 → 1.08 |
| 352 MiB | C | 0.99 → 0.97 | 1.00 → 1.02 |
| | D | 0.95 → 0.94 | 1.07 → 1.08 |

At 8 MiB that is 23% (C) and 31% (D) fewer device reads than S3-FIFO alone,
of half the bytes, and 17% and 13% less CPU an operation. Across the table an
operation now reads 0.91–0.98x RocksDB's bytes from the device, where it read
1.04–2.01x. In the standard bench beyond memory (`bench/run.sh`, three
rounds, on the advice and spans before the asks below), `get` ran 1.03x
S3-FIFO alone, `floor` 1.01x, `scan-short` 1.10x and YCSB E 1.07x, with B,
C, D and F within 2% and A at 0.95–0.97x. In memory the phases were within
4%, but for `scan-rev` at 0.84–1.00x, and YCSB A, B and C within 2%, with D,
E and F at 0.83–1.01x. Run alone on the same binaries, five or six rounds
each, A past memory and `scan-rev`, D, E and F in memory came out at
0.99–1.04x.

**A long scan reads on through an open of its own**, since the advice took
its read-ahead away as well. Once a scan going forward has walked a window
past its first whole one, the next window it has to read opens the table's
file a second time, advised `POSIX_FADV_SEQUENTIAL` (`Disk::reopen_sequential`),
and the scan reads that window and the rest of the table through it. Advice
holds for one open file description, and this is a new one, so the kernel
reads ahead of the scan there and of nothing else: the table's own open,
which every other read goes through, stays advised random. It is opened
through `/proc/self/fd`, which reaches the file the table has open even after
its name is gone. A scan moving on to the next table of its level carries its
read-ahead with it (`TableIter::first_onward`) and opens that table again at
its first block, which it reads alone (below), and the rest in whole windows,
where it would start over from one block through the table's own open, as a
seek does; a level sought to a table starts it as a seek. Pebble does the
same: its iterators ask a table for 64 to 256 KiB ahead with `readahead(2)`,
and once that stops growing reopen it with sequential advice
(`switchToOSReadahead`).
It replaced asks for the 4 MiB after each window read (`POSIX_FADV_WILLNEED`
on the table's own open), which waited for the same window and carried the
same way, and the parts were measured with them, on the beyond-memory store:

- The window it waits for keeps short scans out. Reading ahead from the
  first whole window on, 1 MiB at a time, `scan-short` read 1.9x its device
  bytes; with the window, what it read without.
- The carry: 7.04M records a second against 6.46M without it, the medians of
  five rounds each.

**Measured** with the walk's window as the first read through the second open,
before the change below, on the beyond-memory store: the standard bench's scan
phases in its order (`scan-rev`, `scan`, `scan-short`, 256 MiB), three rounds,
against S3-FIFO alone, the asks and RocksDB, each figure the median of the
rounds:

| phase | S3-FIFO alone | with the asks | with the reopen | RocksDB |
|---|---|---|---|---|
| `scan`, M records a second | 7.90 | 6.81 | **7.36** | 4.32 |
| `scan-rev`, M records a second | 4.57 | 4.44 | 4.50 | 1.04 |
| `scan-short`, k scans a second | 11.4 | 12.2 | 12.0 | 10.5 |
| `scan-short`, device KiB a scan | 94.4 | 21.9 | 21.9 | 17.4 |

`scan` ran 0.93x S3-FIFO alone's rate (0.92 to 0.96x in the rounds), 1.08x
the asks' and 1.74x RocksDB's. Over eleven rounds in three sets — these, five
more in the same order and three of `scan` alone — it ran 0.92x S3-FIFO
alone's rate and 1.05x the asks'; in one set it swung from 0.68 to 0.98x
S3-FIFO alone, for a reason not found. The advice and spans alone, measured
with the asks, had left `scan` at 0.61x. Its reads reached the device about
1.1 MiB at a time, against 775 KiB with the kernel reading ahead on the
table's own open and 650 KiB with the asks. `scan-short` read what it read
with the asks: no short scan walked far enough to open its table again.

**The first read through the second open is its block alone.** On a walk's
first read the kernel reads ahead a few times what was asked for (four times
with the VM's `read_ahead_kb`, twice at 128 KiB) and brings all of it in as
4 KiB pages; each read-ahead after that comes in folios four times the size
of the last. It starts so on every walk, through a new open or through one
kept from an earlier walk. With the walk's 256 KiB window as the first read,
the first MiB of every table a long scan went on into came in 4 KiB pages:
24% of the pages entering the page cache during the scan, against 1.6% with
the kernel reading ahead on the table's own open, where a scan reads one
block first. With the block alone it is the first 64 KiB, 2.0% of the pages.
Against main after the scan-step rework (edbd4f2), five rounds each on the
beyond-memory store, `scan` then ran 1.04x main's rate (1.03 to 1.08x in the
rounds, main against itself 0.98 to 1.03x) at 67.6 ns a record against 70.9;
with the window first it had run 0.92x, at 75.1. Its reads reach the device
about 775 KiB at a time, as main's do, where with the window first they came
1.0 to 1.2 MiB at a time. `scan-rev` and `scan-short` ran as they did with
the window first, and in memory with an 8 MiB block cache a record cost 1.00x
main's CPU. Why it passes main was not measured; most likely it is the carry,
which reads each table after the first in whole windows from its second block
on, where main starts over from one block.

What it costs:

- Settle, the compactions after the load, takes 6–11% longer: a span is a
  read the compaction waits on, where the kernel's read-ahead ran beside it.
  Load and settle together cost about 2% more CPU (1.5%, 3.5% and 2.7% in the
  three rounds) and read 7% fewer bytes from the device; settle made about as
  many device reads as before.
- The span's size: in five rounds of load and settle, 1 MiB made 14% more
  device reads than S3-FIFO alone and took 9% longer, 2 MiB 3% more and 6%
  longer, and 4 MiB as many and 2.5% longer, at the same CPU and bytes. 2 MiB
  is RocksDB's default, and the rule fixed before measuring was to take it if
  CPU, device reads and memory each stayed within S3-FIFO's spread, which they
  did.
- With the walk's window as its first read, a long forward scan past memory
  ran below S3-FIFO alone's rate, at 1.05–1.07x its CPU a record: the 4 KiB
  pages above, 24% of those entering the page cache during the scan, against
  2% with the kernel reading ahead on the table's own open and 98% with the
  asks. In two profiles of each, adding the pages, with the cgroup charge and
  the reclaim it set off, took 6% of the CPU against 2%, and the synchronous
  read-ahead each table starts with took 4% against 0.4%. Reading the block
  alone first is what took that away. Keeping one second open with each
  table, shared by its scans, would not have: two walks through one open each
  start again from 4 KiB pages. The opens themselves cost next to nothing: an
  open of `/proc/self/fd`, its advice and its close took about 1.0 µs in a
  loop, against 0.6 µs to open the file by its name, and a pass opens each
  table once, about 490 a second here, 0.05% of the CPU.
- In memory the second open costs a scan little. With every block in a
  256 MiB block cache a scan reads no window and opens nothing again. With an
  8 MiB block cache every window is read from the page cache, where the second
  open's read-ahead finds its pages already in place, while each ask had the
  kernel look 4 MiB of pages up one by one. Over five rounds at 8 MiB a record
  cost 0.99x the asks' CPU and 1.00x S3-FIFO alone's, inside S3-FIFO's spread
  against itself (±3%), which is too wide to show the asks' 2.5%; the fastest
  rounds took 95.2 ns a record, against 94.7 for S3-FIFO alone and 96.0 with
  the asks. At 256 MiB, where S3-FIFO against itself spread ±20%, the reopen
  fell inside that spread in `scan` and `scan-rev`.
- `scan-rev`, which the kernel does not read ahead for, made as many device
  reads as before. On the advice and spans alone it ran 0.99, 0.95 and 0.88x
  S3-FIFO alone's rate in the standard bench's three rounds, and level in two
  rounds of the scans alone. A backward walk never opens its table again, and
  with the reopen it read the same bytes in as many device reads as with the
  asks, at 0.99x S3-FIFO alone's rate in the three rounds of the table above.
- A lookup never opens its table again: YCSB C and D with an 8 MiB block
  cache made the asks' device reads an operation over the phase (1.00x in
  both), 0.97 and 0.95x RocksDB's.

The VM these ran on has a disk whose `read_ahead_kb` is 8192, so its kernel
reads as much as 8 MiB ahead on a table's own open and, advised sequential,
16 MiB on the second. Set to 128 KiB, the usual default, the reopen ran 0.99x
the asks' rate and both 1.19–1.21x S3-FIFO alone's, three rounds each: the
kernel then reads 128 KiB ahead on the table's own open and 256 KiB on the
second, while it read each 4 MiB ask whole — it reads no more of one
`WILLNEED` than the larger of `read_ahead_kb` and `max_sectors_kb`, which is
4 MiB on the VM and often about a MiB elsewhere. So the reopen made about
three times the asks' device reads, 242 KiB each against 670–710. The VM's
disk is served from its host's page cache, which makes a device read cheap
there; what the extra reads cost on a real disk was not measured.

Reading the block alone first gives some of that back at 128 KiB. In five
rounds against main after the scan-step rework (edbd4f2), the scan ran 1.22x
main's rate there (1.18 to 1.25x in the rounds, main against itself 1.00 to
1.02x), where with the window first it ran 1.27x: 0.96x the window first's.
Three earlier rounds, without a second copy of main and on an older kernel,
had given 1.14x and 0.91x. With so little read-ahead there are few 4 KiB
pages to save (the first 32 KiB of a table against 256 KiB), while the kernel
takes three more steps to reach its 256 KiB, each a device read the scan waits
on: the scan was on the CPU 89% of its time against 95%, and its reads came
197 KiB at a time, against 241. So the block first is the faster of the two
with the VM's `read_ahead_kb` (1.13x) and the slower with the usual default
(0.96x), and is past main's rate with both, where the window first falls below
it with the VM's. A first read of 64 KiB, between the two, ran 1.04x the block
alone's rate at 128 KiB but 0.94x with the VM's `read_ahead_kb` (five rounds
each), 0.98x main's there: the first 256 KiB of each table came in 4 KiB
pages, 6.5% of the pages, and the rest in folios a quarter the size of the
block alone's at the same offsets.

A node runs hundreds of shards, so a per-store budget — encina's model — would
either waste memory on cold shards or starve hot ones. Dividing one node budget
by the number of threads keeps roble's total within a configured bound, which is
the property encina insists on, while sharing within a thread. The sharing needs
no atomics: it is all within one thread, behind `Rc`.

**Alignment is the cache's problem, not the caller's.** A block is 16 KiB at an
offset that is not aligned, so a read covers the enclosing aligned span and the
block cache keeps the block, not the span. Frames are size-classed rather than
encina's uniform 4 KiB, since blocks vary and a value block or a two-level index
partition may be larger.

**As built, the block cache holds decoded blocks on the heap, and neither
size-classed frames nor span-aligned reads exist yet.** Both serve direct I/O,
and direct I/O is not what the engine does today (§10): a frame pool with no
aligned reads to fill it would be machinery with no caller. They arrive
together, and the cache's shape — one owner of a block's bytes, keyed by store,
table and offset — is what they slot into. What does exist is the budget and
the eviction, which are what bound a node running hundreds of shards.

That span-aligned read is also the only place direct I/O can live. The
structures that find a block are small and unaligned — a 53-byte footer at the
end of the file, a metaindex of a few dozen bytes, a MANIFEST of partial chunks
— and `O_DIRECT` refuses such a request with `EINVAL` instead of serving it. So
`Disk` accepts any offset and any length (§10), and an implementation that reads
in aligned units aligns them itself. roble tried the other order first, setting
`O_DIRECT` on the open and declaring alignment the caller's business, and every
unaligned write failed on Linux while passing on macOS, where `F_NOCACHE`
carries no such contract. Direct I/O returns with the frames, as a disk that
aligns what it is handed, and the cost until then is the page cache's second
copy — which is what Pebble pays today.

**Compression is where "no allocation on the read path" breaks.** A Snappy block
must be decompressed into a buffer, so a cached block is no longer the bytes
that were read, and a miss allocates. Compression is recorded per block, so
writing everything uncompressed is fully format-compatible, and it keeps
in-place search, zero-copy reads and a cache whose budget is exact. **roble
measured the trade** (`bench --compression`, §14) and compresses L1 and below
with Snappy by default, leaving L0 as read, which is how Oxia runs Pebble.
Reading Snappy and Zstd is required regardless, for files Go wrote (§3).

**As built, an uncompressed block is kept in the buffer it was read into** —
which for a while it was not. A miss copied the block out of its read to drop
the five-byte trailer, so the read path paid the very copy and allocation that
the paragraph above credits uncompressed blocks with avoiding: two block-sized
allocations and a 16 KiB copy per miss, found by counting what each kind of
lookup allocates rather than by any timing. Keeping the read buffer took `get`
from 255,830 to 281,456 a second (1.10x) and `floor` from 204,016 to 219,310
(1.075x), on one pinned core over a store several times the cache, where a
miss is the common case. A miss still allocates three times per block: the
buffer itself, which the cache then owns; the `Rc` the cache shares it
through; and the I/O runtime's box for the operation, which is compio's
(`tests/missed_block_memory.rs`). A seek into the block makes a fourth, small
one: the summary of its restart keys (§7), which stays with the block while
the cache holds it. The budget counts the block's bytes and not the summary,
as it does not count the cache's own bookkeeping; a summary is eight bytes a
restart point and the prefix its restart keys share, 87 bytes for a 16 KiB
block of the benchmark's records (0.54%). The in-cache benchmark's peak RSS
went from 211 MiB to 214.

**Memtables** are arenas of a configured size, 4 MiB to match Oxia. A store's
memory is its memtables plus its share of the thread's caches plus its
compaction buffers, and the budget covers all three. The first of the three is
a bound rather than a hope because a write enforces it: what a store holds
across every memtable it has is `Options::memtable_size` plus one batch (§4,
§6).

**A store's memtable is allocated at its budget, not grown to it.** The arena
grows as a `Vec` does while it is under a megabyte, and the first time it needs
more it goes in one step to all it will hold. Grown by doubling all the way, it
reallocated at every power of two and held the old copy and the new while it
moved: a 64 MiB memtable passed 43 MiB on its way to its 56 MiB flush line,
took an 86 MiB allocation and held 129 MiB for the copy, which made it the
largest thing a store held at its peak in YCSB A — and left a 56 MiB memtable
in an 86 MiB allocation afterwards. The bound above counted keys and values
and was right about them; it was the arena around them that ran to twice it.
Pages are resident only once written, so a budget-sized allocation costs what
the memtable holds; and below a megabyte nothing changes, so an idle store's
memtable — Oxia runs hundreds — is not handed its budget for a few writes.
With the benchmark's own samples made smaller as well, roble's peak in YCSB A
and F in cache went from 47–68 MiB over RocksDB's to within 3 (`bench/`).

**All it will hold is more than the budget**, because the budget counts keys
and values and the arena also holds every record's header and links, about
eighteen bytes a record. Reserved at the budget alone, a 64 MiB store's arena
of 36-byte keys and 128-byte values was full at 58 MiB of keys and values,
before the flush took it, and doubled to 128 MiB for the last few: a 64 MiB
copy every memtable of a load. mimalloc keeps freed memory for a second before
it returns it, so the copies and the arena before were all still resident at
the load's peak, 239 MiB against 134 MiB live — and since a block that large
goes back into whole 32 MiB chunks that any small allocation in between can
claim, one unused 270 KiB allocation per phase took that peak to 265 MiB. So
the arena now reserves the budget plus an eighth, for the batch that crosses
it (§5), at the rate the records of its first megabyte paid for bookkeeping.
The load's peak fell to 141–149 MiB, and YCSB C's in cache to 229 MiB, or 233
with the pad (`bench/`).

**The table of newest versions is sized with the arena.** Beside each
memtable, a store that reads single keys keeps eight bytes for each three
quarters of a record the arena will hold (§5): 0.3 MiB beside a 4 MiB
memtable of 36-byte keys and 128-byte values and 4.5 MiB beside a 64 MiB
one, 7% of the budget, and more where records are smaller, over a third of
it at 16-byte keys and 8-byte values. It goes to its whole size in the write
that takes the arena to its own, and for the arena's reason: a table that
doubled its way there would allocate while the store is warm, and a write
into a warm store allocates nothing. Unlike the arena's, its pages are
written as soon as it is made, and a refusal would end the process. So a
table past 64 MiB, which a budget near a gigabyte asks for, is left to
double.

**A budget of 4 GiB or more gives the arena no size to go to.** Its offsets run
out before a memtable holds that much (§6), and the largest such budget,
`u64::MAX`, is how a caller turns the budget off. So it counts as none, and the
arena grows as a `Vec` does all the way. It also does when the allocator
refuses what a smaller budget comes to, as it may when that is more than the
machine has: the memtable may never hold that much, so a refusal does not end
the process.

### Where a warm scan step goes

**On Linux, a scan step is CPU-bound, and what it costs is the work done in
it.**
- **Setup.** The benchmark VM is aarch64 Linux, with the bench pinned to one
  core.
- **Before.** A forward step over a store in the block cache cost 74 ns of CPU,
  and a reverse one 84. CPU over wall was 92%, which is the VM's ceiling.
- **After.** Three changes to the loop took those to 33.5 and 48.1. Pebble's
  own steps over the same store cost 34.5 and 51.8.

| 25 batches, 256 MiB of blocks | `scan`, CPU a record | `scan-rev` | to 259ebe7, same rounds |
| --- | --- | --- | --- |
| 259ebe7 | 74.3 ns | 83.9 ns | |
| each entry decoded once, its value read out of the block's bytes, the step's helpers inlined across the crate boundary | 54 ns | 67 ns | 0.72, 0.79 |
| a turn of the merge that makes no future unless a source has to read | 36.5 ns | 48.5 ns | 0.49, 0.58 |
| a key told from the last by its trailer | 33.5 ns | 48.1 ns | 0.45, 0.58 |

How these were measured:
- **Runs.** Each figure is a median over five rounds, with the arms rotated
  each round. The first change's figures come from three rounds of their own.
- **Ratios.** Each ratio is the median of the per-round ones.
- **A/A.** Two builds of 259ebe7 came out at a median of 1.003 forward and
  1.002 reverse of each other, with single rounds from 0.91 to 1.21. Runs 1.15
  to 1.2x slow turn up mid-cell on this VM. None crossed the 1.4x that would
  have excluded it.

**The second row is the cost the laptop's table below puts at 0.6 ns.**
- **Before.** At 259ebe7 a forward record went through eleven `async fn`s, and
  none of them suspends when the block is cached:
  - `Scan::next`, `advance`, `top` and `take_newest_visible`;
  - `value_into` on the source, the level, the table iterator and the open
    table;
  - `next` on the source, the level and the table iterator.
- **What that cost.** Each of those futures was still built, polled and
  dropped, keeping in it the locals that live across an `.await`. Their drop
  glue alone was 4% of a step.
- **Now.** The turn is a plain function. It stops where a source has to read: a
  table to open, the next block, or a value in a value block. It hands that one
  read to an `async` one, `Scan::take_waiting`.
- **The gain.** That took about 17 ns off a forward step and 19 off a reverse
  one.
- **Going further did not pay.** Making `Scan::next` build no future unless it
  waits measured 0.970 forward and 1.002 reverse against this. That is inside
  the spread of two builds of one tree, so it was not kept.

**The third row is Pebble's `nextUserKey`.**
- Going forward, the versions of one user key arrive with strictly falling
  trailers.
- So a top whose trailer has not fallen is on another key, and is not compared.
- That makes the heap's order of a key's versions load-bearing, as
  `Scan::take_newest_visible` says.

**Larger stores, against Pebble in the same rounds.**
- **Arms.** CPU a record for roble at 259ebe7 and now, and for Go Pebble, with
  read-triggered compactions off.
- **Pebble's cache.** Pebble was given 128 MiB more block cache, for the
  memtables it charges to it.
- **Rounds.** Five rounds in memory, three past it. In every cell, two builds
  of 259ebe7 came out at medians of 0.97 to 1.03 of each other, with single
  rounds from 0.93 to 1.17.

| | `scan`: 259ebe7 → now | Pebble | `scan-rev`: 259ebe7 → now | Pebble |
| --- | --- | --- | --- | --- |
| 140 batches (~200 MiB), 256 MiB of blocks | 78.7 → 40.1 ns (0.49) | 34.3 ns | 88.1 → 50.9 ns (0.58) | 49.3 ns |
| 140 batches, 8 MiB of blocks | 90.5 → 49.2 ns (0.55) | 65.3 ns | 97.7 → 59.1 ns (0.60) | 77.2 ns |
| 600 batches (845 MiB), 512 MiB cgroup, 8 MiB of blocks | 102 → 57.6 ns (0.56) | 69.1 ns | 119 → 83.6 ns (0.69) | 207 ns |

**Past memory, what matters is the rate.**
- **Forward,** roble now leads: 15.1 M records a second against Pebble's 11.6,
  up from 8.8. Before this change Pebble led by 1.29x.
- **Backward,** roble went from 5.7 to 7.3, against Pebble's 1.5. Pebble reads
  backward with no read-ahead.

**With 8 MiB of blocks, roble spends 0.76 of Pebble's CPU a record.**
- A miss costs roble less: it reads a 256 KiB window, where Pebble reads each
  16 KiB block with its own `pread`.
- In cache, Pebble still leads a forward scan by 1.17x at 140 batches, down
  from 2.38x.
- At 25 batches, roble's forward step costs 0.97 of Pebble's.

**What is left.**
- **Forward,** at 140 batches:
  - the turn and its async shell are 44% of a step;
  - the heap's comparisons are 18%: `Heap::less`, `Heap::down`, and the level's
    key accessor;
  - the range-deletion check is 9%;
  - copies are 7%.
- **Reverse,** at 140 batches:
  - the turn is half of a step: `retreat`, `take_newest_visible` and
    `visible`. The step onto a kept entry is now inlined into
    `take_newest_visible`, which grew from 14% to 21% of a step;
  - copies are 16%, up from 8% before the change below. The rescan copies
    each key's shared prefix from the key before it, and each step copies a
    key back onto the cursor, where Pebble's iterator points into its cache;
  - in memcpy, 43% of the samples now fall on its first load from the source,
    where before its store led. That points at the copy of a shared prefix
    waiting on the stores that wrote the key before it a moment earlier. It
    was not measured further;
  - the block cursor's backward step and its rescan are 12%, down from 35%.
- **Lending** the key and value instead of copying them was not tried.
  - memcpy bounds what it could save, at about 7% of a step.
  - Part of that 7% is the cursor assembling the key, which lending would keep.

**The reverse step's block cursor.** It already kept the entries of the
interval it rescans (`Behind`), as Pebble's block iterator does (`cached`,
`cachedBuf`). What a third of a step went to was the work around that cache:
- **Every step.** Each one was a call across the crate boundary, and rebuilt
  the block it stepped in.
- **Every entry the rescan decoded.** Each one cost a call to `place`, one to
  the decode and one to `keep`, and its key was assembled on the cursor and
  then copied whole into the cache.

Now a step onto a kept entry is inlined and reads nothing of the block. The
rescan is one loop, with no call in it but its copies, that writes each key
once.

| `scan-rev`, CPU a record | 25 batches | 140 batches | 140 batches, 8 MiB of blocks |
| --- | --- | --- | --- |
| before, two builds | 46.8, 47.3 ns | 49.5, 50.4 ns | 59.5, 59.1 ns |
| now | 42.5 ns | 45.6 ns | 53.4 ns |
| now, to each build | 0.904, 0.904 | 0.908, 0.912 | 0.896, 0.882 |

- **Runs.** Five rounds in each cell, with the arms rotated each round. Each
  ratio is the median of the per-round ones. The change ran below both builds
  in 5, 4 and 4 rounds.
- **Before.** The tables above describe the tree before this change, measured
  in their own rounds. Its row here is that tree again, built twice and
  measured in the same rounds as the change.
- **A/A.** The two builds came out at medians of 1.000, 1.006 and 1.016 of
  each other, with single rounds from 0.84 to 1.13.
- **The rule.** It was fixed before the first cell was read: 0.97 or below
  against each build, in at least four rounds of five, in two cells of three.
- **Nothing else moved.**
  - Forward scans came out at 1.005 to 1.040 of the builds, above both in 3,
    3 and 2 rounds of five. At 140 batches they came out 0.3% to 1.3% above
    those of the first half alone (below), in every round.
  - At 25 batches, `get` came out at 0.975 and 0.970, and `floor` at 1.017
    and 1.014.
  - None of these reached 1.03 against both builds, the rule's mark for a
    regression.
- **The first half alone.** The inlined step onto a kept entry, with the
  rescan unchanged, came out at 0.96 to 0.97 at 256 MiB of blocks, and tied
  at 8 MiB.

**What the laptop measured.** On an M-series laptop, a step whose block is
already in the block cache cost about 28 ns, and taking work out of it
repeatedly measured nothing.
- **Method.** Each variant was measured in situ, against a control that walks
  the same entries in one non-resumable loop.
- **Breakdown.** A step there was roughly:

| | of a ~28 ns step |
| --- | --- |
| the `async` layering, on a path that never yields | ~0.6 ns |
| cloning the `Rc` the block cache handed out, and re-reading the block's restart count | ~1.7 ns |
| walking `self` → `Rc` → `Vec` → the data to rebuild the block | ~0.4 ns, at the noise floor |
| the cursor's state living in memory rather than in registers | the remaining ~11 ns |

- **Paired and alternated runs, each one reverted:**

| | forward scan | note |
| --- | --- | --- |
| lending the value instead of copying it | 1.01 | §6 |
| not copying the key in the merge | 1.0032 over 20 runs | cost `floor` 2.3% |
| caching the parsed block's shape | 0.947 | grows `TableIter` by 24 bytes |
| rewriting the merge as one stream | 0.921 | |
| dropping the `Rc` clone | 1.007 at 847 MB, 1.037 at 30 MB | 0.978 reverse at 847 MB |
| holding the block beside its bytes (`unsafe`) | noise | grows `TableIter` by 40 bytes |

- **Its conclusion.** Dropping the `Rc` clone paid on a store that fitted in
  the CPU's cache and not on one that did not. From that the laptop concluded
  that the step was latency-bound. Scan work then belonged at the memory the
  step waits on (read-ahead, block layout, direct I/O, §10), not at the
  contents of the loop.
- **The VM says otherwise.** On the VM, where roble is measured, that
  conclusion does not hold: the contents of the loop were half of a step. Why
  the laptop did not show it was not measured.

**What all of this is measured on, which is not yet Oxia.** A quiesced store,
scanned end to end, with point lookups drawn uniformly, in one process on one
machine. Every one of those differs from the workload §1 describes. Nothing
here mixes reads with writes, scans a short range rather than a whole table, or
runs while a compaction does, and Oxia does all three. So this section is a
conclusion about the benchmark before it is one about roble, and the standing
task is to make the benchmark worth concluding from: skewed and latest-key
distributions, short range scans, read-modify-write, and a background
compaction under the read phases.

## 9. Compaction

As built, `compact(level, tables)` does the merge and `pick()` chooses what to
feed it, with `compact_once()` joining the two. What a merge drops, and why
each is safe, is written out in `src/compact.rs`. A range tombstone is
written into the output only while a table below the output overlaps its
span, as Pebble writes one in its last snapshot stripe, and of the tombstones
stacked on one span only the newest is written. The keys a dropped tombstone
hid in the merge are dropped all the same. The output is split at `Options::target_file_size` — 2 MiB
for L0 and twice that for each level below, as Pebble's `TargetFileSizes` —
and a tombstone straddling a split is clipped at it, so the tables either side
meet at one user key rather than overlapping across it. A compaction out of L0
also ends an output at each L1 table it leaves in place, whatever the output's
size.

**A compaction out of L0 never leaves behind an older L0 table that overlaps
one it takes.** Two things take a deeper level's keys to be the older ones:
the deletion rule, which drops a tombstone with nothing below it, and a scan,
which passes a deeper level's keys inside a range tombstone's span without
asking their age (§6). A key compacted below something older than it is taken
for the older of the two. A deletion is dropped while the value it deleted
stays in L0, and a scan hides a key that `get` finds. `pick()` takes L0 whole.
`compact` takes the tables it is named, and refuses a pick of part of L0 that
would leave such a table behind. Pebble's base compaction keeps the same rule
by growing over the older tables (`internal/manifest/l0_sublevels.go`).

**A compaction out of L0 leaves an L1 table where it is, unread, if L0 has
neither a key nor a range deletion in its range.** It used to merge every L1
table between L0's first key and its last. A flush writes one table of
whatever came in since the last flush, so where writes land far apart that
table reaches over most of L1. Oxia stores a notification with each write,
under a key that sorts far from the data, so there each L0 table spans the
whole key space, and each compaction rewrote all of L1, the old notifications
with it, for the few tables that had something new. Pebble also takes every
table of its base level between the two ends (`setupInputs` in
`compaction_picker.go`); it keeps the ends closer by splitting a flush into
several tables (`FlushSplitBytes`).

- **What decides it** (`Db::touched` in `src/compact.rs`) is a look at L0's
  range deletions and a seek in each L0 table. The key a seek finds answers
  for every L1 table before that key, so the tables that lie in one gap
  between L0's keys, as old notifications do, cost one seek together. This
  reads blocks, so it comes after the tables are claimed and the permit is let
  go, where no flush waits behind it. The claim covers the tables that stay.
- **No output spans a table that stays**, or L1's tables would overlap. The
  merge ends one at each of them. It does so past its last key too, where only
  range deletions are left to write: some may lie between two tables that
  stay, or after the last.
- **L1 holds more tables, and smaller ones**, because an output also ends
  where its size would not have ended it.

Counted on the simulated filesystem over 60,000 batches at Oxia's settings,
each 100 overwrites and a notification: compactions read 2.4 bytes and wrote
1.5 for each byte flushed, where they had read 5.5 and written 4.6, and rising
as L1 filled. L1 ended with 125 tables for 50 MB, where it had ended with 12.
A store flushed little and often ended with far more. After 3,000 flushes of
14 KB, L1 held 1,249 tables with a median of 2 KB, where it had held 2: each
compaction adds a table past the last one, and a table was merged again only
once L0 had something for it. Such tables are now written again as one (next).

How much it saves depends on how much of L1 is such tables. The bench's mix
with notifications (N, in `bench/README.md`) became 2.05 times as fast over
20 MiB of records, for half the CPU an operation, and 1.07 times over 200 MiB,
which fill L1 by themselves. YCSB's mixes, whose writes go everywhere, run as
they did.

**Small tables that growing keys leave behind are written again as one, once.**
Keys that only grow come out of every compaction out of L0 as one more small
table. No later key falls into it, so it stays, and it goes down a level as it
is (below). Nothing merged such tables any more, and Oxia's server, with two
busy shards, had 750 of them after six minutes, where it had had 116 before,
697 of them of notifications at a mean of 0.4 MB.

`worth_joining` in `src/pick.rs` says which are worth it: a run of neighbours
that are each under a quarter of what L1 cuts its tables at (1 MiB of 4), and
which together come to three quarters of that, or to eight times the largest
of them. The first writes a byte once more in all, where a compaction leaves a
few hundred KB behind. The second is for a store flushed little and often,
whose tables would take thousands to fill one: each time a byte is written
again it lands in a table about eight times the last.

No compaction is run for it. A run joins one that is due beside it:

- **A compaction out of L0** reads the runs of L1 tables it would have left in
  place (`Db::touched`). That is where such tables stand longest, since L1 may
  never pass its allowance and give any up.
- **A table that would be moved down** is written with the run it would lie in,
  if that makes the run worth it (`landing_beside`). Where L1 is full of
  records that meet L2, such a table leaves it at once, alone, and the run
  forms in L2.

What it must not do is undo the two rules around it, which are worth far more
than fewer files are:

- **Nothing new may lie between the tables of a run**, neither a key nor a
  range deletion of L0's, and each has to be newer than the one before it. One
  table in their place is then left alone as they were. Where keys come in no
  order, the next one may land in any gap, and would have the whole of the one
  table written again. With 300 keys so written, one a flush, each was written
  96 times over without this, and once with it.
- **The first and the last table L0 leaves in a stretch stay**, which ends an
  output at each. A run never shares a table with L0's keys, which would count
  it among the tables that are written again each time and send it down first.
- **Its bytes are not counted into what keeping a table of L1 costs** (below).
  The next compaction out of L0 does not read them.
- **The size is L1's at every level.** To a level whose tables are twice as
  large, or four times, every table L1 cut would be small.
- **A run is of 32 tables at most**, and a compaction out of L0 takes one of
  each stretch. A merge holds its inputs open, and a store that was written
  before there was this rule can hold hundreds of small tables. Without the
  limit the first compaction to find 240 of them read them all, and with it
  none read more than 38 tables. Where they are joined as they come, one at
  Oxia's settings reads about 15. What such a store holds in L2 already is
  joined only once another small table lands beside it.

Counted on the simulated filesystem with Oxia's settings and table sizes, over
4,000,000 records and 9,600,000 overwrites: 398 tables became 73, and
compactions wrote 14.3 bytes for each byte flushed, where they had written
14.0. With L0 compacted at four layers, 213 became 57, for 9.3 bytes and not
9.0. Inserts in key order with a notification for every 50 went from 145 to 91,
for 2.33 bytes and not 2.24. A store flushed every 16 KB had 919 and has 18.
That is the price, each such byte written once more. In the bench's mix with
notifications, at a 4 MiB memtable and two layers, an operation takes 2.9%
more CPU over 90 MiB of records, at 0.97 times the rate, and 4.4% more over
20 MiB, at 0.96 times, where notifications are most of what is written. At
four layers, and in a load in key order, there was no difference to see.
(Measured on a Mac, unlike the other figures here: the median over six rounds
of the ratio to the store before, two copies of which ran in each round and
came out within 1% of each other.)

Two other rules were counted and not taken. Letting the last small table join
every compaction until it is full is simpler, and wrote 27.5 bytes where 14.0
had been, since it writes the same bytes at every compaction. Holding small
tables back in L1 until a run forms there, and not joining them in L2, wrote
2.53 bytes for the inserts in key order: records that meet L2 went down in
their place.

**Below L0 a compaction takes one table: the one whose overlap with the level
below is the smallest share of its own size.** That overlap is what the merge
reads and writes again besides the table, so this is the pick that moves a
byte down for the fewest bytes written. It is RocksDB's `kMinOverlappingRatio`,
and Pebble's `pickCompactionSeedFile` picks the same way. The share is
compared by cross-multiplying, as the levels' scores are.

A tie goes to the largest table, and between tables of one size to the lower
file number. Most ties are between tables that meet nothing below. Those cost
the same to move for each of their bytes, and the largest takes the level
furthest down in one compaction. The file number used to decide alone, and it
kept the wrong tables in L1. One that compactions out of L0 leave in place
keeps its number and costs nothing where it is, yet it went first, and the
tables that each compaction writes again stayed. A load in key order leads
there, because L1 and L2 then hold different stretches of keys. Counted on the
simulated filesystem over 4,000,000 small records so loaded, with a
notification for every 20: in the next million overwrites, compactions wrote
5.8 bytes for each byte flushed, where they had written 11.6.

**A table that meets nothing in the level below is moved there, not
merged.** The table a level gives up is the one with the smallest share of
overlap below, and often that share is nothing: while a level fills the one
under it holds little, and keys written in order never meet what went down
before them. A merge of such a table read it, decoded it, and encoded,
compressed and wrote the same table again under a new number. Now the edit
takes the table out of its level and puts it in the next, the file where it
was: Pebble's move compaction, and RocksDB's trivial move. No block of it is
read and nothing is written, its reader stays open, and the blocks of it the
cache holds go on serving it, where a table written again came back cold.

Three kinds of table are merged as before:

- **A small one that lands among small ones**, once they are worth writing
  again as one (above).
- **One that holds a deletion**, of a key or of a range, which its properties
  count. A merge into a level with nothing under the table drops the
  deletion, and a table moved with it would keep it until something else
  wrote the table again. A move would still be sound: nothing of the version
  changes but the level the table is in, where it overlaps nothing, and all
  that was above it is above it still.
  The store knows which of the tables it wrote since it opened hold none
  (`Db::holds_no_deletion`). It opens any other to read the count. Opening
  every one only to move it kept it open from then on, where the table cache
  has no bound on its readers: no read had asked for the table, and it stayed
  open until a compaction took it out of the store.
- **A table of L0**, which is a whole memtable and uncompressed, where the
  levels below hold tables of their own size in their own compression.

Over a load of six million records and the settle after it, compactions read
2,049 MiB before and 1,469 MiB now, with 168 tables moved and the store the
same size at the end; over 1.4 million records, 334 MiB and 197 MiB, with 34
moved. Load and settle together spend 0.88 of the CPU a record over the six
million, 0.84 over the 1.4 million and 0.94 at a 4 MiB memtable, and the
settle of the six million takes 2.1 s where it took 2.9 (`bench/`, one core
and 512 MiB, five rounds beside two copies of the store before). Where writes
land all over a store whose levels are full there is little to move: in
Oxia's mix and in YCSB A at a 4 MiB memtable it is a twentieth of what
compactions read, and their CPU an operation did not move.

**A table of L1 that costs more to keep than to move goes before any other.**
Every compaction out of L0 writes the L1 tables it has keys for again, and the
share below says nothing of that. As overwrites go on, L2 comes to hold
records from all over the key range. A table of records in L1 then always
meets some of them, while one of old notifications still meets nothing. By the
share alone the notifications went down, where they had cost nothing, until L1
held little but records, and from the fifth million overwrites on compactions
wrote 14 bytes for each byte flushed whichever way ties went.

Both costs are in bytes read of the level below for each byte that goes down
into it. Moving a table costs its share. Keeping it costs what the last
compaction out of L0 read of L1 for each byte it took out of L0, or nothing if
that one did not write the table again. The fewer bytes of such tables L1
holds, the less each compaction out of L0 reads, and the more of L2 each of
them lies over. With writes spread evenly the two costs have the same product
whatever L1 holds, so their sum is the smallest where they are equal. That is
where such a table stops going first.

- **A table's sequence numbers tell** whether the last compaction out of L0
  wrote it again. All the keys L1 had before are older than those that came
  out of L0, and such a table holds both.
- **The store remembers three numbers** of that compaction (`OutOfL0` in
  `src/pick.rs`): the oldest sequence number it took out of L0, and the bytes
  it read of L0 and of L1. They change only when the next one lands, and so
  only along with the version, and a seeded run replays them. They are not on
  the disk, so a store that has just opened goes by the share alone until it
  has compacted L0 once.
- **One compaction stands for those to come.** One unlike the others sways the
  picks until the next, which is as many tables as it takes to bring L1 back
  under its allowance.

Counted as above, compactions write 7.4 bytes for each byte flushed in the
first million overwrites, more than the 5.8 they wrote by the share and the
size alone, and 5.9 to 6.5 in each one after, where they had come to write 14.
L1 ends with 17 MB of records and 49 of notifications, where it had ended with
66 and 1. Over 285 MB of larger records they write 11, where they had written
13. Where L0 has keys for every table of L1, all of them are written again and
the share decides, as before. Inserts in key order settle at about 2.5 bytes,
as before, but after 5 million records and not 9 million. Until then old
notifications pile up in L1, and they write less than 2.

The bench's mix with notifications ran 1.32 to 1.68 times as fast in three
rounds, for half the bytes written, over 640,000 records (90 MiB) with a 4 MiB
memtable and L0 compacted at two layers, as Oxia does. The bench has no flag
for the layers, so its `src/engine.rs` was built with
`l0_compaction_threshold(2)`. At four layers, roble's default, a compaction
out of L0 takes twice as much, so L1 may hold more records before the two
costs meet. There the mix ran as before, within the noise, over 20, 200 and
850 MiB. In YCSB's A to F, over 200 MiB, it changed no pick.

The smallest share replaced taking the largest table, which looked like the
cheaper rule and was not. A merge cuts its outputs by an estimate that leaves
out the filter it writes afterwards, so a table's size grows with the entries
it holds. Where writes land at many places at once, the tables holding the
most are the ones spread widest over the key space. An index that appends
under thousands of prefixes at once, each at its own end of the key space,
showed what that does. Over 100 million batches the largest pick locked onto
the two ends of the key space:

- An L1 table it picked overlapped 31 to 40 times its size in L2, against a
  level mean of 7 to 8.
- An L2 table it picked overlapped 89 times its size in L3, against 2.8.
- With 20,000 prefixes, 54 MiB of L1's 64 never left it.

The smallest share wrote 546 and 676 bytes per batch, at 5,000 and 20,000
prefixes, where the largest table wrote 2,565 and 3,611. That is ten times
what the flushes wrote, where the largest table had written up to 55 times.

**A table a range deletion above it hides entirely leaves the version
unread.** Before it picks, `compact_once` drops every table under L0 whose
keys all lie under a range deletion in a level above it, each key older than
the deletion over it (`Db::drop_hidden`, `hidden` in `src/pick.rs`). It is one
edit that only deletes, with no table read or written: Pebble's delete-only
compaction, which Pebble runs by default. A merge would read such a table only
to drop every key in it. The deletions weighed are the ones the store has
learned of its tables, from the tables it writes and the ones it opens, as it
learns their entry counts. It keeps only those of tables still in the version
and above the deepest level holding a table, which have something below them
to hide. A store that has just opened
drops nothing under a table until something has opened or written that table;
Pebble reads every table's deletions in the background after it opens.

Two of Pebble's checks have no counterpart here:

- **A snapshot.** A roble snapshot holds the version it was taken on, and the
  sweep keeps that version's tables (§5), so a drop takes nothing a snapshot
  can see.
- **The oldest deletion of a run.** Pebble merges a table's abutting deletions
  and holds a table below against the oldest of them. A trimmer's deletions
  abut, each over the next stretch of keys, and the keys written between two
  of them are newer than the first, so that rule keeps exactly their tables.
  Here a table is held against the newest deletion over each stretch its keys
  lie in.

L0 tables are never dropped, as in Pebble.

**L0 sublevels.** L0 is the one level whose tables overlap, so a read may have
to look in several of them — but not in all of them. Partition L0 into layers
within which no two tables overlap and a read consults at most one table per
layer: the number of layers is L0's read amplification, and the number of
tables is only an upper bound on it. Ten tables flushed from disjoint key
ranges are one layer and one seek.

`Version::l0_sublevels` computes it by Pebble's rule
(`internal/manifest/l0_sublevels.go`): take the tables oldest first by the
largest sequence number each holds, and put each one a layer above the highest
layer holding a table it overlaps. Two things stay true at once — no two tables
in a layer overlap, and a newer table is always above any older table it
overlaps, so a read walking down the layers meets the newest version of a key
first. Two tables that only *touch*, where the first ends at the sentinel a
range deletion leaves, do not overlap and share a layer (§5).

**Everything that measures L0 measures it in layers**, which is what Pebble's
thresholds are in: `l0_compaction_threshold` and `l0_stop_writes_threshold`
both, and the compaction debt with them, since a debt weighed against an
allowance has to be in the allowance's unit. Ten tables flushed from ten
different key ranges are one layer, so a store that writes in key order is
left alone where counting tables would have called it a backlog of ten.

A bound that does not decode falls back to the table count, which is the upper
bound on the layers. It cannot happen to a database that opened — the ordering
check decodes every bound — and a picker is not where anyone would want to find
that out.

A compaction is paced in units of work (`crate::work`): every
`Options::compaction_unit` entries it hands the executor back and resumes, so
a reader or a writer on the same core waits a slice rather than a merge. The
unit is entries and not time, because §10 keeps a store off the clock, and a
job that yielded on a timer would stop a seeded run replaying.

**The walk of the memtable a flush writes out is paced by the same unit**, and
for the same reason once a flush runs beside the writes rather than inside
one. A 64 MiB memtable is a few hundred thousand entries to read and encode,
and in one piece that is tens of milliseconds in which nothing else on the
core runs — invisible while the write that asked for the flush was waiting on
it anyway, and the whole of what is left once it is not. The rest of a flush
is waiting on a disk, which costs the thread nothing.

**A write hands the thread back too**, once, before it takes the write permit,
whenever something is flushing or merging beside it. That is the same bargain
from the other side, and without it the rest of this section does not happen:
a store with the WAL off awaits nothing that is ever pending on a write — no
log append, no disk — so a writer in a loop polls to completion every time and
the task it just told there was a flush to do never gets a turn. It would be
found out at the budget, where the write waits for the flush it starved, and
at L0's depth, where it waits for the merge. The cost is a trip through the
executor, and it is paid only while something is actually running.

**What runs it.** A flush that wrote a table runs the compaction the picker
chose, before it returns, unless `Options::disable_automatic_compactions`
says otherwise — Pebble's switch of the same name, wanted for the same two
reasons: a caller that would rather compact when it knows it is idle, and a
test that names its own inputs. So a store that is written to keeps itself in
shape without the caller ever naming a table, and the two are timed apart:
`roble.flush.duration` ends where the flush does, and the compaction's time
is its own.

**One compaction per flush**, which is the analogue of Pebble's one
concurrent compaction. A flush adds a single table to L0 and a compaction of
L0 takes all of it, so one per flush more than keeps up with the level a
flush fills; below L0 the levels trade off, because the picker's next answer
is whichever is furthest past its allowance. What a flush deliberately does
*not* do is drain a backlog it did not create, since its caller is waiting on
it — Pebble answers that with the stop-writes thresholds a write stalls on,
and roble owes those. An **idle** store drains its backlog in its own merge
task, which asks the picker again whenever the version changes (§9, "Flushing
and compacting in tasks of their own").

Compaction is the cost encina does not pay, and the only background CPU work in
roble. Leveled, with L0 counted in sublevels, and a **picker** — the component that
decides, each time compaction can run, which level and which of its files to
compact into the level below, by scoring every level's size against the target
size for that level and taking the worst, as Pebble's does. Compatibility
constrains the files a compaction produces, not when it runs or what it picks,
so the picker is roble's own and can be simpler than Pebble's to start.

**Where a merge's CPU goes, and what building a table no longer costs.**
Settling a store of six million records on one core, the merge is 87% of the
CPU. Of all of it, Snappy's encoder is 29%, a tenth of that clearing its own
table for each block; building the output's blocks 12%; the reads and writes
12%; reading the inputs 8%; the tables' bounds 6%; checksums 3% (`bench/`, one
core and 512 MiB).

Building the table cost more than the file asks for. Every entry had its key
encoded into a buffer made for it and copied twice more, was compared twice
with the key before it, and was compared with both of the table's bounds,
which took a fresh copy of it as the larger. The prefix it shares with the
key before was counted a byte at a time, and each block was copied once more
to be handed to the compressor. Now:

- **A key is encoded once**, into a buffer that changes places with the last
  key's, and a block's separator is the last key added, not a copy kept for
  it.
- **One comparison with the key before** says both that the key is in order
  and whether it is another version of that one.
- **The shared prefix is counted eight bytes at a time.**
- **A block goes from its builder to the table's bytes** with no copy between.
- **A key past the largest bound**, as every key of a table is after the
  first, takes that bound's place in its buffer and is not weighed against
  the smallest.

The tables are the same bytes, and a test pins them. Load and settle together
spend 0.92 to 0.94 of the CPU a record over six million records, 0.90 over
1.4 million at a 4 MiB memtable and 0.95 at 64 MiB, and the settle of the
six million alone 0.88 to 0.94 (five rounds beside two copies of the store
before, twice). The mixes
moved less than their own noise, but for YCSB A at a 4 MiB memtable, which
ran at 0.94 to 0.95. What is left in a merge is mostly not the writer's: the
encoder, and the merge's own copies of each key and value.

**Where it runs.** On the owning thread, cooperatively, paced in **units of
work** exactly as encina paces a large merge: a compaction merges a slice, yields
to the executor, and resumes. The reasons are encina's reasons: no locks, no
`Send` requirement, and a seeded run replays, since nothing reads the clock
unless the env says it may (§10). Compaction *scheduling* is part of that: a
picker that consulted a timer or an RNG would break replay, so it consults
neither.

The risk this accepts is that a compaction competes with foreground work on the
same core. For Oxia it is a reasonable bet — many small shards per core, 4 MiB
memtables, so each compaction is small — but it is a bet, and the fallback is
designed in rather than discovered later:

**Offload is a capability of the env.** A compaction's inputs are immutable
files and its output is new files plus a version edit, so the boundary is clean:
an env that offers a compaction executor gets handed a job that owns its own
buffers (not the thread's frames, which are `Rc`), and gets back an edit to
apply. The default executor runs the job cooperatively on the calling thread.
Start there; add the pool when a benchmark asks for it.

**What the bet is worth, measured.** Holding the whole process to one CPU is
the comparison this bet needs, since a rate measured with six cores free is
roble's one core against RocksDB's six (`bench/README.md`, "One core, 512 MiB").
Over 6,000,000 records on one core each, roble loads at **1.08x** RocksDB's
rate for 0.82x its CPU — where with six cores available RocksDB loads 1.85x
faster than roble. The load comparison was a core-count artifact, and
correcting it reverses the result.

The premise holds too. roble gains nothing from five more cores: across YCSB A
to F its rate moves between 0.98x and 1.01x of its pinned rate, which is this
section's "one store, one thread" measured rather than assumed. It is in fact
*faster* pinned — loading 1.19x and getting 1.09x what it does unpinned —
while spending 1.31x the CPU unpinned for identical `settle` work. The extra
CPU for the same output is what a flush landing on a core other than the
store's would cost: it reads a memtable cold in that core's cache and writes
blocks the store's core then has to re-fetch. That is the explanation the
numbers fit, not one they prove.

The bet's other half comes out worse. roble pays **1.66x** RocksDB's CPU to
reach quiescence on one core, and 1.87x on six: a cooperative compaction's cost
arrives later rather than never, and `settle` is where it arrives. And the read
gaps are not core-count artifacts at all — RocksDB's rate on the mixes moves
only 0.94x to 1.08x across the same five cores, so taking them away does not
close them. `floor` widens, from 0.51x at six cores to **0.31x** at one,
because pinning buys RocksDB 1.70x where it buys roble 1.03x. That asymmetry
fits the laptop's reading in §8, which the VM's scan steps did not bear out: a
step already missing to DRAM has no cache locality left to win, and RocksDB's
evidently had some.

One run per cell, on the VM of §12's benchmark note. The deltas quoted above
are far outside the spread those runs show, except `get-cold`, which moved
1.74x between roble's own two runs and is not quoted here for that reason.

**Write stalls.** Both of them, and both are a write waiting for work somebody
else is already doing rather than queueing up to repeat it. Pebble's
`maybeInduceWriteStall` is the shape: look, wait for the change underway, look
again.

A write short of room in a memtable makes the room itself — a flush, before its
batch is accepted (§4) — unless a change is already underway, in which case it
waits for that one and asks again, and often finds the room already made. That
is the backstop; the routine case does not reach it, because a store with a
task waiting on `Db::flush_wanted` was told there was a memtable to write
out an eighth of the budget earlier and that task is already writing it (§5).
A store without one has no such task to tell, and this is where it finds out.
A write short of a shallow enough L0 does the same with a merge:
`Options::l0_stop_writes_threshold`, Pebble's and the same twelve, which sits
above the `l0_compaction_threshold` at which the picker merely starts *wanting*
L0 compacted. Between the two a flush runs the merge and nothing waits; at the
upper one a write does.

Reaching that upper line also changes what the picker answers: L0 wins
outright, however much further past its allowance another level is. Pebble
arrives at the same place from the other direction — a deep L0 buys it extra
*concurrent* compactions (`compaction_picker.go`'s `l0ReadAmpCompactions`), so
the L0 merge runs alongside whatever was already going. A store that runs one
compaction at a time has no second one to add, so what it can do is make the
one it has the L0 one.

Neither stall depends on the WAL: a log append is not what a write waits on.
Oxia watches Pebble's `WriteStallBegin` events and counts them, so roble
exports the same two, as `roble.write.stalls` and `roble.write.stall.duration`
split by `roble.stall.reason`. **A write doing the work itself is not stalling**
and is not counted: nothing is waiting on anybody, and its time is in
`roble.write.duration` where the rest of that write's time is.

A store with `disable_automatic_compactions` is not stalled by L0 at all. It
owns L0's depth as well, and a write that waited for a merge nobody was going to
run would wait for ever — which is what Pebble does in that configuration, and a
worse answer than letting the caller have what it asked for.

**Flushing and compacting in tasks of their own.** A write that reaches the
line tells whoever is waiting that there is a memtable to write out (§5); a
flush that has written a table tells whoever is waiting that there is a merge
to run, and runs it where it stands if nobody is. `Db::flush_wanted` and
`Db::compaction_wanted` are the waiting, and the store opened to write spawns
the two tasks that wait, through `Env::spawn`:

```rust
for work in [Flush, Merge] {
    let worker = db.task_handle(); // the same state, counted until it ends
    env.spawn(async move {
        while worker.running() {
            match work {
                Flush => { worker.flush_wanted().await; /* if running: */ let _ = worker.flush().await; }
                Merge => { worker.compaction_wanted().await; /* if running: */ let _ = worker.compact_once().await; }
            }
        }
    });
}
```

Two waits and not one, because the two have to be able to run at the same
time. A merge is the longest thing a store does and holds no permit while it
runs, so a flush can go through the middle of one — but only if something is
there to run it, and one task cannot be in two places. A store told to leave
compaction to its caller (`disable_automatic_compactions`) spawns only the
flush task.

**The tasks hold the store's state, not the caller's handle.** `Env::spawn`
takes a `'static` future, so `Db` is a handle on an `Rc` of the state, and
each task holds a handle of its own on the same `Rc`. That is what makes
shutting down a question with two answers:

- **`Db::close().await`** stops the tasks, waits for the flush or merge in
  flight to finish and both tasks to end, and then releases the directory.
  It is Pebble's `Close`, and the shutdown that lets the directory be opened
  again at once.
- **Dropping the handle** stops the tasks too, but `Drop` cannot wait. If
  neither task is inside a flush or a merge, it releases the directory there
  and then: a task that is only parked does nothing more once woken but see
  the store stopped and end, and what it holds is state no file is open for
  writing in. If one is, the lock goes with the state, when that work has
  finished — so nobody opens the directory while files are still being
  written in it.

A failure in the background has nobody to be returned to. A failed flush is
asked for again after the next write, and one that keeps failing reaches a
write at the budget, which flushes inline and gets the error itself; a failed
merge is not asked for again until the version changes. Both are logged and
counted.

The tasks are not part of the API, and nor are the waits: a test that pins
which side does the work turns the store's own off
(`Options::background_tasks(false)`, hidden) and runs the loop by hand, and
the CLI, which does one thing and exits, opens without them. That keeps §12
intact as well: a failure sweep that counts operations can ask for a store
whose operations do not depend on when a runtime polls a detached task.

Both waits are level-triggered and asked again on every poll, so a task that
starts after the work appeared is told at once rather than waiting for an
event that may not come. The exception in each case is work that **failed**,
which is not wanted again until the thing it would read has changed: for a
compaction, the version, since the picker gives the same answer against the
same one; for a flush, a write, since until then it would write out the same
memtable to the same disk. Either way a task told to go again at once would
spin rather than retry. That is "later" with no clock to say when (§10).

A failure is said twice over, because a compaction often has nobody to return
an error to — a flush swallows the one it scheduled, and a task running one was
told to by a flush that has already returned. `roble.compaction.errors` counts
it by what went wrong, and a `tracing` event at warn carries the store and the
error. The facade only, and without `attributes`: roble emits events and never
opens a span, and it stays silent, and reads no clock, unless the application
installs a subscriber.

## 10. Concurrency and I/O

Reuse encina's shape: a store opens in an `Env`, which opens its files and runs
its tasks, and all I/O goes through a `Disk` whose requests move owned buffers.
A request is any byte range: a disk may not refuse an offset or a length, which
is what rules `O_DIRECT` out of the open and puts it under the block cache
instead (§8). `Db` is `!Send` and `!Sync`, and not `Clone`: one thread's
tasks share it through an `Rc`. `DefaultEnv` uses compio.

**A store owns its filesystem.** `Clone` is on the trait because a store
keeps the `Fs` it was opened in rather than borrowing it, which is what makes
a store a `'static` value: `Env::spawn` takes `'static` futures, and a store
that borrowed its filesystem could be owned by nothing but the stack frame it
was opened on — so a compaction could only ever run inside the call that
started it. Both implementations were already handles, `FileFs` a unit struct
and `SimFs` one `Rc`, and an implementation holding real state is expected to
do the same. This is what a compaction running behind the caller's back needs
and not all of what it needs: a compaction holding the one change permit (§5)
for the length of its merge makes a flush wait for it whichever way round
they are, so the permit has to be narrowed to the edit — with per-table marks
so that two compactions cannot choose the same inputs, as Pebble's
`compacting` flag does — before moving the work off the caller's stack buys
anything.

**What has to change, and why.** encina has one file, created once. An LSM
creates, renames, links and deletes files constantly, and its correctness
depends on directory syncs. So the env grows a filesystem, which is Pebble's
`vfs.FS` in Rust terms:

```rust
pub trait Fs: Clone {
    type Disk: Disk;
    /// Held for as long as this process owns the directory.
    type Lock;

    fn create(&self, path: &Path) -> impl Future<Output = Result<Self::Disk>>;
    fn open(&self, path: &Path, access: Access) -> impl Future<Output = Result<Self::Disk>>;
    fn remove(&self, path: &Path) -> impl Future<Output = Result<()>>;
    fn rename(&self, from: &Path, to: &Path) -> impl Future<Output = Result<()>>;
    /// A hard link, which `checkpoint` wants; falls back to a copy.
    fn link(&self, from: &Path, to: &Path) -> impl Future<Output = Result<()>>;
    fn list(&self, dir: &Path) -> impl Future<Output = Result<Vec<PathBuf>>>;
    fn mkdir_all(&self, dir: &Path) -> impl Future<Output = Result<()>>;
    /// Makes the directory's entries durable, which marker rotation needs.
    fn sync_dir(&self, dir: &Path) -> impl Future<Output = Result<()>>;
    fn disk_usage(&self, dir: &Path) -> impl Future<Output = Result<DiskUsage>>;
    /// Keeps out a second owner; `LOCK` in the database directory.
    fn lock(&self, path: &Path) -> impl Future<Output = Result<Self::Lock>>;
}
```

`Disk` keeps encina's design, with two changes: a read is a byte range rather
than whole pages, since there is no page size, and it keeps the request classes,
so a compaction's reads can be told apart from a lookup's — an LSM has more use
for that than encina does. It also takes two hints: `advise_random`, which a
store gives each table as it opens it, and `reopen_sequential`, a second open
of the file that a long forward scan reads the rest of a table through. On
Linux `FileDisk` passes the first to the kernel as `POSIX_FADV_RANDOM`, and
answers the second with a new open of the same file advised
`POSIX_FADV_SEQUENTIAL`. A disk with no use for them need not implement them
(§8).

And it has two syncs. `sync` is `fsync`: a file's writes, and all of its
metadata. `sync_data` is `fdatasync`: the writes and what reading them back
needs, the file's length and which blocks hold its data, but not the
timestamps every write changes, so that a file whose length does not change
between syncs, such as a preallocated log, is synced without a journal commit
for them. A disk that cannot tell the two apart syncs everything, as the
default does by calling `sync`. roble syncs its own files with `sync` alone.

Two details settled while writing it. A read that cannot be filled whole fails
with `UnexpectedEof` rather than coming back short: a partly filled buffer
cannot be told from a corrupt block, and the difference decides whether to
refuse a database. And `Fs` is a trait beside `Env` rather than methods on it,
because that is the seam Oxia already injects — it passes a `vfs.FS` and keeps
Pebble's scheduling and clock, so the two must be separable.

Everything else carries over: buffers are owned and returned, a disk that keeps
one cannot make roble touch memory it lends, a read in flight is polled from a
slot without a boxed future, and the store reads no clock — encina's
`real_time()` switch is not carried over, since nothing here paces by time, and
the one read left is the latency a meter provider asks to have timed. One owner per directory, through `LOCK`, and any
number of readers beside it, which take no lock (§6, "Reading beside a
writer").

Oxia injects a `vfs.FS` today, including `vfs.NewCrashableMem` in its tests, so
this trait is the same seam it already relies on.

## 11. API sketch

```rust
let caches = Caches::new(DEFAULT_OPEN_TABLES, 512 << 20);   // open tables, block bytes
let db = open_with(&DefaultEnv, "data/shard-3", Options::new().caches(caches)).await?;

let mut batch = db.indexed_batch();    // readable through itself
batch.put(b"/users/alice", b"...")?;
batch.delete_range(b"/sessions/", b"/sessions0")?;
let seen = batch.get(b"/users/alice", Comparison::Equal).await?;
batch.commit().await?;                 // as durable as the store's Wal setting
db.put(b"/users/bob", b"...").await?;  // one write, no index
db.flush().await?;                     // a table; the logs it covers can go

let last = db.get(b"/users/zzzz", Comparison::Floor).await?;   // Option<Found>, key and value

let snap = db.snapshot()?;             // one instant, every table kept from the sweep
let mut scan = snap.range(&b"/users/"[..]..&b"/users0"[..])?;
scan.first().await?;
while scan.is_valid() { /* scan.key(), scan.value() */ scan.next().await?; }
let other = snap.get(b"/sessions/7", Comparison::Equal).await?;   // outside those bounds
let mut buf = GetBuf::new();           // kept across reads, so a warm one allocates nothing
let hit = snap.get_into(b"/sessions/8", Comparison::Equal, &mut buf).await?;   // buf.key(), buf.value()

db.checkpoint("snapshots/3").await?;   // a directory Go Pebble opens
db.close().await?;                     // background work done, directory released

// A shard arriving on this node, where Oxia cannot tell new from returning.
let db = roble::open_with(&env, dir, Options::new().create_if_missing(true)).await?;

// Another process's database, read beside it without its lock (§6).
let ro = roble::open_read_only(&env, dir, Options::new()).await?;
```

The Oxia mapping, so the surface is complete rather than approximately right:

| Oxia `kvstore` | roble |
|---|---|
| `NewWriteBatch`, `Put`, `Delete`, `DeleteRange`, `Commit` | `db.indexed_batch()`, `put`, `delete`, `delete_range`, `commit` |
| `PutMarshalable` | `put_with(key, len, \|buf\| …)` |
| batch `Get`, `FindLower`, `KeyRangeScan`, `RangeScan` | indexed batch iterators (§6) |
| batch `Count`, `Size`, `Checksum` | `count`, `len`, `as_bytes` — the Pebble repr, so a checksum over it matches Go |
| `Get` with `ComparisonType` | `get` with `Comparison` |
| `KeyRangeScan`, `RangeScan`, `KeyRangeScanReverse` | `range`, stepped with `first`/`next`, or `last`/`prev` for reverse |
| `KeyPrefixIterator` with `Lookup` | `snapshot()`, then `range`, and `get` or `get_into`, on it (§6) |
| `Snapshot`, `SnapshotLoader` | `checkpoint`, and opening a directory of received files |
| `Flush`, `Close`, `Delete`, `DiskSpaceUsage` | `flush`, `close`, `destroy`, `disk_usage` |
| `pebble.Open` of a shard's path, new or returning | `open_with` with `create_if_missing` (§6) |
| `vfs.FS`, `CacheSizeMB` | `Fs` (§10), `Caches` (§8) |
| `SyncData`, `UseWAL` | `Options::wal`: `Wal::Synced`, `Wal::Buffered` or `Wal::Off` (§4) |
| Pebble metrics, write-stall events | OpenTelemetry via nanometer, as encina ([METRICS.md](METRICS.md)) |

## 12. Testing

Compatibility is the thing that can silently be wrong, so it is tested first and
in both directions.

- **Golden corpus.** A Go harness in `harness/`, pinned to the versions Pebble
  v2.1.7 requires, builds databases that
  exercise each structure of §3: two-level indexes, value blocks, range
  deletions, obsolete keys, every compression Oxia can produce — none, Snappy
  and Zstd, the last from the conversion profile — both checksum types, a WAL
  with recycled log files,
  tables at Pebblev2 and Pebblev3 as well as v4, and a checkpoint. It also
  builds the databases **roble must refuse rather than misread** — range keys,
  a virtual sstable, a MERGE key, the `oxia-slash-spans` comparer, a failover
  log segment — because a refusal that is not tested is a refusal that panics or
  half-reads instead. The files are committed. roble's tests read them and
  compare against the harness's dump of the same files.
- **Reads are judged against Pebble; what roble writes is judged against a
  model.** While roble could only read, the operations were Pebble's, so Pebble
  was both the only model available and the stronger one. The memtable is the
  first thing roble writes, so the `BTreeMap` model this section asks for
  finally has something to model — and it is worth having precisely because a
  skiplist reaches the same answers by a different route. Two `BTreeMap`s
  agreeing would say nothing. So `harness/read-probes` builds a database
  from a seeded, deliberately unkind history — a small key alphabet so
  overwrites and deletes pile up on the same keys, range deletions cutting
  across flushed tables, explicit flushes and compactions leaving overlapping
  tables in L0 above a compacted level — and records Pebble's answer to each of
  the five comparisons for every probe key. The BTreeMap model moves to M3.
  Two details that are load-bearing rather than incidental: the generator
  **refuses to write a fixture that collapsed into a single level**, because
  such a fixture tests the merge not at all and nothing else would notice; and
  `SINGLEDEL` and `DELSIZED`, which roble reads and never creates, are written
  by hand on keys the random rounds cannot touch, since both kinds have
  invariants a random mix would break and a kind that is never any key's newest
  entry never has its visibility tested.
- **Seeks are pinned separately from scans.** `harness/seek-probes` runs
  Pebble's own iterator over every table in the corpus and writes down what
  `SeekGE` and `SeekLT` answer for probes derived from that table's keys —
  each key, and the keys immediately either side of it. roble regenerates the
  file from its own seeks and compares the whole text. This exists because the
  full-scan dump cannot catch a seek that lands one block late, or one that is
  right but cannot be stepped away from afterwards. Values are recorded as a
  length and their leading bytes rather than whole: what a seek can get wrong
  about a value is the range it reads it from, and the values themselves are
  already pinned byte for byte by the scan.
- **Pebble's own test cases, where roble claims Pebble's rule.** Where a
  piece of roble is a pure function Pebble also tests in its own test data,
  roble runs Pebble's cases rather than writing its own: L0's sublevel count
  (`tests/pebble/l0_sublevels`, every `define` and `add-l0-files`),
  range-deletion fragmenting (`format/tests/pebble/fragmenter`, every
  `build`), reads over hand-built LSMs of range deletions across memtables
  and levels (`tests/pebble/range_del`, its `get` and `iter`), the level
  invariant (`tests/pebble/level_checker`), decoding and applying version
  edits (`format/tests/pebble/version_edit_decode`,
  `tests/pebble/version_edit_apply`), the point deletions a compaction may
  drop (`tests/pebble/tombstone_elision`), and the steps of an iterator over
  one source and over a snapshot (`tests/pebble/iterator`,
  `tests/pebble/snapshot`). The files are copied unchanged, with Pebble's licence beside them,
  and CI fails if they stop being the files at the pin. Only what roble shares
  is compared: the sublevel count, not Pebble's compaction picking, and the
  fragments, not how the test draws them.
- **Whole-database fixtures.** A file can be pinned on its own; a database
  cannot. Which table sits at which level exists only once a format-version
  marker, a manifest marker and a MANIFEST are put together and the MANIFEST's
  edits are replayed in order, so `harness/db-fixture` writes whole directories
  and dumps what Pebble's own reader finds in them. roble's `open` has to
  produce the same text. The fixtures are generated with compression off, which
  is not for realism but so their table sizes are the same on every
  architecture and the dumps can be compared exactly in CI.
- **Refusals have no Go counterpart.** Pebble will not write a database above
  roble's pin, and cannot be asked to write one with a comparer it does not
  have, so those directories are built by hand in the simulated filesystem.
  What those tests check is that roble refuses *for the stated reason*, not
  merely that it fails — a refusal that fires for the wrong reason is how a
  pin stops being a pin.
- **Round trip, both ways, in CI.** roble writes a database; the Go harness
  opens it, scans it, verifies it with the `pebble` tool, checkpoints it; roble opens
  that checkpoint and compares. Then the reverse. **This is the gate: a change
  that breaks it is a broken change**, including a performance change.
  `compat/wal-replay` runs it in twelve modes, and the strongest is `--created`:
  it is handed a path and nothing else, so when Pebble opens the result every
  byte in the directory — MANIFEST, both markers, the log, the tables — was
  written by roble. Every other mode starts from a database Pebble built, which
  leaves Pebble's own bytes in the parts roble did not touch.
- **Each engine kept out by the other's lock.** Taking turns on a directory
  is safe only while the two never hold it together. `compat/lock` has Go
  Pebble hold a store open while roble tries to open it, and the reverse, and
  requires each refusal to be the lock's. Pebble's lock is `fcntl(F_SETLK)`
  on the whole of `LOCK`; roble's is an open file description lock over the
  same range on Linux, where a `flock` and Pebble's lock would not see each
  other, and `flock` on macOS, where they do.
- **Both engines, in turn, on one random history.** Every mode above is a fixed
  scenario. `compat/differential` generates a seeded script of segments — puts
  over a small alphabet with values from a byte to past a log block, deletes,
  range deletions, flushes, full compactions, snapshots, indexed batches,
  checkpoints, walks, held iterators and checks — and hands each segment to roble or to Go Pebble in turn on one
  directory, so each opens what the other wrote: its tables, the layouts its
  compactions chose (Pebble's automatic ones included), its MANIFEST, and the
  log it left unflushed. Half of roble's turns flush and compact in the
  store's own tasks, beside the turn's reads, and half inline. The oracle is
  the script: each runner replays the
  segments before its own into a `BTreeMap` and, at every check, requires both
  scans and every comparison at every key to agree with it, and at every walk,
  an iterator over a range moved forty times — seeking, stepping, turning round
  — to be where the map says after each move. A held iterator is moved a few
  steps at a time across the turn, against the map as it was when it was
  made. A snapshot is read both ways
  against the map as it stood when it was taken, after the writes, flushes and
  compactions since. A read through an open batch sees the map with the batch's
  writes laid over it, and a commit applies them. A checkpoint is first opened
  by the other engine, in its next turn, as the taker wrote it; that and every
  later open checks it against the map as it stood when it was taken, then
  writes a few keys into it, as whoever receives a checkpoint goes on to do.
  Beside the map, both engines check the order the store keeps, that what
  lies above is newer than what it overlaps below: roble with
  `Db::check_levels` as it opens, at every check, in every checkpoint and
  before it closes, and Pebble with its own `CheckLevels` on every version it
  installs.
  One turn in three kills itself
  at a random point instead of closing, and the next, the other engine's, opens
  what it left: the script is cut where the killed turn stopped. Half the
  turns run with the WAL off, as Oxia's data servers run Pebble. The writes
  in doubt are the one under way and, with the WAL off, every one since the
  last flush the turn finished. They are decided by reading the store whole
  and finding how many of them, in order, it holds. With the WAL on every
  acknowledged write must be there and nothing else; with it off, every write
  a finished flush covered, then some first ones of the rest. CI runs ten seeds;
  `SEEDS`, `SEED`, `SEGMENTS` and `OPS` run more or replay one.
- **A number Pebble will not export is pinned by a fixture instead.** The first
  sequence number a key may be given is `base.SeqNumStart`, in one of Pebble's
  internal packages, so it cannot be asserted against the symbol the way
  `db-fixture` asserts the format-version pin. The `db-created` fixture is a
  database Pebble created and wrote one key to, and its dump carries the number
  Pebble gave that key. A Pebble release that moved it lands on a fixture that
  no longer matches, rather than in a roble that had quietly diverged.
- **Format fuzzing.** `roble-format` round-trips blocks, tables, version edits
  and batch reprs under `cargo fuzz`, and decodes arbitrary bytes without
  panicking — the corpus seeded from the golden files.
- **Damage is refused by the checksum, with the checksum on.** The fuzz
  targets turn checksums off and accept any error; the other half is that a
  flipped byte in any block is caught. `format/tests/corruption.rs` damages
  every block of every golden table in turn, across both checksum types and
  all three compressions, and the read has to fail with a checksum mismatch
  naming that block. `tests/corruption.rs` does the same to the blocks of
  two `db-reads` tables under a store, through its table and block caches:
  every `get`, both scans and a compaction must each give the undamaged
  store's answer or that mismatch, something must notice every block, and a
  compaction that fails must leave the version as it was.
- **Keys far larger than a block.** Every other test writes short keys, so a
  block holds many, a separator is short and a MANIFEST edit is one chunk.
  `tests/large_keys.rs` writes Pebble's own `testdata/large_keys` keys, which
  share a megabyte of prefix, and holds them to a `BTreeMap` through flushes,
  compactions that split between them, a MANIFEST rotation, reopens and a
  crash; then tears the two-megabyte edit naming such a table at every block
  boundary, which must open to the edit before. `compat/wal-replay
  --large-keys` hands the same store to Go Pebble.
- **Model-based property tests**, as encina's: random sequences of writes,
  deletes, range deletes, gets under every comparison, scans forward and
  reverse, flushes, compactions and reopens, checked against a `BTreeMap`, with
  a tiny cache and tiny memtables so flush, eviction and compaction happen
  constantly. `tests/model.rs` has a second sequence for the L1 tables that a
  compaction out of L0 leaves in place (§9): flushes that reach over all of L1
  with keys for little of it, and range deletions from one L1 table's bound to
  another's. CI runs 40 seeds; `ROBLE_MODEL_SEEDS` runs more, and
  `ROBLE_MODEL_SEED` replays one.
- **Invariant checker** after every step: levels in key order and
  non-overlapping above L0,
  sublevels consistent, every file referenced by the current version present on
  disk, every file on disk that roble *recognises* referenced or obsolete (never
  neither — a database directory also holds files that are none of roble's
  business, such as Oxia's `oxia-key-encoding-format` marker, and those are
  never deleted and never counted), sequence numbers monotonic, and the MANIFEST
  replaying to the version in memory.
- **Failure paths.** All I/O goes through `Fs` and `Disk`, so the simulated
  implementations fail or crash at any single operation, as encina's do: each
  scenario runs once to count its operations, then once per operation with an
  error injected there, once with a crash, and once with buffers withheld. A
  crash loses what no sync covered: written bytes, new names and removals alike,
  so a file removed since its directory was last synced comes back. After
  a crash, reopening must yield the state as of the last synced write — or as of
  the last `flush()` with `Wal::Off`, which is Oxia's configuration and so
  gets its own pass of every scenario. A half-written table, a torn log record or
  a half-rotated marker must leave the database openable. A caller that carries
  on past the error — writing, flushing, checkpointing, compacting and sweeping
  again, with the MANIFEST rotated on every flush — must still find every write
  the store acknowledged, live and in each checkpoint that returned, and every
  write it made durable after a reopen, with a crash first or without. That is
  what ends a store's recording at a failed change to the MANIFEST before the
  next table is written or file swept, and not only before the next edit: the
  record that failed may yet be replayed, and a table written under a number
  it gave out, or swept because the store carried on without it, is a write
  lost. Reads are swept the same way, with nothing cached so that every read
  reaches the disk: each read a lookup, a scan or a compaction makes fails in
  turn, and an answer must be right or an error. What met the error must be
  right afterwards too: the store on its next lookup, through the same buffer,
  and a scan once it is positioned again. Until then a scan is on no key and
  refuses to step, because a read that fails part way through a step leaves
  its sources wherever it found them, and stepping on from there reads a
  merge heap that is no longer one. A flush or a compaction interrupted at
  each operation, by a kill or an error, is also reopened and then crashed:
  the store after the crash must hold the version and the contents the reopen
  found, since the reopen read an edit that was written and perhaps not synced
  and acted on it (§6, the rotation every writable open makes).
- **A real process, killed.** `SimFs` is not what a store runs on, so
  `tests/crash_loop.rs` runs the store on `FileFs` in a child process — with
  its own background flushes and compactions on, small memtables and tables,
  and a MANIFEST rotated every few edits — and kills it with SIGKILL at a
  random moment, sometimes mid-recovery. The parent reopens and requires every
  acknowledged batch, and at most the one in flight, in every round so far.
  A kill keeps the page cache, so this is not a durability test; it is that no
  moment a process can die at leaves a directory that will not open, or one
  that lost or invented a write. CI runs 20 kills; `ROBLE_CRASH_LOOP_ROUNDS`
  runs more, as on the Linux VM, where the I/O goes through io_uring.
- **Overlap paths**, by the same method. Nothing the simulated filesystem does
  blocks — every operation finishes in the call that starts it, which is what
  makes a replay a replay — so two of a store's operations can never interleave
  there by accident, and the one thing a real disk guarantees is that they
  will. `SimFs::pause_at(n)` is one await, put where a test asks for it, and a
  scenario sweeps it over every operation of the first of two operations run
  together, exactly as the failure paths sweep an injected error. What must
  hold at every one of them is §5's rule: the database still opens, and it
  holds what was written to it.
  One await is not everything an overlap test needs. A claim about *being
  woken* cannot be made through a filesystem that never blocks — a future
  polled twice there is a future that has finished — so the two places that
  park a caller, the permit and the count of writes in flight, are driven by
  hand instead: `tests/change.rs` with an executor that polls only what was
  woken, and `crate::change`'s own unit tests with a waker that records
  whether it was called.
  CI measures coverage on every pull request (`cargo llvm-cov`), posts the totals
  as a status, and lists the lines and regions no test runs, such as the error
  branch of a `?`. An uncovered failure path needs a test or a written reason.
- **Many callers at once.** Every test above makes one call at a time, or
  two at a place it chose, and a shard is not used that way. `tests/stress.rs`
  runs four writers, four readers and a task that flushes, compacts and takes
  checkpoints, all on one store on `FileFs` with its own tasks on, so each
  suspends wherever its I/O puts it and the runtime picks what runs meanwhile.
  The oracle does not need the order. Each writer owns a slice of the keys
  and stamps every batch's number into the slice's counter, so a read that is
  one point in time — a scan, a snapshot, a checkpoint opened as a store —
  must see each slice exactly as it was after the batch its counter names,
  and that number must lie between the last batch acknowledged and the last
  begun when the read was made; a lone `get` must match the slice at some
  batch in that window. Held scans are moved by seeks and steps, and
  snapshots read by every comparison, while writes land underneath. The test
  fails if the calls never overlapped, or no write landed under a held read,
  since a run like that tested nothing. It runs with the log on, where a
  write waits on it, and off, where a write does no I/O of its own. A write
  that makes its sequence number readable before its log write rather than
  after its apply is caught at once with the log on. CI runs two seconds a
  pass; `ROBLE_STRESS_SECS` runs longer.
- **Benchmarks** on Oxia's shape: small records, a store per shard, batches per
  write, floor lookups, scans both ways, short range scans, YCSB's six mixes,
  one with Oxia's notifications, and a checkpoint. `bench/` runs roble, encina
  and RocksDB, each engine in a process of its own so the CPU time and the
  memory reported are its alone, and all deriving their keys, values and lookup
  order from one seed with the same generator.

  **There is no Go Pebble row.** There was one, from a driver under
  `harness/bench` written to these phases and this key shape, and it has been
  removed. `cmd/pebble`'s own benchmarks do not replace it: `ycsb` builds
  `user` plus a hash plus an MVCC suffix, `scan` builds a hundred thousand
  `key-` plus `uint32` records, and neither key shape is configurable — so they
  measure Pebble on *their* workload, not on Oxia's. What ends with the driver
  is the only like-for-like comparison against the engine roble exists to
  replace, `floor` above all, which no `cmd/pebble` benchmark performs at all. `bench/README.md` says what the phases are and, at more length,
  the three ways a comparison like this misleads a careless reader: a sync
  primitive that differs by platform, a block cache the previous phase warmed,
  and a clock read per step that costs as much as the step. Each of the three
  was caught producing a wrong answer before it was fixed, which is why they
  are written down rather than merely avoided.
  Compressed against uncompressed is a first-class comparison (§8), as is
  cooperative compaction against offloaded (§9), and the WAL on against off (§4).
  `run.sh` runs one environment, one CPU and 512 MiB a process, over a store
  that fits the block cache and one that does not fit in memory at all
  (`bench/README.md`, "One core, 512 MiB"); those comparisons are runs of the
  binary by hand rather than passes of its own.
  **Also against encina**, which is not apples-to-apples and is not meant to be:
  a copy-on-write B+tree with no compaction, no tombstones to step over and a
  format chosen to suit its data. That is the point — the gap between roble and
  encina on the same workload is the price of the compatibility requirement, and
  §2 claims that price is worth paying without ever putting a number on it.

## 13. Milestones

Ordered so that the compatibility risk is resolved before the engine exists.

1. **M1, the format crate.** `roble-format` (§7), plus `roble sst dump` and
   `roble manifest dump`, validated against the golden corpus and the Go
   harness's dumps. No engine. If Pebble's format is going to be a problem, it
   is a problem here, cheaply.
2. **M2, read-only.** Open a Go-written database or checkpoint: markers,
   MANIFEST, version, table cache, block cache, the full iterator tree with
   tombstones, `get` with every comparison, forward and reverse scans, and a
   clean refusal for each structure of §3 that roble declines. Both-way interop
   in CI, minus the writing half.
3. **M3, writes, the WAL and flush.** Memtables, indexed batches, the WAL and its
   replay, flush, version edits, marker rotation, obsolete-file deletion,
   `LOCK`. Two gates: **Go Pebble opens and reads what roble wrote**, closing
   the round trip, and **a crash replays** — to the last synced write with the
   WAL on, to the last flush with it off, both tested (§12).
4. **M4, compaction.** Leveled with L0 sublevels, the picker, cooperative
   execution in units of work, write-stall accounting.
5. **M5, the Oxia surface.** Snapshots, `checkpoint`, the prefix iterator with
   `Lookup`, batch checksums that match Go, metrics, creating and destroying a
   database, and the `KV` mapping of §11 complete. A Rust data server can serve
   a shard.

## 14. Open questions

Stated rather than quietly decided:

- **Compression (§8) is settled: Snappy below L0, L0 uncompressed** — Oxia's
  own configuration, and now roble's default (`Options::compression`). Until
  this, roble could read compressed tables and never write one, and held three
  to four and a half times the disk of Pebble or RocksDB on compressible values
  (`--value-chunk 32` and `8`) for no measurable read gain against a warm
  cache. A store beyond memory is where it cost: the bytes that did not fit
  were bytes read from the device.

  The choice is among what Go Pebble reads at the pin: none, Snappy and Zstd.
  **LZ4 is not one of them** — Pebble's `CompressionIndicator.Algorithm`
  panics on indicator 4 — so a table with one LZ4 block is a table Pebble
  cannot open. MinLZ, the codec Pebble prefers on amd64, becomes writable
  with Pebblev6 (§3). Both were measured anyway, as references.

  CPU per 16 KiB data block, one core of the Linux VM, over 4,000 blocks of a
  settled store whose values are a 32-byte chunk repeated four times
  (decompression includes the buffer it lands in, as a miss pays):

  | codec | stored | compress | decompress |
  |---|---|---|---|
  | none | 1.000 | — | 0.3 us (a copy) |
  | Snappy | 0.340 | 5.5 us | 1.8 us |
  | LZ4, reference | 0.333 | 6.6 us | 1.9 us |
  | MinLZ fastest, reference | 0.331 | 7.8 us | 1.2 us |
  | MinLZ balanced, reference | 0.320 | 15.0 us | 1.3 us |
  | Zstd 1 | 0.295 | 15.9 us | 2.5 us |
  | Zstd 3, Pebble's level | 0.292 | 22.6 us | 3.0 us |
  | Zstd 6 | 0.289 | 44.9 us | 2.9 us |

  LZ4 buys nothing over Snappy here. On incompressible values every codec
  stores the block as built (Pebble's 12% rule) and still pays to find that
  out: Snappy 5.9 us a block, Zstd 3 79 us. MinLZ is the Rust `minlz` crate,
  whose encoder is not Go's, so its row says what MinLZ is like rather than
  what Pebble would write.

  End to end, the beyond-memory scenario (six million records, one core,
  512 MiB, `--value-chunk 32`), roble uncompressed against its new default,
  with RocksDB at Snappy on every level beside them:

  | | roble none | roble Snappy | RocksDB Snappy |
  |---|---|---|---|
  | store after settle | 846.5 MiB | **293.2** | 280.1 |
  | settle cpu | 3.76 s | 3.48 | 1.11 |
  | get | 43,588/s | **83,161** | 92,799 |
  | floor | 40,692/s | **77,973** | 71,556 |
  | scan-short | 14,390/s | **22,973** | 27,661 |

  Snappy's compaction CPU is level with none's, within one round's noise:
  3.48 s against 3.76 here, 4.15 against 3.69 in the earlier round — the CPU
  compression spends is about what writing a third of the bytes saves. Every
  roble settle figure in this item includes the bench's settle loop polling
  the picker while the store's own task merged — some 680,000 times a run,
  every merge the task's. It now only waits for that task
  (`Db::compaction_settled`), as RocksDB's settle waits for its threads,
  which took the Snappy settle from a median of 3.58 s to 2.57 over three
  interleaved rounds, the load unchanged.
  RocksDB's 1.11 s is not the same work either: its threads did most of the
  merging during the load, whose row carries it (4.80 s against roble's
  3.63), and its flushes compress where roble's L0 does not, so roble writes
  1.83 GB across load and settle against RocksDB's 0.87. It
  close to doubles every random read, because a third of the store is what
  has to come from the disk. At `--value-chunk 8` Snappy's 156 MiB fits the
  budget whole and `get` went from 45,952 to 425,180 a second (one round,
  before the fix below). The
  load row's size stays larger than RocksDB's because roble leaves L0
  uncompressed and RocksDB does not.

  **Zstd is an option, not the default.** It stores 13% less than Snappy at
  `--value-chunk 32` (255 against 293 MiB) for 1.4x (level 1) to 2.2x
  (level 3) the settle CPU, and once a store fits the budget its slower
  decompression shows: at `--value-chunk 8`, Zstd 3's `get` was 324,397 a
  second against Snappy's 425,180. On incompressible values it spends 2.3x
  (level 1) and 3.5x (level 3) none's settle CPU for nothing. The Zstd rows
  and that `--value-chunk 8` comparison are one round measured before the fix
  below, when compressed tables were split smaller than their target.

  **The fix:** a compaction split its outputs on the bytes of keys and values
  that went in, which with compression closes every table at a fraction of
  its target. It now splits on `TableWriter::estimated_size` — blocks as
  stored, plus the open block and index — as Pebble's `EstimatedSize` does.
  That moves uncompressed tables too, slightly: the estimate now counts the
  blocks as built, prefix compression and index included, where it counted
  raw keys and values.
  One round per cell throughout; the noise a single round carries under this
  standard (`bench/README.md`) is far below a 1.9x read change but not below
  the few-percent differences in the in-cache scenario, which moved within
  noise for every codec.
- **Cooperative compaction (§9)** is a bet on small shards. The offload path is
  designed but unbuilt; the benchmark decides whether it gets built, and the
  `cpu s` column is where to look — a cooperative compaction's cost lands on
  the thread that owns the store, so it shows up in the phase that drove it
  rather than in a background total.

  The first reading is in §9, from holding both engines to one CPU: roble loads
  at 1.08x RocksDB's rate for 0.82x its CPU, and then pays 1.66x its CPU to
  settle. So the bet pays on the write path and the debt lands in `settle` —
  which is where an offload path would be aimed, and not at the lookups, which
  the same comparison showed are not core-bound at all.
- **What reverse iteration costs** is now measured, and it is not the problem
  this entry expected. `bench/` runs every engine over the same workload, each
  scan direction in a process of its own so that neither reads a cache the
  other warmed. Over 300,000 records, reverse costs roble **1.19x** what
  forward does, Pebble **1.12x** and RocksDB **1.17x**. Three LSMs in one
  narrow band, roble inside it: `prev` is not a design problem.

  Stated as a band rather than a figure because that is what the runs support.
  An earlier run of the same comparison gave 1.26x for roble and 1.44x for
  Pebble, which would have read as roble being the better of the two; the
  forward rates move by a fifth between runs, so the ratio is good to about a
  tenth and no finer. Having two reference LSMs rather than one is what makes
  the band trustworthy where a single pair of numbers was not.

  What the same run exposed instead is that **roble is the slowest of the
  three on every read path** — scans 4x to 6x, `get` about 3x, `floor` about
  3.5x.

  The first reading of that blamed the picker, from the `levels` line alone:
  roble settles at `L0=1 L1=13` where Pebble reaches `L6=11` and RocksDB
  `L0=1`, so it looked like a scan merging fourteen iterators against one
  reading a level it could walk. `--layout` says otherwise. roble's thirteen
  L1 tables **partition the key space** — no overlapping pair, the same shape
  as Pebble's eleven at L6 — and a run small enough to leave two tables in
  each engine keeps the gap at 4.3x (roble 3.05 M/s, Pebble 13.2 M/s). So it
  is not the level shape and not the table count: **the cost is per step**.

  The step itself was where to look, and two of its costs are now gone. A
  step copied the user key out of **every** source before it could touch that
  source mutably — one allocation per source per step, so a store settled
  into fourteen tables made fourteen of them for every record returned — and
  it allocated the key it was about to hand out. Scoping the first borrow to
  the trailer's scalars costs nothing, and the second reuses the buffer the
  previous key vacated. Over 300,000 records: forward 1.94 to 3.11 M/s,
  reverse 1.61 to 2.27 M/s, CPU down a third. Against Pebble the gap goes
  from 6.3x to 3.9x forward.

  What was left was structural rather than wasteful, and it is now a heap.
  `least` compared every source's key to find the smallest, and
  `take_newest_visible` then walked every source again to step it past that
  key — a comparison per source, then a trailer decode and a user-key
  comparison per source — so a step cost about `2N` for `N` sources. The
  merge is Pebble's `mergingIterHeap` instead: **one heap that flips its
  comparator** rather than a `least` and a `greatest`, which is Pebble's
  `reverse`, with the second walk driven by it, because every version of a
  user key reaches the top of the heap before anything else does. A step
  costs about three whatever `N` is.

  **The forty this entry predicted had already gone when it was written.** It
  counted a settled store's fourteen tables as fourteen sources, which they
  stopped being when a source became a level: L1's tables are disjoint and
  are read as one run. So a settled store merges one to three sources,
  depending on where `settle` happens to stop, and paid two to six operations
  a record. The store that pays the `2N` is one with compactions still owed,
  and `bench/ --no-compactions` now holds that shape still — `L0=12`, every
  run — where leaving `settle` out did not. Over 300,000 records, eight pairs
  alternating the two binaries, each run loading a store of its own:

  | | sources | per record | `scan` | `scan-rev` | `scan-short` | `floor` | `get` |
  |---|---|---|---|---|---|---|---|
  | `L0=12` | 13 | 25.8 → 3.0 | 3.19x | 1.78x | 2.22x | 1.02x | 1.02x |
  | settled | 1–3 | 2–6 → 2–3 | 1.07x | 1.06x | 1.04x | 0.99x | 1.02x |

  Each ratio is the median over the eight pairs of the heap's rate against
  the linear scans', and `get` is the control: a point lookup never builds a scan, so what it does is the noise.
  The settled row sits close to that noise, which is §8's rule again — at one
  to three sources the merge was never most of a step, and a step waits on
  memory. `floor` does not move in either shape, and should not: it builds a
  scan per lookup and steps it once, so it pays a heapify that costs about
  what the linear walk did and never takes a second step to recover it.

  So the row that matters is the unsettled one, since Oxia serves from a
  store that is taking writes. And the gap to RocksDB and encina this entry
  opened with was measured over a settled store, where this moves a scan by
  some six per cent: whatever that gap is, it is not the merge.

- **What Pebble compatibility costs** has a number now, which §2 claimed was
  worth paying without ever naming it. Against encina on the same workload,
  roble reads 7x to 19x slower — `scan` 2.0 M/s against 50.8 M/s, `get` 283
  k/s against 1.92 M/s, `floor` 121 k/s against 2.32 M/s — and holds twice
  the resident memory, while writing about twice as fast with the WAL off.

  The gap is not all compatibility, and the honest reading is smaller than the
  headline. encina has no reverse iteration at all, so it cannot serve
  `KeyRangeScanReverse`, and no checkpoint, so it cannot serve a shard move
  either; both are Oxia requirements that roble meets and encina does not, and
  an engine that answers fewer questions can answer them faster. And a B+tree
  reads a page where an LSM merges levels, which is the structural difference
  §2 was weighing, not a cost of Pebble's file format. What the number does
  establish is the *scale* of what is being traded, which the design had left
  to the imagination.

  The write side runs the other way, and the benchmark's batch-against-single
  pass is where it shows. Written 300,000 records one commit at a time rather
  than in batches of 300, roble holds 0.84x of its batched rate and Pebble
  0.94x — a memtable absorbs a single insert — while RocksDB drops to 0.24x
  and encina to 0.006x, 2,237 records a second, with 36 seconds of CPU and a
  file grown from 44 MiB to 152 MiB. **That is a copy-on-write B+tree
  committing each record durably**, which is what it is for: a new root per
  commit and an fsync behind it. It is the expected shape rather than a
  finding, and it is not a like-for-like row either, since `--no-wal` asks the
  three LSMs for no sync at all while encina syncs regardless. What the pass
  is good for is the comparison *within* an engine — how much of its
  throughput depends on the caller batching — and there roble's answer is the
  flattest of the four.
- **A future Oxia that excises.** Virtual sstables are refused (§3) because
  nothing in Oxia creates one today — not the data path, and not the shard
  split, which streams a filtered snapshot. If Oxia adopts `Excise` or
  `IngestAndExcise`, roble needs them on both sides, and that is a release
  rather than a patch. Worth watching rather than deciding now.
- **Whether a table count explains a read cost: twice now, no.** `bench/`
  sets every LSM knob from roble's own constants, because RocksDB's defaults
  differ enough to decide a result — its 64 MiB target file size settled a
  34 MiB store into one table where roble leaves eleven. That looked like the
  reason its lookups led. Aligned to 2 MiB it has sixteen tables and its point
  reads move by under 1%: the filters absorb them. The scan gap went the same
  way, surviving a run with the table counts matched. So a shape that *should*
  cost more does not, twice, and the thing left both times is roble's cost per
  operation rather than the structure it operates over.

- **How closely the picker should follow Pebble's.** Compatibility does not
  require it, and this was filed as a question about noise. It still is: the
  three settle into visibly different shapes for the same 300,000 records —
  roble into one L0 table over thirteen at L1, Pebble into eleven at L6,
  RocksDB into a single file — and `bench/ --layout` prints all three so the
  difference can be seen rather than inferred. But roble's L1 partitions the
  key space as Pebble's L6 does, and the scan gap survives matching the table
  count, so the shape is not what is costing the reads. It remains a question
  about what Go Pebble will do with a shard roble shaped, not about speed.
  Which table a level gives up has since stopped being one: that is Pebble's
  rule now, because the largest table cost about five times the writes. Only
  L1's tables that cost more to keep than to move go before it (§9).
- **What a cold read costs**, which the benchmark asked rather than answered.
  `bench/`'s `get-cold` phase closes every store, opens it again and does one
  point lookup, which is the state a shard Oxia has just been handed is in.
  roble's first read takes about 110 microseconds against Pebble's 28 and
  RocksDB's 4, where all three answer a warm `get` in about one. Four samples
  a run, so it is an order of magnitude and not a figure — but the order of
  magnitude is the point: roble consults a bloom filter per table whose bounds
  take the key in (§6), and on a shard it settles into fourteen tables that is
  fourteen footers, indexes and filters to read where Pebble has eleven and
  RocksDB one. Worth measuring properly before deciding anything, since the
  first read after a shard moves is a latency Oxia's clients see.

- **Whether roble should recycle log files**, as Pebble does. Not recycling is
  simpler and keeps `ReuseForWrite` out of `Fs` (§10); recycling saves a file
  creation and its directory sync per rotation, which with 4 MiB memtables is
  often. Reading a recycled log is required either way, so this is a performance
  question to settle in M3, not a compatibility one.
- **Publishing `roble-format` separately** is deferred rather than open. It is
  useful on its own — tooling, other engines, reading backups — and worth doing;
  it also pins roble's compatibility surface in public, and nothing is complete
  enough to publish until M1 lands. Revisit then.

## Non-goals (for now)

- Access to one store from multiple threads.
- A format of roble's own, or any format option Pebble does not define.
- Columnar blocks, blob files, or any format major version above the pin (§3).
- Merge operators, and any comparator but `leveldb.BytewiseComparator` (§3).
- Range keys and virtual sstables, in either direction (§3).
- Disaggregated or shared storage, and remote object stores.
- Transactions beyond atomic batches.
- Matching Pebble's compaction heuristics, as opposed to its files.
