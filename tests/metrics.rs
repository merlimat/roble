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

//! What a store exports, collected through a real OpenTelemetry reader.
//!
//! Not through roble's own idea of what it recorded: the point of these is
//! that the numbers come back out of a provider the way an application's
//! would, with the attributes they were given.
//!
//! **Histograms are not checked here.** nanometer exports those through its
//! `Producer`, which an application registers with its metric reader and
//! which needs an OTel SDK with `MetricProducer` support — a patched one, at
//! this version. So `roble.write.size`, `roble.write.entries` and
//! `roble.flush.size` have no assertion below, and a mutation of what they
//! record survives: that is a gap in what can be collected, not one in what
//! is recorded, and it closes when the SDK does.
//!
//! nanometer's registry is process-wide and keyed by (scope, metric name),
//! and a metric is registered with the provider of the *first* store to
//! create it. So these tests share one provider — a second would be handed
//! nothing — and tell their series apart by an attribute of their own.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll, Waker};

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};

use roble::DEFAULT_OPEN_TABLES;
use roble::sim::{SimEnv, SimFs};
use roble::{Caches, Comparison, Disk, Fs, Options, WriteBuf};
use roble_format::batch::Batch;

/// A reader the test keeps a handle to, so it can collect on demand.
#[derive(Clone, Debug)]
struct Reader(Arc<ManualReader>);

type Sdk = opentelemetry_sdk::error::OTelSdkResult;

impl MetricReader for Reader {
    fn register_pipeline(&self, p: std::sync::Weak<Pipeline>) {
        self.0.register_pipeline(p);
    }
    fn collect(&self, rm: &mut ResourceMetrics) -> Sdk {
        self.0.collect(rm)
    }
    fn force_flush(&self) -> Sdk {
        self.0.force_flush()
    }
    fn shutdown_with_timeout(&self, t: std::time::Duration) -> Sdk {
        self.0.shutdown_with_timeout(t)
    }
    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// Every data point roble exported, as (metric, attributes, value).
///
/// One extraction for both shapes a sum comes in — counters are unsigned,
/// up-down counters signed — so the two readings below cannot drift. A
/// histogram would be neither, and none reaches this reader: nanometer
/// exports those through its `Producer`, which these tests do not register.
fn points(reader: &Reader) -> Vec<(String, Vec<KeyValue>, i64)> {
    let mut rm = ResourceMetrics::default();
    reader.collect(&mut rm).expect("collect");
    let mut out = Vec::new();
    for scope in rm.scope_metrics() {
        if scope.scope().name() != "roble" {
            continue;
        }
        for metric in scope.metrics() {
            let name = metric.name().to_string();
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                    out.extend(sum.data_points().map(|p| {
                        (
                            name.clone(),
                            p.attributes().cloned().collect::<Vec<_>>(),
                            p.value() as i64,
                        )
                    }))
                }
                AggregatedMetrics::I64(MetricData::Sum(sum)) => out.extend(
                    sum.data_points()
                        .map(|p| (name.clone(), p.attributes().cloned().collect(), p.value())),
                ),
                data => panic!("{name} is neither kind of sum: {data:?}"),
            }
        }
    }
    out
}

/// Every metric whose data points carry `tag`, summed, by name.
fn collected(reader: &Reader, tag: &KeyValue) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (name, attributes, value) in points(reader) {
        if attributes.contains(tag) {
            *out.entry(name).or_default() += value;
        }
    }
    out
}

/// One metric's data points carrying `tag`, by the value of their `key`
/// attribute.
///
/// Summing across an attribute hides exactly what it is there to say — which
/// kind of operation, which direction, which level — so anything with one is
/// read through this.
fn by_attr(reader: &Reader, tag: &KeyValue, name: &str, key: &str) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (metric, attributes, value) in points(reader) {
        if metric != name || !attributes.contains(tag) {
            continue;
        }
        let at = attributes
            .iter()
            .find(|a| a.key.as_str() == key)
            .map(|a| a.value.to_string())
            .expect("the attribute the metric is split by");
        // Summed, not replaced: several series can share the value this is
        // grouping by. `roble.cache.lookups` has four, and grouping them by
        // result alone puts the block cache's hits and the table cache's
        // into one number.
        *out.entry(at).or_default() += value;
    }
    out
}

/// One cache's hits and misses, which is two attributes deep: grouping by
/// the result alone adds the block cache's to the table cache's, and then a
/// hit counted against the wrong cache looks like no change at all.
fn lookups(reader: &Reader, tag: &KeyValue, cache: &str) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (metric, attributes, value) in points(reader) {
        if metric != "roble.cache.lookups" || !attributes.contains(tag) {
            continue;
        }
        let of = |key: &str| {
            attributes
                .iter()
                .find(|a| a.key.as_str() == key)
                .map(|a| a.value.to_string())
                .expect("the attribute")
        };
        if of("roble.cache") == cache {
            out.insert(of("roble.cache.result"), value);
        }
    }
    out
}

async fn load(name: &str) -> (SimEnv, PathBuf) {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let fs: &SimFs = env.sim();
    fs.mkdir_all(&dir).await.expect("mkdir");
    for entry in std::fs::read_dir(&src).expect("read fixture") {
        let entry = entry.expect("entry");
        let bytes = std::fs::read(entry.path()).expect("read file");
        let disk = fs
            .create(&dir.join(entry.file_name()))
            .await
            .expect("create");
        let (result, _) = disk.write(WriteBuf::new(bytes), 0, ()).await;
        result.expect("write");
        disk.sync(()).await.expect("sync");
        disk.close().await.expect("close");
    }
    fs.sync_dir(&dir).await.expect("sync dir");
    (env, dir)
}

/// The one provider every test shares, and the reader they collect from.
static METRICS: LazyLock<(SdkMeterProvider, Reader)> = LazyLock::new(|| {
    let reader = Reader(Arc::new(ManualReader::builder().build()));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    (provider, reader)
});

/// Options that export, with an attribute that tells this test's store apart
/// from every other in the process.
fn metered(case: &'static str) -> (Options<SimFs>, KeyValue) {
    let tag = KeyValue::new("case", case);
    let options = Options::new()
        .meter_provider(&METRICS.0)
        .metric_attributes(std::slice::from_ref(&tag));
    (options, tag)
}

/// The reader the shared provider writes into.
fn reader() -> &'static Reader {
    &METRICS.1
}

#[compio::test]
async fn a_store_without_a_provider_records_nothing() {
    // The default, and what every other test in this repository runs with.
    let (_options, tag) = metered("silent");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open(&env, &dir).await.expect("open");

    let mut batch = Batch::new();
    batch.put(b"a", b"b").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");

    assert!(
        collected(reader(), &tag).is_empty(),
        "a store with no meter provider exported something"
    );
}

#[compio::test]
async fn writes_are_counted_by_what_they_did() {
    let (options, tag) = metered("writes");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let mut batch = Batch::new();
    batch.put(b"k1", b"v").expect("put");
    batch.put(b"k2", b"v").expect("put");
    batch.put(b"k3", b"v").expect("put");
    batch.delete(b"k1").expect("delete");
    batch.delete_range(b"k2", b"k3").expect("delete_range");
    db.write_raw(&mut batch, true).await.expect("write");

    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.write.operations").copied(),
        Some(5),
        "five entries went in: {seen:?}"
    );
    // And by kind, which is the whole reason the attribute is there.
    let kinds = by_attr(
        reader(),
        &tag,
        "roble.write.operations",
        "roble.operation.type",
    );
    assert_eq!(kinds.get("put").copied(), Some(3), "{kinds:?}");
    assert_eq!(kinds.get("delete").copied(), Some(1), "{kinds:?}");
    assert_eq!(kinds.get("delete_range").copied(), Some(1), "{kinds:?}");
    assert!(
        seen["roble.memtable.size"] > 0,
        "the memtable holds the batch now: {seen:?}"
    );
}

#[compio::test]
async fn a_scan_counts_the_keys_it_steps_onto() {
    let (options, tag) = metered("scans");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let mut walked = 0;
    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    while scan.is_valid() {
        walked += 1;
        scan.next().await.expect("next");
    }
    assert!(walked > 0, "the fixture should hold keys");

    let seen = collected(reader(), &tag);
    assert_eq!(seen.get("roble.scans").copied(), Some(1));
    assert_eq!(
        seen.get("roble.scan.entries").copied(),
        Some(walked),
        "every key the scan landed on should have been counted: {seen:?}"
    );
    assert!(
        seen["roble.read.bytes"] > 0,
        "and the bytes it handed back with them: {seen:?}"
    );

    // A `get` under one of the ordered comparisons is a scan too, positioned
    // once, so it counts one entry and not a walk.
    db.get(b"a0", Comparison::Ceiling).await.expect("get");
    let after = collected(reader(), &tag);
    assert_eq!(after.get("roble.scans").copied(), Some(2));
    assert_eq!(after.get("roble.scan.entries").copied(), Some(walked + 1));

    // And so is a snapshot's, while its `Equal` is a point lookup that counts
    // in neither.
    let snap = db.snapshot().expect("snapshot");
    snap.get(b"a0", Comparison::Ceiling).await.expect("get");
    snap.get(b"a0", Comparison::Equal).await.expect("get");
    let after = collected(reader(), &tag);
    assert_eq!(after.get("roble.scans").copied(), Some(3));
    assert_eq!(after.get("roble.scan.entries").copied(), Some(walked + 2));
}

#[compio::test]
async fn a_flush_and_a_compaction_report_what_they_moved() {
    let (options, tag) = metered("flush-compact");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let before = by_attr(reader(), &tag, "roble.level.tables", "roble.level");
    assert_eq!(
        before.get("0").copied(),
        Some(1),
        "the fixture arrives with one L0 table: {before:?}"
    );

    let mut batch = Batch::new();
    for i in 0..8 {
        batch
            .put(format!("m{i:02}").as_bytes(), b"value")
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");

    let after_flush = by_attr(reader(), &tag, "roble.level.tables", "roble.level");
    assert_eq!(
        after_flush.get("0").copied(),
        Some(2),
        "the flush added an L0 table: {after_flush:?}"
    );
    assert_eq!(
        collected(reader(), &tag)["roble.memtable.size"],
        0,
        "and emptied the memtable"
    );

    let outputs = db.compact(0, &[table]).await.expect("compact");
    assert_eq!(outputs.len(), 1);

    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.compaction.tables").copied(),
        Some(2),
        "one table read and one written: {seen:?}"
    );
    let moved = by_attr(
        reader(),
        &tag,
        "roble.compaction.tables",
        "disk.io.direction",
    );
    assert_eq!(
        moved.get("read").copied(),
        Some(1),
        "one table read: {moved:?}"
    );
    assert_eq!(
        moved.get("write").copied(),
        Some(1),
        "and one written: {moved:?}"
    );
    let bytes = by_attr(reader(), &tag, "roble.compaction.io", "disk.io.direction");
    assert!(bytes["read"] > 0 && bytes["write"] > 0, "{bytes:?}");

    let levels = by_attr(reader(), &tag, "roble.level.tables", "roble.level");
    assert_eq!(
        levels.get("0").copied(),
        Some(1),
        "L0 is back to the fixture's"
    );
    assert_eq!(levels.get("1").copied(), Some(1), "and the output is in L1");
    let sizes = by_attr(reader(), &tag, "roble.level.size", "roble.level");
    assert_eq!(
        sizes.get("1").copied(),
        Some(db.versions().version.level(1)[0].size as i64),
        "L1's bytes are the table's bytes, not a count of them: {sizes:?}"
    );
}

/// A store with three tables in L2, `a1`, `b1` and `c1`, and a range
/// deletion over the last two flushed above them: a drop of two tables ahead.
async fn a_drop_ahead(options: Options<SimFs>) -> (SimEnv, roble::Db<SimFs>) {
    let env = SimEnv::new();
    let db = roble::open_with(
        &env,
        &PathBuf::from("/db"),
        options
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("create");
    for prefix in ["a", "b", "c"] {
        let mut batch = Batch::new();
        batch
            .put(format!("{prefix}1").as_bytes(), b"v")
            .expect("put");
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        let l1 = db.compact(0, &[table]).await.expect("compact into L1");
        db.compact(1, &l1).await.expect("compact into L2");
    }
    let mut batch = Batch::new();
    batch.delete_range(b"b", b"d").expect("delete range");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");
    (env, db)
}

/// A drop of a table a range deletion hides whole counts as a compaction,
/// and the tables it dropped in `roble.compaction.dropped`; it reads and
/// writes none, so `roble.compaction.io` does not move.
#[compio::test]
async fn a_drop_counts_the_tables_it_dropped_unread() {
    let (options, tag) = metered("drop");
    let (_env, db) = a_drop_ahead(options).await;

    let before = collected(reader(), &tag);
    assert_eq!(db.drop_hidden().await.expect("drop"), 2);
    let after = collected(reader(), &tag);
    let moved =
        |name: &str| after.get(name).copied().unwrap_or(0) - before.get(name).copied().unwrap_or(0);
    assert_eq!(moved("roble.compaction.dropped"), 2, "{after:?}");
    assert_eq!(moved("roble.compactions"), 1, "{after:?}");
    assert_eq!(moved("roble.compaction.io"), 0, "{after:?}");
    assert_eq!(moved("roble.compaction.tables"), 0, "{after:?}");
}

/// A move of a table that meets nothing below counts as a compaction, and
/// the table in `roble.compaction.moved`; no table is read or written for
/// it, so `roble.compaction.io` and `roble.compaction.tables` do not move.
#[compio::test]
async fn a_move_counts_the_table_it_moved_unread() {
    let (options, tag) = metered("move");
    let env = SimEnv::new();
    let options = options
        .create_if_missing(true)
        .disable_automatic_compactions(true);
    let db = roble::open_with(&env, &PathBuf::from("/db"), options)
        .await
        .expect("create");
    let mut batch = Batch::new();
    batch.put(b"a1", b"v").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    let l1 = db.compact(0, &[table]).await.expect("compact into L1");

    let before = collected(reader(), &tag);
    assert_eq!(db.compact(1, &l1).await.expect("compact into L2"), l1);
    let after = collected(reader(), &tag);
    let grew =
        |name: &str| after.get(name).copied().unwrap_or(0) - before.get(name).copied().unwrap_or(0);
    assert_eq!(grew("roble.compaction.moved"), 1, "{after:?}");
    assert_eq!(grew("roble.compactions"), 1, "{after:?}");
    assert_eq!(grew("roble.compaction.io"), 0, "{after:?}");
    assert_eq!(grew("roble.compaction.tables"), 0, "{after:?}");
}

/// A table of L1 that a compaction out of L0 leaves where it is counts
/// neither among the tables and bytes the compaction read nor among those it
/// wrote.
#[compio::test]
async fn an_l1_table_left_in_place_counts_as_neither_read_nor_written() {
    let (options, tag) = metered("left-in-place");
    let env = SimEnv::new();
    let db = roble::open_with(
        &env,
        &PathBuf::from("/db"),
        options
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("create");
    let flush = async |keys: [&str; 2]| {
        let mut batch = Batch::new();
        for key in keys {
            batch.put(key.as_bytes(), b"value").expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table")
    };
    for keys in [["a1", "a3"], ["b1", "b3"], ["c1", "c3"]] {
        let table = flush(keys).await;
        db.compact(0, &[table]).await.expect("compact into L1");
    }
    let l1 = db.versions().version.level(1).to_vec();
    let table = flush(["a2", "c2"]).await;
    let l0 = db.versions().version.level(0)[0].size;

    let counted = |name| by_attr(reader(), &tag, name, "disk.io.direction");
    let (tables, bytes) = (
        counted("roble.compaction.tables"),
        counted("roble.compaction.io"),
    );
    let outputs = db.compact(0, &[table]).await.expect("compact");
    let after = db.versions().version.level(1).to_vec();
    assert_eq!(after[1], l1[1], "the second stayed: {after:?}");
    assert_eq!(outputs, [after[0].file_num, after[2].file_num]);

    let moved = |name, before: &BTreeMap<String, i64>| {
        let now = counted(name);
        ["read", "write"].map(|d| now[d] - before[d])
    };
    assert_eq!(moved("roble.compaction.tables", &tables), [3, 2]);
    assert_eq!(
        moved("roble.compaction.io", &bytes),
        [
            (l0 + l1[0].size + l1[2].size) as i64,
            (after[0].size + after[2].size) as i64
        ]
    );
}

/// A drop that failed is counted and said out loud, as a merge that failed
/// is (`a_compaction_that_failed_is_counted_and_said_out_loud`), and for the
/// same reason: the merge task that ran it has nobody to return it to.
#[compio::test]
async fn a_drop_that_failed_is_counted_and_said_out_loud() {
    let (options, tag) = metered("drop-errors");
    let events = LazyLock::force(&EVENTS);
    let (env, db) = a_drop_ahead(options).await;

    env.sim().fail_at(1);
    db.drop_hidden()
        .await
        .expect_err("the drop should have failed");
    env.sim().stop_failing();

    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.compaction.errors").copied(),
        Some(1),
        "one compaction failed: {seen:?}"
    );
    assert_eq!(seen.get("roble.compaction.dropped").copied(), Some(0));
    let said = events.lock().expect("the events").clone();
    assert!(
        said.iter()
            .any(|e| e.contains("a range deletion hides failed") && e.contains("/db")),
        "and it should have been said, with the store it happened to: {said:?}"
    );
}

#[compio::test]
async fn the_bytes_a_write_amplification_needs_are_both_there() {
    // Pebble's write amplification is every byte written over the bytes that
    // flushes wrote. Both halves have to be counters, not histograms, or the
    // ratio cannot be taken.
    let (options, tag) = metered("amplification");
    let (env, dir) = load("db-twin-a").await;
    // The compactions here are the test's own, named table by table, so the
    // flushes are left to do nothing but flush.
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");

    let value = vec![b'v'; 200];
    let mut tables = Vec::new();
    for round in 0..3 {
        let mut batch = Batch::new();
        for i in 0..20 {
            batch
                .put(format!("w{:03}", round * 10 + i).as_bytes(), &value)
                .expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        tables.push(db.flush().await.expect("flush").expect("a table"));
    }
    db.compact(0, &tables).await.expect("compact");

    let seen = collected(reader(), &tag);
    let flushed = seen["roble.flush.bytes"];
    let written = seen["roble.compaction.io"];
    assert!(flushed > 0, "flushes should have written bytes: {seen:?}");
    assert!(
        written > flushed,
        "a compaction that read three tables and wrote one should move more bytes \
         than the flushes did, since it both read and wrote: {seen:?}"
    );

    // And the directory on disk is reported. Not the bytes flushes wrote,
    // which is a running total and counts tables the compaction has since
    // swept away: what is there now, which is the version's tables plus the
    // MANIFEST, the log and the markers beside them.
    assert!(
        seen["roble.disk.size"] > seen["roble.level.size"],
        "the directory holds more than its tables: {seen:?}"
    );
}

#[compio::test]
async fn what_oxia_graphs_from_pebble_is_there() {
    // Oxia's data server exports a fixed set of Pebble's metrics per shard
    // (`kv_pebble.go`). These are the ones roble can answer today, under its
    // own names; the correspondence is written out in METRICS.md.
    let (options, tag) = metered("oxia");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");

    let value = vec![b'v'; 200];
    let mut tables = Vec::new();
    for round in 0..3 {
        let mut batch = Batch::new();
        for i in 0..20 {
            batch
                .put(format!("o{:03}", round * 10 + i).as_bytes(), &value)
                .expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        tables.push(db.flush().await.expect("flush").expect("a table"));
    }
    db.get(b"o000", Comparison::Equal).await.expect("get");
    db.compact(0, &tables).await.expect("compact");

    let seen = collected(reader(), &tag);
    for name in [
        "roble.flushes",          // pebble_flush_total
        "roble.flush.bytes",      // pebble_flush
        "roble.compactions",      // pebble_compactions_total
        "roble.memtable.size",    // pebble_memtable_size
        "roble.disk.size",        // pebble_disk_space
        "roble.level.tables",     // pebble_num_files_total
        "roble.read.bytes",       // kv_read
        "roble.write.bytes",      // kv_write
        "roble.write.operations", // kv_write_ops
    ] {
        assert!(seen.contains_key(name), "{name} is missing: {seen:?}");
    }
    assert_eq!(seen["roble.flushes"], 3);
    assert_eq!(seen["roble.compactions"], 1);
    assert!(seen["roble.read.bytes"] >= 200, "{seen:?}");
    // 60 keys of 200-byte values, so the batches are well past 12 KiB, and
    // the counter has to carry the bytes rather than merely exist.
    assert!(
        seen["roble.write.bytes"] > 12_000,
        "the bytes a write carried should be counted: {seen:?}"
    );

    // The debt: how far the levels are past what they may hold. Zero here,
    // because nothing is.
    assert_eq!(
        seen.get("roble.compaction.debt").copied(),
        Some(0),
        "nothing is past its allowance: {seen:?}"
    );
    assert_eq!(db.compaction_debt(), 0);
}

#[compio::test]
async fn the_debt_is_what_the_levels_hold_above_their_allowances() {
    let (options, tag) = metered("debt");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        options
            .l0_compaction_threshold(1)
            .lbase_max_bytes(1)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..20 {
        // Inside the range the fixture's own table covers, so the table this
        // flushes lands a layer above it: L0's debt is counted in layers,
        // like the allowance it is weighed against (§9).
        batch
            .put(format!("a{i:03}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");

    // Two L0 layers against an allowance of one: one layer's worth of debt.
    let debt = collected(reader(), &tag)["roble.compaction.debt"];
    assert!(debt > 0, "L0 is past its allowance, so there is debt");

    // Both layers: the fixture's table is older than the one above it and
    // overlaps it, so the newer one cannot leave L0 without it.
    let l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    db.compact(0, &l0).await.expect("compact");
    let after = collected(reader(), &tag)["roble.compaction.debt"];
    assert_ne!(after, debt, "compacting should have moved the debt");
    assert_eq!(after as u64, db.compaction_debt());
}

#[compio::test]
async fn a_failed_write_is_counted_by_what_went_wrong() {
    let (options, tag) = metered("errors");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.wal(roble::Wal::Off))
        .await
        .expect("open");

    let mut batch = Batch::new();
    batch.put(b"durable", b"please").expect("put");
    db.write_raw(&mut batch, true)
        .await
        .expect_err("a synced write with the WAL off is refused");

    let kinds = by_attr(reader(), &tag, "roble.write.errors", "error.type");
    assert_eq!(
        kinds.get("unsupported").copied(),
        Some(1),
        "the refusal should be classified, not merely counted: {kinds:?}"
    );
    // The other kinds exist at zero — a handle is created for each when the
    // store opens — which is what makes a dashboard's series appear before
    // anything has gone wrong.
    assert_eq!(kinds.get("io").copied(), Some(0), "{kinds:?}");
    assert_eq!(kinds.get("corrupt").copied(), Some(0), "{kinds:?}");
}

#[compio::test]
async fn a_failed_lookup_is_counted_by_what_went_wrong() {
    let (options, tag) = metered("read-errors");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    // The next filesystem operation fails, and a lookup that has to open a
    // table makes one.
    env.sim().fail_at(1);
    db.get(b"a0", Comparison::Equal)
        .await
        .expect_err("the read should have failed");
    env.sim().stop_failing();

    let kinds = by_attr(reader(), &tag, "roble.read.errors", "error.type");
    assert_eq!(
        kinds.get("io").copied(),
        Some(1),
        "a read that failed on the disk is an io error: {kinds:?}"
    );
}

#[compio::test]
async fn open_scans_are_counted_until_they_are_dropped() {
    let (options, tag) = metered("open-scans");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let a = db.range(..).expect("scan");
    let b = db.range(..).expect("scan");
    assert_eq!(
        collected(reader(), &tag).get("roble.scans.open").copied(),
        Some(2),
        "two scans are open"
    );
    drop(a);
    assert_eq!(
        collected(reader(), &tag).get("roble.scans.open").copied(),
        Some(1),
        "one went away"
    );
    drop(b);
    assert_eq!(
        collected(reader(), &tag).get("roble.scans.open").copied(),
        Some(0),
        "and a store that goes on reporting scans nobody holds is how a leak hides"
    );
}

#[compio::test]
async fn disk_usage_is_the_number_the_metric_reports() {
    // Oxia's `DiskSpaceUsage`, and `roble.disk.size`, are one measurement:
    // every file in the directory, which Pebble instead reaches by adding up
    // the sizes it tracks.
    let (options, tag) = metered("disk-usage");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let listed: u64 = env
        .sim()
        .list(&dir)
        .await
        .expect("list")
        .iter()
        .map(|e| e.size)
        .sum();
    // The open reports it too, measured once it has rotated and swept: not
    // the MANIFEST and marker it replaced.
    assert_eq!(
        collected(reader(), &tag).get("roble.disk.size").copied(),
        Some(listed as i64),
        "the open should report the directory as it left it"
    );
    let usage = db.disk_usage().await.expect("disk usage");
    assert_eq!(
        usage, listed,
        "every file in the directory, not only the tables the version names"
    );
    assert_eq!(
        collected(reader(), &tag).get("roble.disk.size").copied(),
        Some(usage as i64),
    );

    // A file the store did not write leaves the gauge stale, which is what
    // makes asking *refresh* it rather than merely agree with it.
    let disk = env.sim().create(&dir.join("stray")).await.expect("create");
    let (result, _) = disk.write(WriteBuf::new(vec![0u8; 1024]), 0, ()).await;
    result.expect("write");
    disk.close().await.expect("close");

    let grown = db.disk_usage().await.expect("disk usage");
    assert_eq!(grown, usage + 1024, "the stray file counts too");
    assert_eq!(
        collected(reader(), &tag).get("roble.disk.size").copied(),
        Some(grown as i64),
        "and the gauge should have moved with it"
    );
}

#[compio::test]
async fn open_snapshots_are_counted_until_they_are_dropped() {
    // Worth saying separately from the scans, because a snapshot holds every
    // table of a version rather than the ones a scan's bounds reach: one
    // nobody holds keeps a whole shard's files from being collected.
    let (options, tag) = metered("open-snapshots");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let a = db.snapshot().expect("snapshot");
    let b = db.snapshot().expect("snapshot");
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.snapshots.open")
            .copied(),
        Some(2),
        "two snapshots are open"
    );
    // And a scan made from one is a scan like any other.
    let scan = a.range(..).expect("scan");
    assert_eq!(
        collected(reader(), &tag).get("roble.scans.open").copied(),
        Some(1),
    );
    drop(scan);
    drop(a);
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.snapshots.open")
            .copied(),
        Some(1),
        "one went away"
    );
    drop(b);
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.snapshots.open")
            .copied(),
        Some(0),
        "and the version it was holding is released with it"
    );
}

#[compio::test]
async fn every_read_write_and_sync_is_counted() {
    let (options, tag) = metered("disk-io");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    // A lookup opens a table and reads blocks out of it.
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let read = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction");
    let ops = by_attr(reader(), &tag, "roble.disk.operations", "disk.io.direction");
    assert!(read["read"] > 0, "a lookup read bytes: {read:?}");
    assert!(ops["read"] > 1, "in more than one request: {ops:?}");

    // A write goes to the log; a flush writes a table and a MANIFEST record.
    let mut batch = Batch::new();
    batch.put(b"io", b"counted").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    let after_write = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction");
    assert!(
        after_write["write"] > 0,
        "the log append should have been counted: {after_write:?}"
    );

    db.flush().await.expect("flush").expect("a table");
    let after_flush = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction");
    assert!(
        after_flush["write"] > after_write["write"],
        "and the table and the version edit too: {after_flush:?}"
    );
    let ops = by_attr(reader(), &tag, "roble.disk.operations", "disk.io.direction");
    assert!(
        ops["write"] >= 3,
        "the log, the table and the edit: {ops:?}"
    );

    // And a compaction writes its outputs through the same counters.
    let in_l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    let outputs = db.compact(0, &in_l0).await.expect("compact");
    let written: u64 = db
        .versions()
        .version
        .level(1)
        .iter()
        .filter(|t| outputs.contains(&t.file_num))
        .map(|t| t.size)
        .sum();
    assert!(written > 0, "the compaction wrote a table");
    let after_compaction = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction");
    assert!(
        after_compaction["write"] - after_flush["write"] >= written as i64,
        "a compaction's outputs should be counted, not just its version edit: \
         {after_compaction:?} against {after_flush:?}, for {written} bytes of table"
    );
}

#[compio::test]
async fn the_caches_report_what_they_hold_and_the_store_what_it_looked_for() {
    // The budget and what is held belong to the `Caches`, which every store
    // on a thread shares; who looked, and whether they found it, belongs to
    // the store that looked.
    let cache_tag = KeyValue::new("case", "caches");
    let caches: Caches<SimFs> = Caches::new(DEFAULT_OPEN_TABLES, 64 << 10)
        .meter_provider(&METRICS.0, std::slice::from_ref(&cache_tag));

    let (options, tag) = metered("cache-lookups");
    let (env, dir) = load("db-reads").await;
    let db = roble::open_with(&env, &dir, options.caches(caches.clone()))
        .await
        .expect("open");

    let limits = by_attr(reader(), &cache_tag, "roble.cache.limit", "roble.cache");
    assert_eq!(
        limits.get("block").copied(),
        Some(64 << 10),
        "the block budget is the caches' own: {limits:?}"
    );
    assert_eq!(
        limits.get("table").copied(),
        Some(DEFAULT_OPEN_TABLES as i64)
    );

    // Two reads of the same key: the first misses in both caches, the second
    // finds what the first left behind.
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let before: Vec<BTreeMap<String, i64>> = ["block", "table"]
        .iter()
        .map(|cache| lookups(reader(), &tag, cache))
        .collect();
    for (cache, counts) in ["block", "table"].iter().zip(&before) {
        assert!(
            counts["miss"] > 0,
            "the first read missed in the {cache} cache: {counts:?}"
        );
    }
    assert_eq!(
        before[0].get("hit").copied(),
        Some(0),
        "and the block cache was empty: {:?}",
        before[0]
    );

    db.get(b"a0", Comparison::Equal).await.expect("get");
    for (cache, was) in ["block", "table"].iter().zip(&before) {
        let now = lookups(reader(), &tag, cache);
        assert!(
            now["hit"] > was["hit"],
            "the second read should have hit what the first left in the {cache} cache: \
             {now:?} against {was:?}"
        );
    }

    let used = by_attr(reader(), &cache_tag, "roble.cache.usage", "roble.cache");
    assert!(
        used["block"] > 0,
        "the block cache holds what the reads fetched: {used:?}"
    );
    assert!(used["table"] > 0, "and a reader per table opened: {used:?}");
    assert!(
        used["block"] <= (64 << 10),
        "never more than its budget: {used:?}"
    );
}

#[compio::test]
async fn a_compaction_does_not_fill_the_block_cache() {
    // The thing this is for: a compaction reads every block of its inputs
    // once and never comes back, so the blocks the foreground is reading have
    // to still be there afterwards.
    let cache_tag = KeyValue::new("case", "no-pollution");
    // Room for a few blocks and nothing like the table written below, so a
    // compaction that filled the cache would certainly push the foreground's
    // blocks out.
    let caches: Caches<SimFs> = Caches::new(DEFAULT_OPEN_TABLES, 16 << 10)
        .meter_provider(&METRICS.0, std::slice::from_ref(&cache_tag));

    let (options, tag) = metered("no-pollution-store");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.caches(caches))
        .await
        .expect("open");

    // Something worth compacting: 200 keys of 200 bytes, well past the cache.
    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..200 {
        batch
            .put(format!("p{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");

    // The foreground reads a key of the *fixture's* table, which this
    // compaction does not touch — a key of the compacted table would be in a
    // different file afterwards, and missing for that reason rather than for
    // having been evicted.
    db.get(b"a0", Comparison::Equal).await.expect("get");
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let before = lookups(reader(), &tag, "block");
    assert!(before["hit"] > 0, "the second read hit: {before:?}");
    let held = by_attr(reader(), &cache_tag, "roble.cache.usage", "roble.cache")["block"];
    assert!(held > 0, "and the cache holds it");

    db.compact(0, &[table]).await.expect("compact");

    // Not one of the compaction's block reads was counted as a lookup, and
    // not one was left behind.
    let after = lookups(reader(), &tag, "block");
    assert_eq!(
        after, before,
        "a compaction's block reads are not the foreground's lookups: {after:?}"
    );
    let still = by_attr(reader(), &cache_tag, "roble.cache.usage", "roble.cache")["block"];
    assert!(
        still <= held,
        "a compaction left {} bytes more in the cache than it found",
        still - held
    );
    let evicted = by_attr(reader(), &cache_tag, "roble.cache.evictions", "roble.cache");
    assert_eq!(
        evicted.get("block").copied(),
        Some(0),
        "and evicted nothing to make room for them: {evicted:?}"
    );

    // And the foreground's key is still a hit, which is the whole point:
    // 40 KiB of compaction went past a 16 KiB cache without disturbing it.
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let last = lookups(reader(), &tag, "block");
    assert!(
        last["hit"] > after["hit"],
        "the foreground's block should have survived the compaction: {last:?} \
         against {after:?}"
    );
}

#[compio::test]
async fn a_compaction_still_takes_what_the_cache_already_has() {
    // Discarding is about what a compaction *leaves*, not what it takes: a
    // block already in the cache is free, and reading it from there costs the
    // foreground nothing. So a compaction over blocks the foreground just
    // read should go to the disk less than one over cold blocks.
    let (options, tag) = metered("warm-compaction");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..40 {
        batch
            .put(format!("w{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");

    // Walk the whole table, so every one of its blocks is in the cache.
    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    while scan.is_valid() {
        scan.next().await.expect("next");
    }
    drop(scan);

    let before = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction")["read"];
    db.compact(0, &[table]).await.expect("compact");
    let after = by_attr(reader(), &tag, "roble.disk.io", "disk.io.direction")["read"];

    let from_disk = after - before;
    assert!(
        from_disk < 40 * 200,
        "the compaction read {from_disk} bytes from the disk for a table whose \
         blocks were all in the cache"
    );
}

#[compio::test]
async fn a_small_cache_reports_what_it_evicted() {
    let cache_tag = KeyValue::new("case", "evictions");
    // Room for one table and a handful of the fixture's 128-byte blocks, so a
    // walk over the whole database has to push some of each out again.
    let caches: Caches<SimFs> =
        Caches::new(1, 1024).meter_provider(&METRICS.0, std::slice::from_ref(&cache_tag));

    let (options, _) = metered("eviction-store");
    let (env, dir) = load("db-reads").await;
    let db = roble::open_with(&env, &dir, options.caches(caches))
        .await
        .expect("open");

    let mut scan = db.range(..).expect("scan");
    scan.first().await.expect("first");
    while scan.is_valid() {
        scan.next().await.expect("next");
    }
    drop(scan);

    let evicted = by_attr(reader(), &cache_tag, "roble.cache.evictions", "roble.cache");
    assert!(
        evicted.get("block").copied().unwrap_or(0) > 0,
        "a 4 KiB block cache walked over a whole database evicts: {evicted:?}"
    );
    assert!(
        evicted.get("table").copied().unwrap_or(0) > 0,
        "and so does a table cache with room for one: {evicted:?}"
    );
}

#[compio::test]
async fn the_records_estimate_climbs_to_what_the_store_holds() {
    let (options, tag) = metered("records");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options).await.expect("open");

    // Nothing opened yet, so nothing is known: the estimate starts at what
    // the memtable holds, which is nothing.
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.records.estimate")
            .copied(),
        Some(0),
        "no table has been read, so none has been counted"
    );

    // Writing is exact at once.
    let mut batch = Batch::new();
    for i in 0..9 {
        batch.put(format!("r{i}").as_bytes(), b"v").expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.records.estimate")
            .copied(),
        Some(9),
        "the memtable's entries count straight away"
    );

    // A flush knows its own output, so the estimate does not dip.
    db.flush().await.expect("flush").expect("a table");
    assert_eq!(
        collected(reader(), &tag)
            .get("roble.records.estimate")
            .copied(),
        Some(9),
        "the memtable emptied into a table the store wrote and counted"
    );

    // And reading a table the store never wrote teaches it that one too.
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let both = collected(reader(), &tag)["roble.records.estimate"];
    assert!(
        both > 9,
        "the fixture's own table should have been counted once it was read: {both}"
    );

    // A compaction merges the two into one. The table that left the version
    // has to stop being counted, or every compaction would inflate the
    // estimate by what it rewrote.
    let in_l0: Vec<u64> = db
        .versions()
        .version
        .level(0)
        .iter()
        .map(|t| t.file_num)
        .collect();
    assert_eq!(in_l0.len(), 2);
    db.compact(0, &in_l0).await.expect("compact");
    let after = collected(reader(), &tag)["roble.records.estimate"];
    assert_eq!(
        after, both,
        "the merge dropped no key, so the estimate should not have moved: {after} \
         against {both}"
    );
}

#[compio::test]
async fn a_store_takes_its_amounts_back_when_it_closes() {
    // An up-down counter is a store's share of a series. A store that went
    // away still holding its levels would leave a process reporting tables
    // that no longer exist.
    let (options, tag) = metered("closing");
    let (env, dir) = load("db-twin-a").await;
    {
        let db = roble::open_with(&env, &dir, options).await.expect("open");
        let mut batch = Batch::new();
        batch.put(b"held", b"value").expect("put");
        db.write_raw(&mut batch, true).await.expect("write");
        let levels = by_attr(reader(), &tag, "roble.level.tables", "roble.level");
        assert_eq!(levels.get("0").copied(), Some(1));
        assert!(collected(reader(), &tag)["roble.memtable.size"] > 0);
        // Closed rather than dropped: a drop stops the background tasks, but
        // what they hold goes when the executor next runs them, and closing
        // is what waits for that.
        db.close().await.expect("close");
    }

    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.memtable.size").copied(),
        Some(0),
        "the closed store still holds memtable bytes: {seen:?}"
    );
    let levels = by_attr(reader(), &tag, "roble.level.tables", "roble.level");
    assert_eq!(
        levels.get("0").copied(),
        Some(0),
        "and still holds its tables: {levels:?}"
    );
}

#[compio::test]
async fn the_store_names_itself_and_the_caller_may_rename_it() {
    let (_options, _) = metered("naming");
    let (env, dir) = load("db-twin-a").await;

    let options: Options<SimFs> = Options::new().meter_provider(&METRICS.0);
    let db = roble::open_with(&env, &dir, options).await.expect("open");
    let mut batch = Batch::new();
    batch.put(b"a", b"b").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    drop(db);

    let by_path = KeyValue::new("roble.store", "/db");
    assert!(
        collected(reader(), &by_path).contains_key("roble.write.operations"),
        "a store should name itself by the directory it opened"
    );

    // An attribute with the same key replaces it, since the last value wins.
    let renamed = KeyValue::new("roble.store", "shard-7");
    let options: Options<SimFs> = Options::new()
        .meter_provider(&METRICS.0)
        .metric_attributes(std::slice::from_ref(&renamed));
    let db = roble::open_with(&env, &dir, options).await.expect("open");
    let mut batch = Batch::new();
    batch.put(b"c", b"d").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");

    assert!(
        collected(reader(), &renamed).contains_key("roble.write.operations"),
        "the caller's own name for the store should be the one exported"
    );
}

/// Polls two futures turn and turn about until both are done.
///
/// The one place in this file that needs two tasks: a stall is a write
/// waiting for somebody else, so there has to be a somebody else.
/// `tests/stall.rs` is where what they do is the subject.
fn interleave<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let mut cx = Context::from_waker(Waker::noop());
    let mut a = pin!(a);
    let mut b = pin!(b);
    let (mut first, mut second) = (None, None);
    let mut polls = 0;
    loop {
        if first.is_none()
            && let Poll::Ready(v) = a.as_mut().poll(&mut cx)
        {
            first = Some(v);
        }
        if second.is_none()
            && let Poll::Ready(v) = b.as_mut().poll(&mut cx)
        {
            second = Some(v);
        }
        (first, second) = match (first, second) {
            (Some(a), Some(b)) => return (a, b),
            pair => pair,
        };
        polls += 1;
        assert!(polls < 100_000, "one of these two is not making progress");
    }
}

/// Writes one key of a known arena cost.
async fn put<F: Fs>(db: &roble::Db<F>, i: usize) -> roble::Result<()> {
    let mut batch = Batch::new();
    batch
        .put(format!("s{i:04}").as_bytes(), &[b'v'; 32])
        .expect("put");
    db.write_raw(&mut batch, true).await
}

#[compio::test]
async fn a_write_that_waited_is_counted_by_what_it_waited_for() {
    // Two reasons, two phases, because the two are reached from different
    // states: one write short of room in a memtable, one short of a shallow
    // enough L0. What the attribute is for is telling an operator which,
    // and a count that put them in one bucket would answer neither question.
    //
    // The durations are not checked, for the reason at the top of this file:
    // they are histograms, and nanometer exports those through a `Producer`
    // these tests do not register.
    let budget = 10 * (5 + 8 + 32) as u64;
    let (env, dir) = load("db-twin-a").await;

    // Short of room in a memtable: one of the two writes flushes, and the
    // other finds the change already underway.
    let deep = {
        let (options, _) = metered("stalls");
        let db = roble::open_with(
            &env,
            &dir,
            options
                .memtable_size(budget)
                .l0_compaction_threshold(100)
                .l0_stop_writes_threshold(100),
        )
        .await
        .expect("open");
        let mut i = 0;
        // Twice over, so that the two reasons below cannot come out equal
        // and be told apart by luck: a count that put them in each other's
        // bucket would read exactly the same.
        for round in 0..2 {
            while (db.unflushed_bytes() as u64) < budget {
                put(&db, i).await.expect("write");
                i += 1;
                assert!(i < 200, "the budget should have filled by now");
            }
            env.sim().pause_at(3);
            let (a, b) = interleave(put(&db, i), put(&db, i + 1));
            a.unwrap_or_else(|e| panic!("round {round}, the write that made the room: {e}"));
            b.unwrap_or_else(|e| panic!("round {round}, the write that waited: {e}"));
            i += 2;
        }

        // And on the way out, an L0 deep enough for the second phase. The
        // same ten keys over and over, so that every flush lands a layer
        // above the last: L0 is measured in layers, and fifty keys marching
        // forward would be one of them (§9).
        for j in 0..5 * 10 {
            put(&db, 300 + j % 10).await.expect("write");
        }
        db.flush().await.expect("flush");
        db.versions().version.l0_sublevels().expect("the sublevels") as u64
    };
    assert!(
        deep >= 4,
        "the first phase should have left L0 deep: {deep} layers"
    );

    // Short of a shallow enough L0: one of the two writes drains it, and the
    // other finds that change underway. A budget nothing reaches, so that
    // the only thing either of them can be waiting for is L0.
    {
        let (options, _) = metered("stalls");
        let db = roble::open_with(
            &env,
            &dir,
            options
                .memtable_size(u64::MAX)
                .l0_compaction_threshold(100)
                .l0_stop_writes_threshold(deep),
        )
        .await
        .expect("reopen");
        env.sim().pause_at(3);
        let (a, b) = interleave(put(&db, 900), put(&db, 901));
        a.expect("the write that drained L0");
        b.expect("the write that waited for it");
    }

    let tag = KeyValue::new("case", "stalls");
    let reasons = by_attr(reader(), &tag, "roble.write.stalls", "roble.stall.reason");
    assert_eq!(
        reasons.get("memtable").copied(),
        Some(2),
        "two writes waited for a memtable to be written out: {reasons:?}"
    );
    assert_eq!(
        reasons.get("l0").copied(),
        Some(1),
        "and one waited for L0 to be drained: {reasons:?}"
    );
}

/// Every `tracing` event the store emitted, as one string each.
///
/// A subscriber of its own rather than `tracing-subscriber`, because what is
/// wanted here is a list of strings and not a formatter. Global, because
/// `tracing`'s default subscriber is one: the test below is the only thing
/// that looks at it, and every other test emitting nothing is exactly what is
/// expected of them.
static EVENTS: LazyLock<Arc<Mutex<Vec<String>>>> = LazyLock::new(|| {
    let events = Arc::new(Mutex::new(Vec::new()));
    tracing::subscriber::set_global_default(Recorder(Arc::clone(&events)))
        .expect("the global subscriber");
    events
});

struct Recorder(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Recorder {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = String::new();
        event.record(&mut Fields(&mut line));
        self.0.lock().expect("the events").push(line);
    }

    // Spans, which roble does not open: the trait requires them all the same.
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
    fn enter(&self, _: &tracing::Id) {}
    fn exit(&self, _: &tracing::Id) {}
}

/// Writes an event's fields into one string, the message among them.
struct Fields<'a>(&'a mut String);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.0, " {}={value:?}", field.name());
    }
}

#[compio::test]
async fn a_compaction_that_failed_is_counted_and_said_out_loud() {
    // A compaction often has nobody to return an error to: a flush swallows
    // the one it scheduled, and a task running one in the background was told
    // to by a flush that has already returned (§9). So it is said twice over,
    // and both halves are worth pinning — a counter nobody increments and a
    // line nobody writes are the same kind of silence.
    let (options, tag) = metered("compaction-errors");
    let events = LazyLock::force(&EVENTS);
    let (env, dir) = load("db-reads").await;
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");
    assert!(
        db.pick().is_some(),
        "the fixture should arrive wanting a compaction"
    );

    env.sim().fail_at(1);
    db.compact_once()
        .await
        .expect_err("the compaction should have failed");
    env.sim().stop_failing();

    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.compaction.errors").copied(),
        Some(1),
        "one compaction failed: {seen:?}"
    );
    let kinds = by_attr(reader(), &tag, "roble.compaction.errors", "error.type");
    assert_eq!(
        kinds.get("io").copied(),
        Some(1),
        "and the disk is what went wrong: {kinds:?}"
    );

    let said = events.lock().expect("the events").clone();
    assert!(
        said.iter().any(|e| e.contains("compaction failed")),
        "and it should have been said out loud: {said:?}"
    );
    assert!(
        said.iter().any(|e| e.contains("/db")),
        "with the store it happened to: {said:?}"
    );
}

#[compio::test]
async fn l0s_sublevels_are_counted_and_not_its_tables() {
    // What a read of L0 costs, which is not how many tables are in it (§9).
    // The same key range flushed three times stacks three layers deep; the
    // fixture's own table overlaps none of them and shares the bottom one.
    let (options, tag) = metered("sublevels");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");

    for round in 0..3 {
        let mut batch = Batch::new();
        for i in 0..4 {
            batch
                .put(format!("q{i:03}").as_bytes(), format!("{round}").as_bytes())
                .expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
    }

    assert_eq!(
        db.versions().version.level(0).len(),
        4,
        "the fixture's table and the three flushed here"
    );
    let seen = collected(reader(), &tag);
    assert_eq!(
        seen.get("roble.l0.sublevels").copied(),
        Some(3),
        "three of the four overlap each other and the fourth overlaps none of them: {seen:?}"
    );
    assert_eq!(
        seen.get("roble.level.tables").copied(),
        Some(4),
        "and the table count is still the table count: {seen:?}"
    );
}

/// A `floor` opens one table a level, not every table below its probe.
///
/// What opening a level's tables as the merge reaches them is for
/// (`crate::scan`), and the one thing about it that no answer shows: a scan
/// that opened more than it read would still find the right key. So this
/// counts the table cache's lookups across one `floor` of the last key —
/// which a scan that opened every table its bounds reached answered by
/// opening every table of the level, since every one of them starts below
/// it.
///
/// Two levels, which was for the window `floor` used to try first: one level
/// cannot tell a window that starts where the *latest*-starting landing table
/// does from one that starts at the earliest. L2 holds a single table
/// spanning the whole range, under an L1 of many narrow ones.
#[compio::test]
async fn a_floor_opens_one_table_a_level() {
    let (options, tag) = metered("floor-tables");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        options
            .target_file_size(4096)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    // The wide table: the first key and the last, moved down to L2.
    let mut batch = Batch::new();
    batch.put(b"k0000", b"old").expect("put");
    batch.put(b"k0399", b"old").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[table]).await.expect("compact into L1");
    let wide = db.versions().version.level(1)[0].file_num;
    db.compact(1, &[wide]).await.expect("compact into L2");

    // And the narrow ones over the same range, in L1.
    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..400u64 {
        batch
            .put(format!("k{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[table]).await.expect("compact into L1");

    // L0's tables, which overlap and are all taken in, and one from each
    // level below that holds any.
    let (reach, l1) = {
        let version = &db.versions().version;
        let below = version
            .levels()
            .filter(|(level, tables)| *level > 0 && !tables.is_empty())
            .count();
        assert_eq!(version.level(2).len(), 1, "one wide table in L2");
        (version.level(0).len() + below, version.level(1).len())
    };
    assert!(
        l1 > reach,
        "L1 has to hold more tables than a floor may open for this to mean \
         anything: {l1} against {reach}"
    );

    let opened = |r: &BTreeMap<String, i64>| r.values().sum::<i64>();
    let before = opened(&lookups(reader(), &tag, "table"));
    let found = db
        .get(b"k0399", Comparison::Floor)
        .await
        .expect("floor")
        .expect("a key at or below the last one");
    assert_eq!(found.key, b"k0399");
    let opened = opened(&lookups(reader(), &tag, "table")) - before;
    assert!(
        opened <= reach as i64,
        "a floor of the last key opened {opened} tables, where L0's and one a \
         level below it are {reach}"
    );
}

/// Making a scan or a snapshot opens no table, and positioning a scan opens at
/// most one a level.
///
/// What a level of a scan is (`crate::scan`): the stretch of a level its
/// bounds reach, opened a table at a time as its seeks and steps land in
/// them. A scan used to open every table its bounds reached the moment it
/// was made, and a snapshot every table of the version, because holding a
/// table open was how either kept it from the sweep; the version they hold
/// does that now (`crate::obsolete`). Nothing an answer shows tells the two
/// apart, so this counts the table cache's lookups instead.
#[compio::test]
async fn a_scan_opens_only_the_tables_its_seeks_land_in() {
    let (options, tag) = metered("scan-tables");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(
        &env,
        &dir,
        options
            .target_file_size(4096)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    let value = vec![b'v'; 200];
    let mut batch = Batch::new();
    for i in 0..400u64 {
        batch
            .put(format!("k{i:04}").as_bytes(), &value)
            .expect("put");
    }
    db.write_raw(&mut batch, true).await.expect("write");
    let table = db.flush().await.expect("flush").expect("a table");
    db.compact(0, &[table]).await.expect("compact into L1");

    let (reach, l1) = {
        let version = &db.versions().version;
        let below = version
            .levels()
            .filter(|(level, tables)| *level > 0 && !tables.is_empty())
            .count();
        (version.level(0).len() + below, version.level(1).len())
    };
    assert!(
        l1 > reach,
        "L1 has to hold more tables than a seek may open for this to mean \
         anything: {l1} against {reach}"
    );

    let opened = || lookups(reader(), &tag, "table").values().sum::<i64>();
    let before = opened();
    let mut scan = db.range(..).expect("scan");
    let snapshot = db.snapshot().expect("snapshot");
    let mut through = snapshot.range(..).expect("a snapshot's scan");
    assert_eq!(
        opened() - before,
        0,
        "making a scan, a snapshot and a scan of it should open no table"
    );

    scan.seek_ge(b"k0200").await.expect("seek");
    assert_eq!(scan.key(), b"k0200");
    through.seek_lt(b"k0200").await.expect("seek");
    assert_eq!(through.key(), b"k0199");
    let positioned = opened() - before;
    assert!(
        positioned <= 2 * reach as i64,
        "two seeks opened {positioned} tables, where L0's and one a level below \
         it are {reach} each"
    );
}

/// A level whose landing table lies wholly past the probe is not opened.
///
/// L1 holds two narrow tables far from the probe, one below it and one above,
/// over one wide table in L2 that holds the answers. A `floor` seeks L1
/// backward into the table below and a `ceiling` forward into the one above;
/// either way the table's bound in the version already says that every key
/// in it is beyond the answer L2 gives, so the level waits there rather than
/// reading a block to find that out (`crate::scan`), and the answer comes
/// from L2 alone. This is what a window in front of `floor` used to buy, and
/// what lazy levels without it lost: on a store whose L1 is a few tables
/// scattered over the keyspace, most probes land a level like that.
#[compio::test]
async fn a_level_whose_table_lies_past_the_probe_is_not_opened() {
    let (options, tag) = metered("deferred-level");
    let env = SimEnv::new();
    let dir = PathBuf::from("/db");
    let db = roble::open_with(
        &env,
        &dir,
        options
            .create_if_missing(true)
            .disable_automatic_compactions(true),
    )
    .await
    .expect("open");

    async fn into_l1<F: Fs>(db: &roble::Db<F>, keys: &[&str]) {
        let mut batch = Batch::new();
        for key in keys {
            batch.put(key.as_bytes(), b"v").expect("put");
        }
        db.write_raw(&mut batch, true).await.expect("write");
        let table = db.flush().await.expect("flush").expect("a table");
        db.compact(0, &[table]).await.expect("compact into L1");
    }
    into_l1(&db, &["k0000", "k0100", "k0300", "k0399"]).await;
    let wide = db.versions().version.level(1)[0].file_num;
    db.compact(1, &[wide]).await.expect("compact into L2");
    into_l1(&db, &["a0", "a1", "a2"]).await;
    into_l1(&db, &["z0", "z1", "z2"]).await;
    {
        let version = &db.versions().version;
        assert!(version.level(0).is_empty(), "nothing in L0");
        assert_eq!(version.level(1).len(), 2, "two narrow tables in L1");
        assert_eq!(version.level(2).len(), 1, "one wide table in L2");
    }

    let opened = || lookups(reader(), &tag, "table").values().sum::<i64>();
    for (how, want) in [
        (Comparison::Floor, b"k0100"),
        (Comparison::Ceiling, b"k0300"),
    ] {
        let before = opened();
        let found = db
            .get(b"k0200", how)
            .await
            .expect("get")
            .expect("an answer in L2");
        assert_eq!(found.key, want, "{how:?}");
        assert_eq!(
            opened() - before,
            1,
            "a {how:?} answered from L2 should open L2's table and nothing in L1"
        );
    }
}

/// A key flushed into two L0 tables is sought in the newer one only.
///
/// L0 is kept oldest first, and a lookup that walked it that way found the
/// older version, then the newer one, and paid a block read and a seek for
/// each; newest first, the newer version is found first and the older table
/// is too old to change the answer, so it is not opened.
#[compio::test]
async fn a_get_opens_only_the_newest_l0_table_holding_the_key() {
    let (options, tag) = metered("newest-l0-first");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");

    for value in [&b"old"[..], b"new"] {
        let mut batch = Batch::new();
        batch.put(b"hot", value).expect("put");
        db.write_raw(&mut batch, true).await.expect("write");
        db.flush().await.expect("flush").expect("a table");
    }

    let opened = |r: &BTreeMap<String, i64>| r.values().sum::<i64>();
    let before = opened(&lookups(reader(), &tag, "table"));
    let found = db
        .get(b"hot", Comparison::Equal)
        .await
        .expect("get")
        .expect("the key");
    assert_eq!(
        found.value, b"new",
        "the newer flush holds the newer version"
    );
    let after = opened(&lookups(reader(), &tag, "table"));
    assert_eq!(
        after - before,
        1,
        "a key in two L0 tables opened {} of them",
        after - before
    );
}

/// A `get` the memtable answers opens no table.
///
/// A memtable holds only writes no table has taken yet, so its version of a
/// key is newer than anything a table can hold, and a table no newer than the
/// best answer so far cannot change it (`crate::read`). So a key written again
/// since it was flushed is answered without opening the table that holds its
/// older version — which is the whole cost of a read in a mix of reads and
/// updates, where the keys being read are the ones being written. It used to
/// open every table holding the key, after the memtable had already answered.
///
/// The table cache's lookups are what is counted, because opening a table is
/// a lookup there whether or not the table was already open.
#[compio::test]
async fn a_get_the_memtable_answers_opens_no_table() {
    let (options, tag) = metered("memtable-answers");
    let (env, dir) = load("db-twin-a").await;
    let db = roble::open_with(&env, &dir, options.disable_automatic_compactions(true))
        .await
        .expect("open");

    // An older version, flushed into a table, and a newer one left in the
    // memtable.
    let mut batch = Batch::new();
    batch.put(b"hot", b"old").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");
    db.flush().await.expect("flush").expect("a table");
    let mut batch = Batch::new();
    batch.put(b"hot", b"new").expect("put");
    db.write_raw(&mut batch, true).await.expect("write");

    let opened = |r: &BTreeMap<String, i64>| r.values().sum::<i64>();
    let before = opened(&lookups(reader(), &tag, "table"));
    let found = db
        .get(b"hot", Comparison::Equal)
        .await
        .expect("get")
        .expect("the key");
    assert_eq!(
        found.value, b"new",
        "the memtable's version is the newer one"
    );
    let after = opened(&lookups(reader(), &tag, "table"));
    assert_eq!(
        after - before,
        0,
        "a get the memtable answered opened {} tables",
        after - before
    );

    // And the table is still there for a key only it holds: what is skipped
    // is a table too old to matter, not every table.
    let before = after;
    db.get(b"a0", Comparison::Equal).await.expect("get");
    let after = opened(&lookups(reader(), &tag, "table"));
    assert!(
        after > before,
        "a key no memtable holds still has to be looked for in the tables"
    );
}
