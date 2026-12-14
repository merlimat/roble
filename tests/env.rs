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

//! One suite, run against both filesystems.
//!
//! The point is not coverage of either implementation but agreement between
//! them: a trait with one implementation is a description of that
//! implementation, and the simulated filesystem only earns its place in §12's
//! failure testing if it behaves like the real one where it claims to.
//!
//! So every case below is written once and run twice.

// The cases are generic over the filesystem, so a request's class is written
// `Default::default()` rather than `()`. Both implementations happen to use
// `()`, which clippy then reads as passing a unit value to a function.
#![allow(clippy::unit_arg)]

use std::path::{Path, PathBuf};

use roble::sim::{SimEnv, SimFs};
use roble::{Access, Disk, Env, Fs, ReadBuf, WriteBuf};

/// Runs `case` against both filesystems, with a directory each.
///
/// `FileFs` gets a real temporary directory; `SimFs` gets a path that exists
/// only in its own map, which is the point — a scenario must not depend on
/// anything outside the trait.
macro_rules! both {
    ($name:ident, |$fs:ident, $dir:ident| $body:block) => {
        mod $name {
            use super::*;

            #[compio::test]
            async fn file_fs() {
                let tmp = tempfile::tempdir().expect("temp dir");
                let owned = roble::FileFs;
                let $fs = &owned;
                let $dir: PathBuf = tmp.path().to_path_buf();
                $body
            }

            #[compio::test]
            async fn sim_fs() {
                let owned = SimFs::new();
                let $fs = &owned;
                let $dir: PathBuf = PathBuf::from("/db");
                $fs.mkdir_all(&$dir).await.expect("mkdir");
                $body
            }
        }
    };
}

async fn write_file<F: Fs>(fs: &F, path: &Path, bytes: &[u8]) {
    let disk = fs.create(path).await.expect("create");
    let (result, _) = disk
        .write(WriteBuf::new(bytes.to_vec()), 0, Default::default())
        .await;
    result.expect("write");
    disk.sync(Default::default()).await.expect("sync");
    disk.close().await.expect("close");
}

async fn read_file<F: Fs>(fs: &F, path: &Path) -> Vec<u8> {
    let disk = fs.open(path, Access::ReadOnly).await.expect("open");
    let len = disk.len().await.expect("len") as usize;
    let (result, buf) = disk
        .read(ReadBuf::with_len(len), 0, Default::default())
        .await;
    result.expect("read");
    buf.into_vec()
}

both!(a_file_reads_back_what_was_written, |fs, dir| {
    let path = dir.join("000001.sst");
    write_file(fs, &path, b"the quick brown fox").await;
    assert_eq!(read_file(fs, &path).await, b"the quick brown fox");

    let disk = fs.open(&path, Access::ReadOnly).await.expect("open");
    assert_eq!(disk.len().await.expect("len"), 19);
});

both!(
    a_read_past_the_end_fails_rather_than_coming_back_short,
    |fs, dir| {
        // A partly filled buffer cannot be told from a corrupt block, and the
        // difference decides whether to refuse a database.
        let path = dir.join("short.sst");
        write_file(fs, &path, b"0123456789").await;
        let disk = fs.open(&path, Access::ReadOnly).await.expect("open");

        let (result, _) = disk
            .read(ReadBuf::with_len(11), 0, Default::default())
            .await;
        assert!(result.is_err(), "reading 11 of 10 bytes must fail");

        let (result, _) = disk.read(ReadBuf::with_len(4), 8, Default::default()).await;
        assert!(result.is_err(), "a read crossing the end must fail");

        // Exactly to the end is fine.
        let (result, buf) = disk.read(ReadBuf::with_len(2), 8, Default::default()).await;
        result.expect("a read ending at the end is fine");
        assert_eq!(buf.as_slice(), b"89");
    }
);

both!(
    a_read_into_a_reused_buffer_reads_only_its_length,
    |fs, dir| {
        // A buffer handed back by an earlier read keeps its capacity: a shorter
        // read into it must not fill that capacity, nor fail by reaching the end
        // of the file with it.
        let path = dir.join("reuse.sst");
        write_file(fs, &path, b"0123456789").await;
        let disk = fs.open(&path, Access::ReadOnly).await.expect("open");

        let mut bytes = Vec::with_capacity(64);
        bytes.resize(4, 0);
        let (result, buf) = disk
            .read(ReadBuf::from_vec(bytes), 2, Default::default())
            .await;
        result.expect("a read within the file");
        assert_eq!(buf.as_slice(), b"2345");

        let mut bytes = buf.into_vec();
        bytes.clear();
        bytes.resize(2, 0);
        let (result, buf) = disk
            .read(ReadBuf::from_vec(bytes), 8, Default::default())
            .await;
        result.expect("a read ending at the end");
        assert_eq!(buf.as_slice(), b"89");
    }
);

both!(a_write_at_an_offset_grows_the_file, |fs, dir| {
    let path = dir.join("grow.sst");
    let disk = fs.create(&path).await.expect("create");
    let (result, _) = disk
        .write(WriteBuf::new(b"tail".to_vec()), 8, Default::default())
        .await;
    result.expect("write past the end");
    assert_eq!(disk.len().await.expect("len"), 12);
    disk.sync(Default::default()).await.expect("sync");
    assert_eq!(&read_file(fs, &path).await[8..], b"tail");
});

both!(set_len_cuts_a_file_and_grows_it_with_zeros, |fs, dir| {
    // What an open does to the log it carries on writing to: cut it where
    // the replay stopped, so nothing past the last record survives.
    let path = dir.join("000003.log");
    write_file(fs, &path, b"records, then stale bytes").await;
    let disk = fs.open(&path, Access::ReadWrite).await.expect("open");
    disk.set_len(7).await.expect("cut");
    assert_eq!(disk.len().await.expect("len"), 7);
    disk.set_len(10).await.expect("grow");
    disk.sync(Default::default()).await.expect("sync");
    disk.close().await.expect("close");
    assert_eq!(read_file(fs, &path).await, b"records\0\0\0");
});

both!(
    a_data_sync_is_accepted_and_the_bytes_read_back,
    |fs, dir| {
        // A log given its whole length when it is created, then written
        // into and synced a record at a time with the data sync. Against a
        // real file system this can only check that the sync succeeds and
        // the bytes read back; what a crash keeps is `SimFs`'s to show,
        // below.
        let path = dir.join("000005.log");
        let disk = fs.create(&path).await.expect("create");
        disk.set_len(16).await.expect("preallocate");
        disk.sync(Default::default()).await.expect("sync");
        for (at, record) in [(0, b"one|"), (4, b"two|")] {
            let (result, _) = disk
                .write(WriteBuf::new(record.to_vec()), at, Default::default())
                .await;
            result.expect("write");
            disk.sync_data(Default::default()).await.expect("sync data");
        }
        disk.close().await.expect("close");
        assert_eq!(read_file(fs, &path).await, b"one|two|\0\0\0\0\0\0\0\0");
    }
);

both!(any_byte_range_is_a_valid_request, |fs, dir| {
    // The contract direct I/O quietly broke: a footer is 53 bytes at the end of
    // the file, a metaindex a few dozen somewhere in the middle, and neither is
    // aligned to anything. A disk that reads in aligned units has to align them
    // itself; it may not refuse them. On Linux `O_DIRECT` refused them, and
    // this suite noticed only because one CI runner happened to allow the flag.
    let path = dir.join("unaligned.sst");
    let bytes: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();

    // Written in three runs, no offset or length among them aligned to a block.
    let disk = fs.create(&path).await.expect("create");
    let mut at = 0usize;
    for len in [1usize, 53, 4946] {
        let (result, _) = disk
            .write(
                WriteBuf::new(bytes[at..at + len].to_vec()),
                at as u64,
                Default::default(),
            )
            .await;
        result.expect("an unaligned write is a valid request");
        at += len;
    }
    disk.sync(Default::default()).await.expect("sync");
    disk.close().await.expect("close");

    let disk = fs.open(&path, Access::ReadOnly).await.expect("open");
    // The last 53 bytes, which is how a footer is found.
    let (result, buf) = disk
        .read(ReadBuf::with_len(53), 4947, Default::default())
        .await;
    result.expect("the footer-sized tail is a valid request");
    assert_eq!(buf.as_slice(), &bytes[4947..]);

    // And an odd range from the middle, which is how a metaindex is read.
    let (result, buf) = disk
        .read(ReadBuf::with_len(37), 1013, Default::default())
        .await;
    result.expect("an unaligned read is a valid request");
    assert_eq!(buf.as_slice(), &bytes[1013..1050]);
});

both!(rename_replaces_and_is_visible_at_once, |fs, dir| {
    // Marker rotation depends on this: a reader must see one name or the
    // other, never neither.
    let from = dir.join("marker.new");
    let to = dir.join("marker");
    write_file(fs, &to, b"old").await;
    write_file(fs, &from, b"new").await;
    fs.rename(&from, &to).await.expect("rename");
    assert_eq!(read_file(fs, &to).await, b"new");
    assert!(fs.open(&from, Access::ReadOnly).await.is_err());
});

both!(a_directory_sync_is_accepted, |fs, dir| {
    // Against a real file system this can only check that the call succeeds:
    // whether the name reached the platter is what `SimFs` is for, below. That
    // is still worth a case, because `sync_dir` is a platform call on a
    // directory handle and nothing else here exercises the real one — the kind
    // of hole that let an unaligned-I/O bug reach `main`.
    write_file(fs, &dir.join("000001.sst"), b"table bytes").await;
    fs.sync_dir(&dir)
        .await
        .expect("syncing a directory should succeed");
    // Twice, and on a directory with nothing new in it.
    fs.sync_dir(&dir)
        .await
        .expect("a second sync should succeed");
});

both!(link_shares_the_bytes_without_copying_them, |fs, dir| {
    // checkpoint() hard-links the live tables, so a snapshot costs no bytes.
    let from = dir.join("000002.sst");
    let to = dir.join("checkpoint-000002.sst");
    write_file(fs, &from, b"table bytes").await;
    fs.link(&from, &to).await.expect("link");
    assert_eq!(read_file(fs, &to).await, b"table bytes");
});

both!(listing_names_the_files_in_order, |fs, dir| {
    for name in ["000003.sst", "000001.sst", "MANIFEST-000002"] {
        write_file(fs, &dir.join(name), b"x").await;
    }
    let listed: Vec<String> = fs
        .list(&dir)
        .await
        .expect("list")
        .into_iter()
        .map(|e| e.name.to_string_lossy().into_owned())
        .collect();
    assert_eq!(listed, ["000001.sst", "000003.sst", "MANIFEST-000002"]);
});

both!(disk_usage_counts_the_bytes, |fs, dir| {
    write_file(fs, &dir.join("a.sst"), &[0u8; 100]).await;
    write_file(fs, &dir.join("b.sst"), &[0u8; 200]).await;
    let usage = fs.disk_usage(&dir).await.expect("disk usage");
    assert_eq!(usage.used_bytes, 300);
});

both!(disk_usage_counts_what_is_below_a_subdirectory, |fs, dir| {
    // A database directory is flat, but a checkpoint written inside one is
    // not, and the usage a store reports is the usage of everything it owns.
    // Counting only the top level would under-report it by exactly the files
    // that a checkpoint pins.
    write_file(fs, &dir.join("a.sst"), &[0u8; 100]).await;
    let nested = dir.join("checkpoint").join("deeper");
    fs.mkdir_all(&nested).await.expect("mkdir_all");
    write_file(fs, &nested.join("b.sst"), &[0u8; 200]).await;
    let usage = fs.disk_usage(&dir).await.expect("disk usage");
    assert_eq!(usage.used_bytes, 300);
});

both!(mkdir_all_makes_the_parents_it_needs, |fs, dir| {
    // Every parent at once: the caller has a path, not a list of levels.
    let nested = dir.join("one").join("two").join("three");
    fs.mkdir_all(&nested).await.expect("mkdir_all");
    write_file(fs, &nested.join("x.sst"), b"x").await;
    assert_eq!(read_file(fs, &nested.join("x.sst")).await, b"x");

    // And again on a directory that is already there, which is what an open
    // of an existing database does.
    fs.mkdir_all(&nested)
        .await
        .expect("mkdir_all on an existing directory should succeed");
});

both!(removing_a_missing_file_is_an_error, |fs, dir| {
    assert!(fs.remove(&dir.join("never-existed")).await.is_err());
});

both!(a_read_only_open_cannot_be_written_through, |fs, dir| {
    // A snapshot reader and a follower seeded from a checkpoint both open
    // this way, and both share their files with whoever is still writing
    // them. A write that slipped through would corrupt a database the opener
    // had promised only to read.
    let path = dir.join("000004.sst");
    write_file(fs, &path, b"table bytes").await;

    let disk = fs
        .open(&path, Access::ReadOnly)
        .await
        .expect("open read-only");
    let (result, _) = disk
        .write(WriteBuf::new(b"clobber".to_vec()), 0, Default::default())
        .await;
    assert!(result.is_err(), "a read-only open should refuse a write");
    assert!(
        disk.set_len(0).await.is_err(),
        "a read-only open should refuse a cut"
    );
    drop(disk);

    // And the bytes are still the ones that were written.
    assert_eq!(read_file(fs, &path).await, b"table bytes");
});

#[compio::test]
async fn a_spawned_task_runs_on_the_current_runtime() {
    // A caller starts its flush and compaction loops through the env, so what
    // the env owes it is that a detached task is actually polled.
    let ran = std::rc::Rc::new(std::cell::Cell::new(false));
    let flag = ran.clone();
    roble::DefaultEnv.spawn(async move { flag.set(true) });

    // A detached task cannot be joined, so the runtime is given real work
    // until it has had the chance. Bounded, so a task that never runs fails
    // the test rather than hanging it.
    let tmp = tempfile::tempdir().expect("temp dir");
    let path = tmp.path().join("tick");
    for _ in 0..64 {
        if ran.get() {
            break;
        }
        write_file(&roble::FileFs, &path, b"x").await;
    }
    assert!(ran.get(), "the spawned task should have been polled");
}

both!(the_lock_keeps_out_a_second_owner, |fs, dir| {
    // Two owners of one database corrupt it, so this is a refusal.
    let path = dir.join("LOCK");
    let held = fs.lock(&path).await.expect("first lock");
    let second = fs.lock(&path).await;
    assert!(
        matches!(second, Err(roble::Error::Locked)),
        "a second owner must be refused with Locked"
    );
    drop(held);
    // Released, so the next owner may have it.
    let again = fs.lock(&path).await;
    assert!(again.is_ok(), "the lock should be free once dropped");
});

/// A lock the process owned would be gone as soon as the process closed any
/// descriptor of the file, whoever had opened it. Of the real filesystem
/// alone, since a simulated lock has no descriptors.
#[cfg(unix)]
#[compio::test]
async fn closing_another_descriptor_of_the_file_keeps_the_lock() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let path = tmp.path().join("LOCK");
    let _held = roble::FileFs.lock(&path).await.expect("first lock");
    drop(std::fs::File::open(&path).expect("open LOCK"));
    let second = roble::FileFs.lock(&path).await;
    assert!(
        matches!(second, Err(roble::Error::Locked)),
        "the lock must outlive another descriptor of its file"
    );
}

/// What the advice is for, seen from the page cache: after a read through a
/// disk told its reads are random, the kernel holds the pages that read
/// asked for and no more (DESIGN.md §8). The same read through a disk told
/// nothing holds more, and that half is what shows the test can see the
/// difference at all.
///
/// Of the real filesystem alone, since a simulated one has no page cache,
/// and of Linux alone, where the advice is given. Under the target directory
/// rather than the system's temporary one, which may be a tmpfs, where the
/// pages are the file and none can be dropped.
#[cfg(target_os = "linux")]
#[compio::test]
async fn an_advised_disk_reads_no_more_than_it_is_asked_for() {
    let tmp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("temp dir");
    let path = tmp.path().join("000001.sst");
    write_file(&roble::FileFs, &path, &vec![7; 1 << 20]).await;

    // A block, as a lookup reads one.
    let len = 16 << 10;
    let pages = len / page_size();
    let without = resident_after_reading(&path, len, false).await;
    let with = resident_after_reading(&path, len, true).await;
    assert!(
        without > pages,
        "without the advice the page cache held {without} pages after a read of {pages}: \
         the kernel read nothing ahead, so the advice cannot be seen here"
    );
    assert_eq!(
        with, pages,
        "with the advice the page cache held {with} pages after a read of {pages}"
    );
}

#[cfg(target_os = "linux")]
fn page_size() -> usize {
    // SAFETY: sysconf takes and returns integers.
    #[allow(unsafe_code)]
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(size).expect("a page size")
}

/// Drops `path`'s pages from the page cache, reads its first `len` bytes
/// through a disk opened on it, advised or not, and counts the pages the
/// page cache then holds.
#[cfg(target_os = "linux")]
async fn resident_after_reading(path: &Path, len: usize, advise: bool) -> usize {
    let file = std::fs::File::open(path).expect("open");
    drop_pages(&file);

    let disk = roble::FileFs
        .open(path, Access::ReadOnly)
        .await
        .expect("open");
    if advise {
        disk.advise_random();
    }
    let (result, _) = disk.read(ReadBuf::with_len(len), 0, ()).await;
    result.expect("read");
    disk.close().await.expect("close");
    resident(&file)
}

/// What a sequential reopen is for, seen from the page cache: through a
/// second open of a disk told its reads are random, the kernel reads on
/// ahead of a read, while a read through the disk itself still brings in no
/// more than it asked for (DESIGN.md §8). The advice holds for each open
/// apart; were the second to share the first's, the first would read ahead
/// now too.
///
/// The kernel may finish reading ahead after the read has returned, and the
/// page cache counts a page only once it has been read, so the pages are
/// looked for until there are more than the read asked for, for as long as
/// a slow disk could take.
#[cfg(target_os = "linux")]
#[compio::test]
async fn a_sequential_reopen_reads_ahead_where_its_disk_does_not() {
    let tmp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("temp dir");
    let path = tmp.path().join("000001.sst");
    write_file(&roble::FileFs, &path, &vec![7; 1 << 20]).await;
    let file = std::fs::File::open(&path).expect("open");
    let disk = roble::FileFs
        .open(&path, Access::ReadOnly)
        .await
        .expect("open");
    disk.advise_random();
    let again = disk.reopen_sequential().await.expect("a second open");

    let len = 16 << 10;
    let pages = len / page_size();
    drop_pages(&file);
    let (result, _) = disk.read(ReadBuf::with_len(len), 0, ()).await;
    result.expect("read");
    assert_eq!(
        resident(&file),
        pages,
        "through the disk advised random the page cache held more than a read of {pages} pages \
         once the disk had been opened again"
    );

    drop_pages(&file);
    let (result, _) = again.read(ReadBuf::with_len(len), 0, ()).await;
    result.expect("read");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut held = resident(&file);
    while held <= pages && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
        held = resident(&file);
    }
    again.close().await.expect("close");
    disk.close().await.expect("close");
    assert!(
        held > pages,
        "through the second open the page cache held {held} pages after a read of {pages}: \
         the kernel read nothing ahead"
    );
}

/// A table may be read on after its file has lost its name, and a long scan
/// of it opens it again all the same: the second open reaches the file the
/// disk is open on, not whatever the name leads to now.
#[cfg(target_os = "linux")]
#[compio::test]
async fn a_disk_opens_again_after_its_file_is_removed() {
    let tmp = tempfile::tempdir().expect("temp dir");
    let path = tmp.path().join("000001.sst");
    let bytes: Vec<u8> = (0..64 << 10).map(|i: u32| (i % 251) as u8).collect();
    write_file(&roble::FileFs, &path, &bytes).await;
    let disk = roble::FileFs
        .open(&path, Access::ReadOnly)
        .await
        .expect("open");
    std::fs::remove_file(&path).expect("remove");
    write_file(&roble::FileFs, &path, b"another file of the same name").await;

    let again = disk.reopen_sequential().await.expect("a second open");
    let (result, buf) = again.read(ReadBuf::with_len(4096), 1000, ()).await;
    result.expect("read");
    assert_eq!(
        buf.as_slice(),
        &bytes[1000..1000 + 4096],
        "the second open read another file than the disk's"
    );
    again.close().await.expect("close");
    disk.close().await.expect("close");
}

/// Drops `file`'s pages from the page cache.
#[cfg(target_os = "linux")]
fn drop_pages(file: &std::fs::File) {
    use std::os::fd::AsRawFd;

    // SAFETY: the descriptor is open for the duration of the call, which
    // takes nothing else but integers.
    #[allow(unsafe_code)]
    let rc = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    assert_eq!(rc, 0, "dropping the file's pages");
    assert_eq!(resident(file), 0, "the file's pages before the read");
}

/// How many of `file`'s pages the page cache holds.
#[cfg(target_os = "linux")]
fn resident(file: &std::fs::File) -> usize {
    resident_pages(file).len()
}

/// Which of `file`'s pages the page cache holds, by their number.
#[cfg(target_os = "linux")]
fn resident_pages(file: &std::fs::File) -> Vec<usize> {
    use std::os::fd::AsRawFd;

    let len = usize::try_from(file.metadata().expect("metadata").len()).expect("a length");
    let mut pages = vec![0u8; len.div_ceil(page_size())];
    // SAFETY: a read-only mapping of an open file, of the file's length,
    // which nothing reads through and which is unmapped before it goes out
    // of scope; mincore writes one byte for each of its pages into `pages`,
    // which has one for each.
    #[allow(unsafe_code)]
    unsafe {
        let at = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        );
        assert_ne!(at, libc::MAP_FAILED, "mapping the file");
        let rc = libc::mincore(at, len, pages.as_mut_ptr());
        libc::munmap(at, len);
        assert_eq!(rc, 0, "asking which pages are resident");
    }
    pages
        .iter()
        .enumerate()
        .filter(|&(_, &p)| p & 1 == 1)
        .map(|(i, _)| i)
        .collect()
}

/// Only the simulated filesystem can crash, so this one is not in `both!`.
#[compio::test]
async fn a_crash_loses_what_was_never_synced() {
    let fs = SimFs::new();
    let dir = PathBuf::from("/db");
    fs.mkdir_all(&dir).await.expect("mkdir");

    // Synced contents and a synced name: survives.
    let kept = dir.join("kept.sst");
    write_file(&fs, &kept, b"durable").await;
    // Cut but never synced: the cut goes, as an unsynced write does.
    let uncut = dir.join("uncut.log");
    write_file(&fs, &uncut, b"whole").await;
    fs.sync_dir(&dir).await.expect("sync dir");
    let disk3 = fs.open(&uncut, Access::ReadWrite).await.expect("open");
    disk3.set_len(2).await.expect("cut");

    // Written but never synced: the bytes go.
    let partial = dir.join("partial.sst");
    let disk = fs.create(&partial).await.expect("create");
    let (result, _) = disk.write(WriteBuf::new(b"unsynced".to_vec()), 0, ()).await;
    result.expect("write");
    fs.sync_dir(&dir).await.expect("sync dir");

    // Contents synced but the name never was: the file goes entirely. This is
    // the case a store gets wrong by syncing a table and forgetting its
    // directory.
    let nameless = dir.join("nameless.sst");
    let disk2 = fs.create(&nameless).await.expect("create");
    let (result, _) = disk2.write(WriteBuf::new(b"orphan".to_vec()), 0, ()).await;
    result.expect("write");
    disk2.sync(()).await.expect("sync");

    fs.crash();

    assert_eq!(
        fs.durable(&uncut).as_deref(),
        Some(&b"whole"[..]),
        "an unsynced cut should be undone by a crash"
    );

    assert_eq!(fs.durable(&kept).as_deref(), Some(&b"durable"[..]));
    assert_eq!(
        fs.durable(&partial).as_deref(),
        Some(&b""[..]),
        "unsynced bytes should be gone, the file still named"
    );
    assert!(
        fs.durable(&nameless).is_none(),
        "a file whose name was never synced should be gone"
    );
}

/// A removal is a change to its directory as well, so a crash undoes one no
/// directory sync covered, as it does a new name.
#[compio::test]
async fn a_crash_brings_back_a_name_removed_since_its_directory_was_synced() {
    let fs = SimFs::new();
    let dir = PathBuf::from("/db");
    fs.mkdir_all(&dir).await.expect("mkdir");
    let gone = dir.join("gone.sst");
    let back = dir.join("back.sst");
    let renamed = dir.join("marker.new");
    let replaced = dir.join("marker");
    for (path, bytes) in [
        (&gone, b"g"),
        (&back, b"b"),
        (&renamed, b"n"),
        (&replaced, b"o"),
    ] {
        write_file(&fs, path, bytes).await;
    }
    fs.sync_dir(&dir).await.expect("sync dir");

    // Removed, and the directory synced after: gone for good.
    fs.remove(&gone).await.expect("remove");
    fs.sync_dir(&dir).await.expect("sync dir");
    // Removed, and renamed over another, with no sync after either.
    fs.remove(&back).await.expect("remove");
    fs.rename(&renamed, &replaced).await.expect("rename");

    fs.crash();

    assert!(
        fs.durable(&gone).is_none(),
        "a removal a directory sync covered should last"
    );
    assert_eq!(
        fs.durable(&back).as_deref(),
        Some(&b"b"[..]),
        "a removal no sync covered should be undone"
    );
    assert_eq!(
        fs.durable(&renamed).as_deref(),
        Some(&b"n"[..]),
        "an unsynced rename should be undone, the old name back"
    );
    assert_eq!(
        fs.durable(&replaced).as_deref(),
        Some(&b"o"[..]),
        "and the file it replaced with it"
    );
}

/// What a data sync covers outlasts a crash, as what a sync covers does: the
/// bytes written before it, and the file's length, whether a write grew it or
/// a cut shortened it. What was written after it does not.
#[compio::test]
async fn a_crash_keeps_what_a_data_sync_covered() {
    let fs = SimFs::new();
    let dir = PathBuf::from("/db");
    fs.mkdir_all(&dir).await.expect("mkdir");
    // Created, synced and named before anything is written to it, so that
    // what the crash keeps of its bytes is down to the data syncs alone.
    let path = dir.join("000001.log");
    let disk = fs.create(&path).await.expect("create");
    disk.sync(()).await.expect("sync");
    fs.sync_dir(&dir).await.expect("sync dir");

    let (result, _) = disk
        .write(WriteBuf::new(b"records, then stale bytes".to_vec()), 0, ())
        .await;
    result.expect("write");
    disk.sync_data(()).await.expect("sync data");
    assert_eq!(
        fs.durable(&path).as_deref(),
        Some(&b"records, then stale bytes"[..]),
        "a data sync should make durable a write that grew the file"
    );
    disk.set_len(7).await.expect("cut");
    disk.sync_data(()).await.expect("sync data");
    let (result, _) = disk.write(WriteBuf::new(b", lost".to_vec()), 7, ()).await;
    result.expect("write");

    fs.crash();

    assert_eq!(
        fs.durable(&path).as_deref(),
        Some(&b"records"[..]),
        "a crash should keep the cut a data sync covered, and lose the write after it"
    );
}

/// The failure injection §12 relies on: every operation of a scenario, failed
/// one at a time, and never a panic.
#[compio::test]
async fn any_single_operation_can_be_made_to_fail() {
    async fn scenario(fs: &SimFs) -> roble::Result<()> {
        let dir = PathBuf::from("/db");
        fs.mkdir_all(&dir).await?;
        let path = dir.join("000001.sst");
        let disk = fs.create(&path).await?;
        let (result, _) = disk.write(WriteBuf::new(b"bytes".to_vec()), 0, ()).await;
        result?;
        disk.sync(()).await?;
        disk.set_len(4).await?;
        disk.sync_data(()).await?;
        fs.sync_dir(&dir).await?;
        let reopened = fs.open(&path, Access::ReadOnly).await?;
        let (result, _) = reopened.read(ReadBuf::with_len(4), 0, ()).await;
        result?;
        fs.rename(&path, &dir.join("000002.sst")).await?;
        fs.sync_dir(&dir).await?;
        Ok(())
    }

    // Once to count the operations.
    let counting = SimFs::new();
    scenario(&counting).await.expect("the scenario should pass");
    let total = counting.ops();
    assert!(
        total >= 8,
        "expected a scenario of several operations, got {total}"
    );

    // Then once per operation, with that one failing.
    for n in 1..=total {
        let fs = SimFs::new();
        fs.fail_at(n);
        match scenario(&fs).await {
            Err(_) => {}
            Ok(()) => panic!("operation {n} of {total} was supposed to fail"),
        }
    }
}

/// A data sync is one operation, counted and failed as a sync is, so that a
/// test failing each operation in turn reaches it; and one that failed has
/// made nothing durable.
#[compio::test]
async fn a_data_sync_can_be_made_to_fail() {
    let fs = SimFs::new();
    let dir = PathBuf::from("/db");
    fs.mkdir_all(&dir).await.expect("mkdir");
    let path = dir.join("000001.log");
    write_file(&fs, &path, b"synced").await;
    fs.sync_dir(&dir).await.expect("sync dir");
    let disk = fs.open(&path, Access::ReadWrite).await.expect("open");
    let (result, _) = disk
        .write(WriteBuf::new(b", then not".to_vec()), 6, ())
        .await;
    result.expect("write");

    let before = fs.ops();
    fs.fail_at(1);
    assert!(
        disk.sync_data(()).await.is_err(),
        "the failure injected at the data sync should be returned"
    );
    assert_eq!(fs.ops(), before + 1, "a data sync should be one operation");
    assert_eq!(
        fs.durable(&path).as_deref(),
        Some(&b"synced"[..]),
        "a data sync that failed should have made nothing durable"
    );
}

/// An operation a test asked to pause hands control back exactly once.
///
/// Nothing the simulated filesystem does blocks — every operation finishes in
/// the call that starts it — which is what makes a replay a replay and also
/// what makes two of a store's operations impossible to overlap in a test.
/// `pause_at` is the one await, put where a test asks for it; this is the
/// proof that it is one, and that the operation still happens.
#[compio::test]
async fn a_paused_operation_hands_control_back_once() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    let env = SimEnv::new();
    let fs: &SimFs = env.sim();
    fs.mkdir_all(Path::new("/d")).await.expect("mkdir");

    // The next operation is the one that pauses.
    fs.pause_at(1);
    let mut cx = Context::from_waker(Waker::noop());
    let mut creating = pin!(fs.create(Path::new("/d/paused")));

    assert!(
        creating.as_mut().poll(&mut cx).is_pending(),
        "the operation asked to pause should hand control back"
    );
    let disk = match creating.as_mut().poll(&mut cx) {
        Poll::Ready(disk) => disk.expect("create"),
        Poll::Pending => panic!("one yield, not a block: the second poll should finish it"),
    };
    disk.close().await.expect("close");

    // And it is one-shot: the operation after it is not paused too.
    let mut again = pin!(fs.create(Path::new("/d/after")));
    assert!(
        again.as_mut().poll(&mut cx).is_ready(),
        "only the operation a test named should pause"
    );
}
