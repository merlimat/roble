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

//! A memtable whose budget is more than the machine has to give.
//!
//! Past its first megabyte a memtable's arena is grown at once to all its
//! budget lets it hold (`crate::memtable`), and for a budget of gigabytes an
//! allocator may refuse that much. The memtable may never hold it, so the
//! refusal must not end the process: the arena goes on growing as a `Vec`
//! does.
//!
//! The allocator that refuses is a global one, which is per test binary, so
//! this is a file of its own.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use roble::sim::SimEnv;
use roble::{Comparison, Options, Wal};

/// The largest block the allocator gives out.
const LARGEST: usize = 64 << 20;

/// How many larger ones it has refused.
static REFUSED: AtomicU64 = AtomicU64::new(0);

struct Scarce;

impl Scarce {
    fn has(size: usize) -> bool {
        if size > LARGEST {
            REFUSED.fetch_add(1, Relaxed);
        }
        size <= LARGEST
    }
}

#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Scarce {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !Scarce::has(layout.size()) {
            return std::ptr::null_mut();
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new: usize) -> *mut u8 {
        if !Scarce::has(new) {
            return std::ptr::null_mut();
        }
        unsafe { System.realloc(ptr, layout, new) }
    }
}

#[global_allocator]
static ALLOCATOR: Scarce = Scarce;

#[compio::test]
async fn a_budget_the_machine_cannot_give_still_takes_writes() {
    let db = roble::open_with(
        &SimEnv::new(),
        "/db",
        Options::new()
            .create_if_missing(true)
            .wal(Wal::Off)
            .memtable_size(2 << 30),
    )
    .await
    .expect("open");

    let value = [b'v'; 1000];
    for i in 0..3000u32 {
        db.put(&i.to_be_bytes(), &value).await.expect("put");
    }
    assert!(
        REFUSED.load(Relaxed) > 0,
        "the arena should have asked for its budget, and been refused"
    );
    for i in 0..3000u32 {
        let found = db
            .get(&i.to_be_bytes(), Comparison::Equal)
            .await
            .expect("get");
        assert_eq!(found.map(|f| f.value), Some(value.to_vec()), "key {i}");
    }
}
