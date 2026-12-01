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

//! roble and Go Pebble take turns holding one store directory open, and each
//! has to be refused while the other holds it.
//!
//! `lock <dir> <hold-lock>`, where `hold-lock` is `harness/hold-lock` built.
//! The directory is a store both can open.
//!
//! Each refusal has to be the lock's: roble's is [`roble::Error::Locked`],
//! and Pebble's the errno its `fcntl` gave. Each is followed by the same open
//! succeeding once the holder has let go, so that a store neither could open
//! at all does not pass.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};

#[compio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(dir), Some(helper)) = (args.next(), args.next()) else {
        eprintln!("usage: lock <database-dir> <hold-lock binary>");
        std::process::exit(2);
    };
    let (dir, helper) = (Path::new(&dir), Path::new(&helper));

    // Pebble holds it, roble is refused.
    let mut holder = Command::new(helper)
        .arg("hold")
        .arg(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("start hold-lock");
    let mut line = String::new();
    BufReader::new(holder.stdout.take().expect("stdout"))
        .read_line(&mut line)
        .expect("read hold-lock");
    assert_eq!(line, "held\n", "Pebble could not open the store");
    match roble::open(&roble::DefaultEnv, dir).await {
        Err(roble::Error::Locked) => {}
        Ok(_) => fail("roble opened a store Go Pebble holds open"),
        Err(e) => fail(&format!("roble's refusal was not the lock's: {e}")),
    }
    println!("Pebble holds the store: roble is refused, Locked");
    // Closing its stdin is what tells it to close the store.
    drop(holder.stdin.take());
    assert!(holder.wait().expect("wait").success(), "hold-lock failed");

    // Pebble has let go, roble holds it, Pebble is refused.
    let db = match roble::open(&roble::DefaultEnv, dir).await {
        Ok(db) => db,
        Err(e) => fail(&format!("roble could not open what Pebble closed: {e}")),
    };
    if attempt(helper, dir) != "locked" {
        fail("Go Pebble opened a store roble holds open");
    }
    println!("roble holds the store: Pebble is refused, by its lock");

    // A lock the process owned would be gone the moment any descriptor of
    // LOCK was closed. Only where the lock is the open's; elsewhere that is
    // the hazard file.rs describes.
    #[cfg(target_os = "linux")]
    {
        drop(std::fs::File::open(dir.join("LOCK")).expect("open LOCK"));
        if attempt(helper, dir) != "locked" {
            fail("closing another descriptor of LOCK let Go Pebble in");
        }
        println!("another descriptor of LOCK closed: Pebble is still refused");
    }

    db.close().await.expect("close");
    if attempt(helper, dir) != "opened" {
        fail("Go Pebble was refused a store roble had closed");
    }
    println!("roble has closed the store: Pebble opens it");
}

/// What Go Pebble says to opening `dir`: `opened` or `locked`.
fn attempt(helper: &Path, dir: &Path) -> String {
    let out = Command::new(helper)
        .arg("try")
        .arg(dir)
        .stderr(Stdio::inherit())
        .output()
        .expect("run hold-lock");
    assert!(
        out.status.success(),
        "Pebble's open failed, and not on the lock"
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn fail(what: &str) -> ! {
    eprintln!("FAIL: {what}");
    std::process::exit(1);
}
