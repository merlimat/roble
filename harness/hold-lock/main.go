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

// The Go side of compat/lock: Go Pebble opening a store directory, so that
// what keeps roble out, and what roble keeps out, is Pebble's own lock.
//
//	hold-lock hold <dir>   open, say "held", stay open until stdin closes
//	hold-lock try <dir>    try to open, and say "opened", or "locked" when
//	                       the refusal was the lock's
//
// Any other failure to open is an error and exits 1, so that a store Pebble
// could not open for another reason never passes for one it found locked.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"github.com/cockroachdb/pebble/v2"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: hold-lock hold|try <dir>")
		os.Exit(2)
	}
	mode, dir := os.Args[1], os.Args[2]
	db, err := pebble.Open(dir, &pebble.Options{FormatMajorVersion: pebble.FormatVirtualSSTables})
	switch mode {
	case "hold":
		if err != nil {
			fail(err)
		}
		fmt.Println("held")
		// Until the other side has finished trying.
		_, _ = io.Copy(io.Discard, os.Stdin)
		if err := db.Close(); err != nil {
			fail(err)
		}
	case "try":
		// What fcntl(F_SETLK) answers when another owner holds the lock:
		// EAGAIN on Linux and macOS, EACCES allowed by POSIX.
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
			fmt.Println("locked")
			return
		}
		if err != nil {
			fail(err)
		}
		fmt.Println("opened")
		if err := db.Close(); err != nil {
			fail(err)
		}
	default:
		fmt.Fprintln(os.Stderr, "usage: hold-lock hold|try <dir>")
		os.Exit(2)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "hold-lock:", err)
	os.Exit(1)
}
