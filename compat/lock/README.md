# lock

**roble and Go Pebble keep each other out of one store directory.**

An in-place upgrade or downgrade hands a directory from one engine to the
other, and the two must never have it open at once. Each locks the `LOCK` file
in it, so what has to hold is that each one's lock refuses the other's.

Go Pebble opens a store and holds it while roble tries to open it; then roble
holds it while Pebble tries (`harness/hold-lock` is the Pebble side).

## What this catches

- **A lock the other engine cannot see.** Pebble takes `fcntl(F_SETLK)` on the
  whole file. On Linux a `flock` is invisible to that, and with one roble and
  Pebble both opened the store; roble's lock there is an open file description
  lock, which is not.
- **A lock that is the process's.** On Linux, roble closes another descriptor
  of `LOCK` while it holds the store, and Pebble must still be refused.
- **A refusal for another reason.** roble's has to be `Error::Locked`, and
  Pebble's the errno of its `fcntl`; and each open is made again once the
  holder has let go, and has to succeed.

## What it cannot catch

Anything about a platform it was not run on. The lock is `flock` on macOS and
the BSDs, where `flock` and `fcntl` locks do conflict, so a run there says
nothing of Linux. CI runs it on Linux.
