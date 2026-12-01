#!/usr/bin/env bash

# Copyright 2026 Matteo Merli <matteo.merli@gmail.com>
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# roble and Go Pebble must never have one store directory open together: in
# an in-place upgrade or downgrade they take turns on it. Each is run against
# the other's lock here, in both directions (src/main.rs says how), over a
# database Pebble built.
#
# The lock differs by platform (src/file.rs in the engine), so this means
# something only where it runs: CI runs it on Linux.
set -euo pipefail
cd "$(dirname "$0")"

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT

(cd ../../harness && go build -o "$out/hold-lock" ./hold-lock)

# Copied so the fixture is left alone.
cp -R ../../tests/golden/db-simple "$out/db"
chmod -R u+w "$out/db"

cargo run --release --quiet -p lock -- "$out/db" "$out/hold-lock"
