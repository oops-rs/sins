#!/usr/bin/env bash
# Write the log of tests/retired.rs again, with the published SINS 0.9.1.
#
#   write.sh <new scratch directory>
#
# Leaves 0.9.1.sql and 0.9.1.json there. It needs that release and its
# dependencies in the local cargo registry, builds offline, and uses sqlite3.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=${1:?usage: write.sh <new scratch directory>}
mkdir "$work"
cd "$work"
cat > Cargo.toml <<TOML
[package]
name = "retired-writer"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

[[bin]]
name = "write"
path = "$here/write.rs"

[dependencies]
sins = { version = "=0.9.1", features = ["host"] }
chrono = { version = "0.4", default-features = false, features = ["clock", "serde", "std"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
TOML
cp "$here/../../Cargo.lock" Cargo.lock
cargo build --offline --quiet --target-dir target
target/debug/write log.db > 0.9.1.json
{
    sqlite3 log.db .dump
    # A dump leaves these two out.
    for value in application_id user_version; do
        echo "PRAGMA $value=$(sqlite3 log.db "PRAGMA $value");"
    done
} > 0.9.1.sql
