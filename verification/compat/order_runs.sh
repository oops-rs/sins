#!/usr/bin/env bash
# Standing-order runs across versions. The released 0.6.2 and this checkout
# take turns on one SQLite file, each running one ignored step of
# tests/secretary/order_runs.rs (`versions`). 0.6.2 runs the same test file,
# built against the published crate in a scratch package.
#
#   verification/compat/order_runs.sh <scratch directory>
#
# It needs sins 0.6.2 and its dependencies in the local cargo registry, and
# builds offline. Remove the scratch directory afterwards.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=${1:?usage: order_runs.sh <scratch directory>}
mkdir -p "$work/old"
work=$(cd "$work" && pwd)
# Each case starts from no log.
rm -f "$work"/upgrade.db* "$work"/taken.db* "$work"/kept.db*

cat > "$work/old/Cargo.toml" <<TOML
[package]
name = "order-runs-released"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

# The test file is compiled only with these.
[features]
default = ["assembly", "log"]
assembly = []
log = []
fixture = []

[dependencies]
sins = { version = "=0.6.2", features = ["assembly", "log"] }

[dev-dependencies]
async-trait = "0.1"
chrono = { version = "0.4", default-features = false, features = ["clock", "serde", "std"] }
futures = "0.3"
serde_json = "1"
tempfile = "3"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }

[[test]]
name = "secretary"
path = "$root/tests/secretary.rs"
TOML
cp "$root/Cargo.lock" "$work/old/Cargo.lock"

# step <old|new> <log> <test>
step() {
    local dir=$root flags="--locked --features assembly"
    if [ "$1" = old ]; then
        dir=$work/old flags=--offline
    fi
    echo "== $1: $3"
    # shellcheck disable=SC2086
    (cd "$dir" && ORDER_RUNS_DB="$work/$2.db" cargo test --quiet $flags --test secretary -- \
        --ignored --exact "order_runs::versions::$3") | tee "$work/step.out"
    grep -q "test result: ok. 1 passed" "$work/step.out"
}

# A run in flight that 0.6.2 dispatched is completed after the upgrade.
step old upgrade enact_the_order
step old upgrade start_a_run
step new upgrade complete_the_run_in_flight

# Downgrade with a run staged. 0.6.2 takes it for the state before the run
# and removes it with its first write. Nothing is replayed after the upgrade.
step new taken enact_the_order
step new taken leave_a_run_staged
step old taken run_now_over_a_staged_run
step new taken complete_the_run_in_flight

# Downgrade with a run staged that 0.6.2 only reads. The run is dispatched
# after the upgrade, and 0.6.2 completes a run that this version dispatched.
step new kept enact_the_order
step new kept leave_a_run_staged
step old kept read_the_orders
step new kept settle_the_staged_run
step old kept complete_the_run_in_flight

echo "PASS standing-order runs across 0.6.2 and the checkout"
