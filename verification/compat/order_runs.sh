#!/usr/bin/env bash
# Standing-order runs across versions. A released version, 0.6.2 unless
# another is named, and this checkout take turns on one SQLite file, each
# running one ignored step of tests/secretary/order_runs.rs (`versions`). The
# release runs the same test file, built against the published crate in a
# scratch package.
#
#   order_runs.sh <scratch directory> [<version>]
#
# It needs that release and its dependencies in the local cargo registry, and
# builds offline. Remove the scratch directory afterwards.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=${1:?usage: order_runs.sh <scratch directory> [<version>]}
old=${2:-0.6.2}
# A package for each version, so that none runs what was built for another.
mkdir -p "$work/$old/old"
work=$(cd "$work/$old" && pwd)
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
sins = { version = "=$old", features = ["assembly", "log"] }

[dev-dependencies]
async-trait = "0.1"
chrono = { version = "0.4", default-features = false, features = ["clock", "serde", "std"] }
futures = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tempfile = "3"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "test-util", "time"] }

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

# A run in flight that the release dispatched is completed after the upgrade.
step old upgrade enact_the_order
step old upgrade start_a_run
step new upgrade complete_the_run_in_flight

case $old in
0.[0-6].*)
    # Downgrade with a run staged. 0.6.2 takes it for the state before the run
    # and removes it with its first write. Nothing is replayed after the
    # upgrade.
    step new taken enact_the_order
    step new taken leave_a_run_staged
    step old taken run_now_over_a_staged_run
    step new taken complete_the_run_in_flight

    # Downgrade with a run staged that 0.6.2 only reads. The run is dispatched
    # after the upgrade, and 0.6.2 completes a run that this version
    # dispatched.
    step new kept enact_the_order
    step new kept leave_a_run_staged
    step old kept read_the_orders
    step new kept settle_the_staged_run
    step old kept complete_the_run_in_flight
    ;;
*)
    # Since 0.7.0 each dispatches the run that the other left staged.
    step new taken enact_the_order
    step new taken leave_a_run_staged
    step old taken settle_the_staged_run
    step new taken complete_the_run_in_flight

    step old kept enact_the_order
    step old kept leave_a_run_staged
    step new kept settle_the_staged_run
    step old kept complete_the_run_in_flight
    ;;
esac

echo "PASS standing-order runs across $old and the checkout"
