#!/usr/bin/env bash
# Rollback lab for tenure-bound personal grants. Run from the repository root.
#   1. This checkout writes two SQLite logs holding bound and default grants.
#   2. SINS 0.4.0, from `git archive`, opens them with v040.rs.
#   3. This checkout opens them again.
# An optional argument names an existing directory. The 0.4.0 checkout and the
# logs are then kept in a new directory made inside it, and nothing that was
# already there is touched. With no argument they go to a temporary directory,
# which is removed at the end.
set -euo pipefail
base=${SINS_BASE:-a823f36cda5f03aa4a8cdc9c58c0ad8c4970c3d7}
jobs=${SINS_JOBS:-2}
root=$(git rev-parse --show-toplevel)
if [ $# -gt 1 ]; then
    echo "usage: $0 [existing directory]" >&2
    exit 2
elif [ $# -eq 1 ]; then
    if [ ! -d "$1" ]; then
        echo "$1 is not an existing directory" >&2
        exit 2
    fi
    work=$(mktemp -d "$(cd "$1" && pwd)/tenure-lab.XXXXXX")
    echo "keeping the lab in $work"
else
    work=$(mktemp -d)
    trap 'rm -rf "$work"' EXIT
fi
mkdir "$work/stores" "$work/v040"
export SINS_TENURE_STORES="$work/stores"

cd "$root"
cargo test --locked --features host -j "$jobs" --test tenure stores_for_the_downgrade_lab
git archive "$base" | tar xf - -C "$work/v040"
cp verification/tenure/v040.rs "$work/v040/tests/tenure_v040.rs"
(cd "$work/v040" && cargo test --locked --features host -j "$jobs" --test tenure_v040 -- --nocapture)
cargo test --locked --features host -j "$jobs" --test tenure -- --ignored bound_grants_outlast
