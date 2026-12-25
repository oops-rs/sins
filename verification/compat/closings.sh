#!/usr/bin/env bash
# Owed closing records across versions. A released version, 0.6.2 unless
# another is named, and this checkout take turns on one SQLite file, each
# running one ignored step of tests/closings.rs (`versions`). The release runs
# the same test file, built against the published crate in a scratch package.
#
#   closings.sh <scratch directory> [<version>]          the turns
#   closings.sh <scratch directory> [<version>] released [-- <test arguments>]
#       the whole file against the release, to see which tests it fails
#
# It needs that release and its dependencies in the local cargo registry, and
# builds offline. Remove the scratch directory afterwards.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
work=${1:?usage: closings.sh <scratch directory> [<version>] [released]}
shift
old=0.6.2
case "${1:-}" in [0-9]*)
    old=$1
    shift
    ;;
esac
# A package for each version, so that none runs what was built for another.
mkdir -p "$work/$old"
work=$(cd "$work/$old" && pwd)
mkdir -p "$work/old"

cat > "$work/old/Cargo.toml" <<TOML
[package]
name = "closings-released"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

# The test file is compiled only with this.
[features]
default = ["host"]
host = []

[dependencies]
sins = { version = "=$old", features = ["host"] }

[dev-dependencies]
async-trait = "0.1"
chrono = { version = "0.4", default-features = false, features = ["clock", "serde", "std"] }
futures = "0.3"
serde_json = "1"
tempfile = "3"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }

[[test]]
name = "closings"
path = "$root/tests/closings.rs"
TOML
cp "$root/Cargo.lock" "$work/old/Cargo.lock"

if [ "${1:-}" = released ]; then
    # Most cases wait for a server that finishes nothing on its own.
    cd "$work/old"
    shift
    CLOSINGS_GRACE_MS=${CLOSINGS_GRACE_MS:-300} cargo test --offline --test closings "$@"
    exit
fi

# step <old|new> <log> <test>
step() {
    local dir=$root flags="--locked --features host"
    if [ "$1" = old ]; then
        dir=$work/old flags=--offline
    fi
    echo "== $1: $3"
    # shellcheck disable=SC2086
    (cd "$dir" && CLOSINGS_DB="$work/$2.db" cargo test --quiet $flags --test closings -- \
        --ignored --exact "versions::$3") | tee "$work/step.out"
    grep -q "test result: ok. 1 passed" "$work/step.out"
}

# Each case starts from no log.
fresh() {
    rm -f "$work/$1".db*
}

# 0.6.2 finishes nothing by itself and knows no refusal.
before_0_7_0() {
    # An adjournment that 0.6.2 stored and did not write is written at the first
    # start of this version, with nobody calling.
    fresh owed
    step old owed leave_an_adjournment_owed
    step new owed find_the_room_finished

    # So is the adjournment that the last approval decided and 0.6.2 never made.
    fresh approved
    step old approved leave_a_room_approved_and_in_session
    step new approved find_the_room_finished

    # A mandate that 0.6.2 dissolved keeps its lost note: its record holds
    # neither the outcome nor what is owed.
    fresh lost
    step old lost leave_a_dissolution_without_a_note
    step new lost find_the_note_lost_and_nothing_owed

    # Downgrade with a refused record set aside. 0.6.2 reads the room, does not
    # store it again, and the record is still listed after the upgrade.
    fresh refused
    step new refused leave_a_room_with_a_refused_record
    step old refused read_a_finished_room_and_change_nothing
    step new refused find_the_refused_record_listed

    # The same with a record still owed beside it. 0.6.2 writes that one when
    # somebody repeats the call, and its write of the room drops the refusal.
    fresh forgotten
    step new forgotten leave_a_room_with_a_record_refused_and_one_owed
    step old forgotten finish_the_room_and_forget_the_refusal
    step new forgotten find_the_refusal_forgotten

    # Downgrade with an adjournment owed. 0.6.2 finishes it as it always did,
    # when somebody repeats the call.
    fresh repeat
    step new repeat leave_an_adjournment_owed
    step old repeat finish_the_room_by_a_repeat
    step new repeat find_the_room_finished

    # Downgrade with a note owed that 0.6.2 only reads. It is written at the
    # next start of this version.
    fresh kept
    step new kept leave_a_dissolution_without_a_note
    step old kept read_the_mandate
    step new kept find_the_note_written

    # The same when 0.6.2 stores the mandate: a repeated dissolution drops what
    # was owed, and the note is lost as it is on 0.6.2.
    fresh dropped
    step new dropped leave_a_dissolution_without_a_note
    step old dropped dissolve_again
    step new dropped find_the_note_lost_and_nothing_owed
}

# Since 0.7.0 each finishes at its start what the other left owed, and both
# keep a refusal.
since_0_7_0() {
    local turn first second
    for turn in "old new" "new old"; do
        read -r first second <<<"$turn"

        fresh owed
        step "$first" owed leave_an_adjournment_owed
        step "$second" owed find_the_room_finished

        fresh note
        step "$first" note leave_a_dissolution_without_a_note
        step "$second" note find_the_note_written

        fresh refused
        step "$first" refused leave_a_room_with_a_refused_record
        step "$second" refused find_the_refused_record_listed
        step "$first" refused find_the_refused_record_listed

        # The record that was only owed is written, and the refusal stays.
        fresh both
        step "$first" both leave_a_room_with_a_record_refused_and_one_owed
        step "$second" both find_the_refused_record_listed
        step "$first" both find_the_refused_record_listed
    done
}

case $old in
0.[0-6].*) before_0_7_0 ;;
*) since_0_7_0 ;;
esac

echo "PASS owed closing records across $old and the checkout"
