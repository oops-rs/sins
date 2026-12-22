#!/usr/bin/env bash
# Run one SDK revision in isolation with this checkout's test sources.
set -euo pipefail
cd "$(dirname "$0")"
here=$PWD
case "${1:-}" in
    original) features=(--no-default-features) ;;
    keyed) features=(--features keyed) ;;
    *) echo 'usage: bash compare.sh original|keyed REVISION' >&2; exit 2 ;;
esac
revision=$(git rev-parse --verify --end-of-options "${2:?missing revision}^{commit}")
echo "$1 $revision"
mkdir -p target
snapshot="$here/target/$1-source"
# Only clean up if we created the directory. A concurrent run must not
# share its source snapshot or the matching Cargo outputs.
mkdir "$snapshot"
trap 'rm -rf -- "$snapshot"' EXIT
git -C ../.. archive "$revision^{tree}" Cargo.toml Cargo.lock src examples | tar -C "$snapshot" -xf -
mkdir -p "$snapshot/verification/conference"
cp -R Cargo.toml Cargo.lock src tests "$snapshot/verification/conference/"
cd "$snapshot/verification/conference"
# The lockfile pins one SDK version. Point its sins entry at this revision's.
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$snapshot/Cargo.toml" | head -n 1)
python3 -I - "$version" <<'PY'
import pathlib, re, sys
lock = pathlib.Path("Cargo.lock")
text, n = re.subn(r'(name = "sins"\nversion = )"[^"]*"', rf'\1"{sys.argv[1]}"', lock.read_text())
assert n == 1, n
lock.write_text(text)
PY
args=(--offline --locked -j 8 --target-dir "$here/target/$1-build" "${features[@]}")
nice -n 10 cargo test "${args[@]}" -- --nocapture --test-threads=1
nice -n 10 cargo clippy "${args[@]}" --all-targets -- -D warnings
