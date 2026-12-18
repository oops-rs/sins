#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

cargo package --locked --target-dir "$scratch/build"
archives=("$scratch"/build/package/*.crate)
[[ ${#archives[@]} == 1 && -f ${archives[0]} ]]
mkdir "$scratch/kernel"
tar -xzf "${archives[0]}" -C "$scratch/kernel" --strip-components=1

# The consumers use ../.. as their dependency. Recreate that layout outside
# the checkout so missing packaged sources cannot fall back to the workspace.
for app in standalone embedded exchange; do
  source="verification/$app"
  consumer="$scratch/kernel/$source"
  mkdir -p "$consumer"
  cp "$source/Cargo.toml" "$source/Cargo.lock" "$consumer/"
  for dir in src tests examples; do
    if [[ -d "$source/$dir" ]]; then
      cp -R "$source/$dir" "$consumer/"
    fi
  done
  cargo check --locked --all-targets \
    --manifest-path "$consumer/Cargo.toml" \
    --target-dir "$scratch/target-$app"
done
