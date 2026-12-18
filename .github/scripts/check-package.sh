#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

export CARGO_TARGET_DIR="$scratch/build"
cargo package --locked
archives=("$scratch"/build/package/*.crate)
[[ ${#archives[@]} == 1 && -f ${archives[0]} ]]
mkdir "$scratch/kernel"
tar -xzf "${archives[0]}" -C "$scratch/kernel" --strip-components=1

# Exercise archived public APIs, including signing and restart, before copying
# any consumer files into the extraction. Keep this target local to one archive.
cargo test --locked --manifest-path "$scratch/kernel/Cargo.toml" \
  --features federation,embedded --test federation --test rpc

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
  if [[ "$app" == exchange ]]; then
    cargo test --locked --manifest-path "$consumer/Cargo.toml" --all-targets
  else
    cargo check --locked --manifest-path "$consumer/Cargo.toml" --all-targets
  fi
done
