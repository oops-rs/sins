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

# Verification helpers belong to the source checkout. Check before staging consumers.
if [[ ! -f "$scratch/kernel/README.md" || -e "$scratch/kernel/verification" ]]; then
  echo "Expected the crate README and no verification workspace in the archive" >&2
  exit 1
fi

# Exercise seat evidence, registry slots, signing and restart before copying
# any consumer files into the extraction. Keep this target local to one archive.
cargo test --locked --manifest-path "$scratch/kernel/Cargo.toml" \
  --features federation,embedded --lib --test conformance --test federation --test rpc
kernel_id=$(cargo pkgid --locked --manifest-path "$scratch/kernel/Cargo.toml" -p sins)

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
  manifest="$consumer/Cargo.toml"
  # A matching version alone could still resolve to the registry or checkout.
  resolved=$(cargo pkgid --locked --manifest-path "$manifest" -p sins)
  if [[ "$resolved" != "$kernel_id" ]]; then
    echo "$app resolved $resolved, expected $kernel_id" >&2
    exit 1
  fi
  cargo test --locked --manifest-path "$manifest" --all-targets
  # It has no tests. The program itself asserts what the README promises.
  if [[ "$app" == standalone ]]; then
    cargo run --locked --manifest-path "$manifest"
  fi
done
