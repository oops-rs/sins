# Contributing to SINS

Start with a behavior someone can observe through the [public API](README.md). For a proposal, describe the consumer, the current limitation and the smallest change that would resolve it. For a bug, include a minimal synthetic reproduction. Omit credentials, private logs and real task content.

## Development

Use stable Rust for formatting and Clippy. The minimum supported Rust version is 1.95.0. Run the affected feature independently so Cargo feature unification cannot hide a dependency.

```sh
cargo fmt --check
cargo test --locked
cargo test --locked --features memory
cargo test --locked --features embedded
cargo test --locked --features assembly
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --manifest-path verification/embedded/Cargo.toml
cargo test --locked --manifest-path verification/personal/Cargo.toml --all-targets
```

For a public API or packaging change, check the actual archive from a clean checkout with Bash.

```sh
bash .github/scripts/check-package.sh
```

The [CI matrix](.github/workflows/ci.yml) covers Linux, macOS and Windows, independent feature builds and the minimum compiler. Keep the root and consumer lockfiles consistent after dependency or version changes.

## Review

Keep pull requests focused. Explain the invariant, show a failing case or baseline and compare the result after changing one factor. For races, control the ordering directly. For storage changes, check fresh writes, replay and restart. Include the target, toolchain, workload and raw measurements for performance claims.

Use English for shared documentation and Conventional Commits for commit subjects. List compatibility effects and any tests you could not run. Publishing is a separate maintainer action.
