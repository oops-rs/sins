# Personal Secretary consumer

This standalone Rust host depends only on the public SINS host API. It creates
synthetic principals and sessions and uses memory or a disposable SQLite file.
Run from this directory.

```sh
cargo test --locked --all-targets
cargo run --locked --release --example bench -- 300 > samples.csv
```

Each sample dispatches one fresh root, delegates a child, then obtains and
checks both live permits. The four columns record separate public call durations
in nanoseconds. The root receipt confirms a durable submission. Permission for
execution can expire or be withdrawn between the receipt and the permit read.
The benchmark includes 20 unreported warm-ups per store and uses one growing
log per store per process. It excludes external providers and network traffic.
For comparisons, copy this same consumer to each source snapshot, build with
separate target directories and alternate process order. Do not run compilation
alongside timed measurements.

The package check stages this consumer against the extracted crate and verifies
the dependency identity. The lifecycle tests cover grant-scoped revocation,
policy changes, retry accounting and independent permission checks after a
worker gains authority.
