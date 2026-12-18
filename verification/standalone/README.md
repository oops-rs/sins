# Standalone service

Run `cargo run` from this directory with Rust 1.95 or newer.

The example creates an in-memory organization with a service Speaker and one
chair. A ten-minute grant allows one execution of a fixed report counter.
Retrying the same slot returns the original work ID without calling the
counter again. Each launch starts a new organization with a fresh grant.

The callback uses synthetic reports compiled into the binary. It needs no
external credentials, files, model provider or network connection at runtime.

When `senate` leaves scope, shutdown begins automatically. Use
`senate.adjourn().await?` to wait for cleanup and surface errors, for
example before reopening the same SQLite database.
