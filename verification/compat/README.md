# Frozen SDK and storage probe

Run `python3 verification/compat/run.py` from the library root with Python 3.11+
and the locked packages already present in Cargo's cache. Cargo builds offline. Pass
`--fetch` to prefetch the published dependencies with Cargo before building.
Use `--output /path/to/new-directory` to keep binaries, synthetic databases
and `legacy-me.json` (0.1.0) and `legacy-me-<version>.json` for later releases.
For a separate peer test, run
`published/target/debug/probe legacy` inside the output directory. It prints
the original Me document from a volatile instance.

The fixture manifest and lock pin the published 0.1.0 checksum. The runner
uses the same embedded dependency graph for later releases, changing only the SINS
version and checksum in a scratch lockfile. Each release must build locked.
All independent scratch directories use the same consumer. Only the
candidate substitutes the local SINS path and resolves any resulting lock
changes. The runner checks the candidate lock entry and runtime Me version
against the local manifest. Each build uses its own target. No build requires RPC.

Each producer and reader combination uses three separate
processes. The first creates a private committee and task and saves a cursor.
The second resolves and retries the task, appends a reply and advances the
cursor. The first reads the reply back. Both participants reject a stale epoch
and refuse an unauthorized lookup. Negative controls corrupt a saved locator
and simulate a newer schema on a disposable database. An altered locator must
trip the verifier, and the restored original must pass. A newer file must
be refused without changing its bytes. A memory control creates no database.

Passing this matrix only covers these SDK paths, fixtures and schema versions.
It does not imply that the legacy application can negotiate task exchange,
that arbitrary downgrades work or that all future 0.x changes must be additive.

Each combination also reserves two slots of an explicitly delegable
mandate and completes one callback. The other version verifies its receipt,
reads the budget and revokes the mandate. The original reader then has to
observe the same revocation and refuse execution of the pending task. An
exclusive marker file detects any repeated callback. The compatibility
runner itself does not need RPC.

Pass the absolute path to the published probe as `SINS_LEGACY_HOST` to the
[stdio test](../exchange/README.md) to exercise a legacy read and reply
between an RPC commit and its recovery. Only use fresh temporary test directories.

Each writer also emits English and Chinese seat triage payloads. Both
readers check the verdict, rule and full legacy reason. Writers from 0.3.0 onward
include structured matches. Readers from 0.3.0 onward verify the exact
evidence and its absence in older records. This fixture checks decoding only.

## Standing-order runs

`verification/compat/order_runs.sh <scratch directory>` builds
`tests/secretary.rs` against the published 0.6.2 in a scratch package and lets
that build and the checkout take turns on one SQLite file, each running one
ignored step of `tests/secretary/order_runs.rs` (`versions`). It covers a run in
flight across the upgrade and an order entry that holds `staged` across a
downgrade. See [standing-order runs](../../docs/compatibility.md#standing-order-runs).
To run the whole file against 0.6.2, use `cargo test --offline --test secretary
order_runs` in the scratch directory's `old` package.

## Closing records

`verification/compat/closings.sh <scratch directory>` does the same with
`tests/closings.rs` and its module `versions`. It covers an adjournment and a
last approval that 0.6.2 left unfinished, a dissolution of 0.6.2 that lost a
note, and entries with `refused` or `owed` that 0.6.2 reads or stores. See
[closing records](../../docs/compatibility.md#closing-records). With `released`
as a second argument it runs the whole file against 0.6.2, where the tests of
a fault of 0.6.2 fail.
