# Frozen SDK and storage probe

Run `python3 verification/compat/run.py` from the library root with Python 3.11+
and the locked packages already present in Cargo's cache. Cargo runs offline.
Use `--output /path/to/new-directory` to keep binaries, synthetic databases
and the published example's `legacy-me.json`. For a separate peer test, run
`published/target/debug/probe legacy` inside the output directory. It prints
the original Me document from a volatile instance.

The fixture manifest and lock pin the published 0.1.0 checksum. The runner
copies the same consumer to two independent scratch directories. Only the
candidate substitutes the local SINS path and resolves any resulting lock
changes. The runner checks the candidate lock entry and runtime Me version
against the local manifest. Each build uses its own target. Neither build requires RPC.

Each of the four producer and reader combinations uses three separate
processes. The first creates a private committee and task and saves a cursor.
The second resolves and retries the task, appends a reply and advances the
cursor. The first reads the reply back. Both versions reject a stale epoch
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
