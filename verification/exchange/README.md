# Task exchange over a host-owned pipe

From the SINS root, run the following with the dependency cache populated.

```sh
cargo test --locked --offline --manifest-path verification/exchange/Cargo.toml
```

To also test the frozen Me responses of every published version, run the compatibility lab first in a fresh temporary directory.

```sh
scratch=$(mktemp -d)
python3 verification/compat/run.py --output "$scratch/compat"
for version in 0.1.0 0.2.0 0.3.0 0.4.0 0.5.0 0.6.0 0.6.1 0.6.2 0.7.0 0.7.1 0.8.0 0.8.1 0.9.0 0.9.1; do
  suffix=""
  if [ "$version" != 0.1.0 ]; then suffix="-$version"; fi
  SINS_LEGACY_HOST="$scratch/compat/published$suffix/target/debug/probe" \
  SINS_LEGACY_ME="$scratch/compat/legacy-me$suffix.json" \
  SINS_LEGACY_VERSION="$version" \
    cargo test --locked --offline --manifest-path verification/exchange/Cargo.toml
done
```

The test process sends JSON-RPC to a fresh Rust host process per request. EOF ends a single input frame. The test supplies fixed route identities over private pipes. Each receiving organization routes its local service Speaker to one internal chair. No executor or execution mandate is installed. No listener, external account, model or real worker is used. The host trusts its launcher for this test only.

Each direction uses an independent SQLite store. A receiver exits after accepting a request and before sending a response. Another process reopens its store with newly generated credentials and recovers the ticket. The test also checks duplicate submission, intent conflicts, peer isolation and the local task count. The audit mode inspects only the fixture via the native SDK, outside RPC.

A legacy Me object provides no offer. This is a negative negotiation check. It does not imply a 0.1.0 application can serve JSON-RPC.

With `SINS_LEGACY_HOST` set, the test inserts a published SDK reader between
the interrupted submission and the new receiver's recovery. The older
binary reads the committed request as an ordinary task and appends a
threaded note. The candidate verifies this reply, the stable Senate ID
and the single task root after recovery. The older binary never handles
a remote RPC itself. The pipe fixture has its own 64 KiB input cap.

## Task exchange between two loopback processes

`tests/loopback.rs` is the S6.3 gate and `tests/ablations.rs` covers the
ablation table in the [compatibility plan](../../docs/compatibility.md). Both
start hosts only through [the host contract](HOST.md) and speak raw JSON over
`127.0.0.1`. The first command above runs them together with the stdio tests.
To run them alone:

```sh
cargo test --locked --offline --manifest-path verification/exchange/Cargo.toml \
  --test loopback --test ablations
```

The default is this crate's `loopback-host` binary. To test another
implementation, name it as a JSON array with absolute paths:

```sh
SINS_EXCHANGE_HOST_CMD='["python3","-I","/abs/peer.py"]' \
  cargo test --locked --offline --manifest-path verification/exchange/Cargo.toml \
  --test loopback --test ablations
```

The cross-kernel ablation compares that host with the default one. Without the
variable it checks only the default host and prints that the comparison was
skipped (add `-- --nocapture` to see it).

Each organization has its own directory, store, route file and tokens, and each
process gets an empty home. The suite counts roots and events with `audit` after
the serving process exits. A SINS restart records its chair again, so event
counts are compared with a restart that does no work.

Limits of this evidence:

- No executor is installed. An extra callback would show only as an extra event.
- The disclosure check looks for the default host's private names. It says
  little about a host that uses other names.
- The SINS host writes `--product-version` to stderr and nowhere else.
- The SINS host announces its chair once and never refreshes its presence. Use
  it for short runs only.
- A reused request ID with a destination that is not exported may be refused as
  unavailable or as a conflict. The wire contract does not order the two checks.
  With the destination exported, only a conflict passes.
