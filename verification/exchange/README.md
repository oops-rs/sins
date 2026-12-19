# Task exchange over a host-owned pipe

From the SINS root, run the following with the dependency cache populated.

```sh
cargo test --locked --offline --manifest-path verification/exchange/Cargo.toml
```

To also test the frozen 0.1.0, 0.2.0 and 0.3.0 Me responses, run the compatibility lab first in a fresh temporary directory.

```sh
scratch=$(mktemp -d)
python3 verification/compat/run.py --output "$scratch/compat"
for version in 0.1.0 0.2.0 0.3.0; do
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
