# Federation and GreatSeal

This is the local S7 candidate. The 0.1.0 release predates federation.
Enable `federation` to use the JSON-RPC exchange through an explicit
organization agreement. Add `embedded` for persistent SQLite state.
The kernel does not install a service, read a Keychain, write a private
key, contact peers or manage a certificate authority.

## Identity and first use

A running Senate has a random 128-bit SenateId. Read it with `senate.id()`
or `client.senate_id()`. A normal startup needs no identity arguments and
generates no signing keys. Built-in stores reserve the ID in
`sins:organization:v1` on first engine startup, including when opening an
old log. This adds one registry record without changing the database schema,
epoch or committee sequence. A new memory store gets a fresh identity.
A custom store must explicitly implement atomic identity persistence and
receipt support for federation. Otherwise an ordinary local engine may use
a session identity.

For a planned move, drain the old owner and transfer the complete durable
store through a trusted channel. Pin the expected ID with
`Senate::charter(name).identity(id)`. A conflicting stored ID fails startup.
A fresh replacement log can reuse the public ID but has a new epoch and
no recovered grants. Possession of that ID does not authenticate the new
machine. A clone can retain both ID and epoch. Fence the previous instance,
protect the registry against rollback and reconcile outstanding work before
admitting traffic. Only one acting engine may manage each shared store.

## Two responsibilities

The **sending host** selects a trusted root signer and a distinct operational
signer. An implementation of `Signer` returns a 32-byte public key and Ed25519
signatures. The signing handle stays in the host. Authorize signing only for
that key's intended purpose. The receiving host independently verifies the
peer's initial organization ID and root pin, and authenticates its transport.
Never accept a serialized GreatSeal as proof of identity from the connection.

The **receiving owner** chooses one local Service Speaker policy, committee,
chair, public destination, time window, profile and scope. Ratify the export
using `senate.federation().ratify(&seal, treaty)`. Only the owner has this
interface. The corresponding local RPC Service Speaker credentials stay on the
receiving side. No treaty grants local callback execution, local administrator
access, directory access or rights in a third organization.

## Provisioning without a startup prompt

```rust
use sins::federation::{Credential, GreatSeal, SealError, Signer};

fn provision(
    pin: &GreatSeal,
    device: &dyn Signer,
    saved: Option<&Credential>,
    issuer: impl FnOnce() -> Result<Credential, SealError>,
) -> Result<Credential, SealError> {
    // Only ask the host for an issuance when absent or near expiry.
    pin.credential_for(device.public_key(), saved, 3600, issuer)
}
```

The host stores the returned public credential and chooses the renewal
threshold. A valid cached credential outside that window never calls the
issuer. A mismatched, stale or recalled credential fails closed. The host
must approve a new binding before replacing it. For initial enrollment
or renewal an authorized issuer can call `seal.accredit(root, device_key,
expires_at)` using Unix seconds. An offline root must become available
for issuance. No automatic online issuer or silent fallback is assumed.

## Exchange

1. Authenticate the channel and select the agreement locally. Confirm the
   public destination, direction, profile and expected commitment out of band.
   Both sides must agree on the terms. The host is responsible for any
   negotiation UI. The receiver records its own ratification. The sender's
   operational signature binds each request to the commitment.
2. The receiver calls `challenge(peer, treaty_id)` and retains the one-use
   Challenge. Send only the serializable Prompt. Never accept the retained
   receiver state from a network input. Limit pending challenges per peer.
3. The sender checks the prompt's sender, receiver, treaty ID and terms digest
   against the approved connection. Sign the exact JSON bytes with
   `prompt.sign(&credential, device, bytes)`. Return the serializable Proof
   and the unchanged bytes. Do not sign an unverified challenge.
4. The receiver consumes the challenge via
   `federation.dispatch(&local_service, challenge, &proof, bytes).await`.
   A proof cannot be reused with a different request, receiver or challenge.
   The challenge has a 60-second ceiling with both wall and monotonic checks.
   Hosts need reliable clocks for treaty windows and credential expiry.
5. Use a fresh challenge for each document, including retries. Apply the
   [task exchange recovery rules](rpc.md) to lost replies. Do not automatically
   fall back to a direct Dispatcher or a legacy method after any rejection.

The receiver's local mapping and its hash are private. An opaque commitment
does not disclose the route directly, but is no substitute for confidentiality.
The host must protect the channel, authenticate the responder, limit inputs and
map failures to disclosure-safe errors. Do not return local policy records
or secret material to callers.

## Changes and recovery

| Operation | Required approval and outcome |
| --- | --- |
| Replace a device | Accredit its replacement and deliver a signed recall of the old key to each peer. Other accredited devices remain usable. |
| Rotate the root | The current and successor roots sign the same transition. Apply in order to each receiver. Revision advances. Reissue operational credentials. Existing agreements and tickets remain valid under the new trust chain. |
| Lost root | A trusted operator independently verifies the replacement. Call `rebind` locally on each peer, then ratify fresh treaty IDs. Old credentials, treaties and receipt access do not carry over. Prior business IDs remain reserved. |
| Withdraw | Call `withdraw(peer, treaty_id)`. This is terminal for that ID. It stops new admissions and invalidates pending permits before storage handoff. Committed work and local execution have their own lifecycle. |
| Disconnected peer | No automatic propagation is promised. A receiver can act on a signed change only after receiving it. Limit exposure through expiry and explicit local suspension or withdrawal. |

Read-only treaties allow discovery, resolution and reads within the same
organization and route. They can read receipts for that route under the same
trust lineage. Treaty withdrawal does not remove other independent grants.
A receiver holds the public pin, retired keys and treaty tombstones in its
private registry. Changes are serialized locally. After a cancelled management
call, inspect current state before retrying. A failure to save a withdrawal is
not a successful revocation. Stop admitting affected peers until reconciled.

## Verification and limits

See `tests/organization.rs` and `tests/federation.rs` for executable examples.
They use synthetic key handles and in-process exchanges with JSON round trips.
They exercise independent organizations, withdrawal during a blocked verifier,
replay, rotation, restart and recovery. The host is responsible for secure
random key generation, local approval, private storage, remote deployment,
clock integrity and backup history. This release candidate has no universal
trust directory, background federation service, network enrollment or global
revocation channel.
