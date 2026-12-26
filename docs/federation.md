# Federation and GreatSeal

This guide describes the version it ships with. SINS 0.1.0 has no federation.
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
using `senate.federation().ratify(&seal, treaty).await?`. Only the owner has this
interface. The corresponding local RPC Service Speaker credentials stay on the
receiving side. No treaty grants local callback execution, local administrator
access, directory access or rights in a third organization.

## Provisioning without a startup prompt

First enrollment reads the issuing organization's public key. Pin this value
independently. After rotation or recall, keep the updated public seal. Calling
`from_signer` again would start at the initial revision.

```rust
use std::time::Duration;
use sins::{SenateId, federation::{Credential, GreatSeal, SealError, Signer}};

fn first_pin(id: SenateId, root: &dyn Signer) -> GreatSeal {
    GreatSeal::from_signer(id, root)
}

fn provision<'a>(
    seal: &GreatSeal,
    device: &dyn Signer,
    saved: Option<&Credential>,
    root: impl FnOnce() -> Result<&'a dyn Signer, SealError>,
) -> Result<Credential, SealError> {
    seal.credential(device.public_key(), saved, Duration::from_secs(86400), root)
}
```

The host saves the returned public credential. The root supplier runs only
for first issuance or expiry. A valid cache skips it completely. Use
`credential_for` for a custom renewal window, and `accredit` for an absolute
deadline. A mismatched, stale, invalid or recalled binding fails closed.
An offline root still needs to be available for issuance. Never use an
untrusted request to select a device for enrollment.

## Approve a route

```rust
use std::time::Duration;
use sins::{Senate, federation::{Export, FederationError, GreatSeal, Scope, TreatyRef}};

async fn approve(home: &Senate, verified_peer: &GreatSeal)
    -> Result<TreatyRef, FederationError>
{
    let federation = home.federation();
    let draft = federation.draft(
        verified_peer, Export::new("review", "ios", "lead")?,
        Scope::Submit, Duration::from_secs(3600),
    )?;
    // Review and persist this exact draft before the first attempt.
    federation.ratify(verified_peer, draft).await
}
```

The draft derives both parties and the receiving store's profile. A volatile
store produces session terms. Require a durable profile before approval if
restart recovery matters. No draft grants access. Each call to draft generates
a new ID. Retry with the **same saved draft**, never by rerunning the entire
function above. Use `Treaty::new` for an assigned ID and scheduled start.

Ratification returns a public `TreatyRef`. Senders must use a locally pinned
reference for `TreatyRef::sign`. The receiver retains the challenge.
A prompt from the wire alone cannot select the sender’s agreement.

Share only the returned reference over a trusted channel. The sender pins it
with the approved public terms. It contains both Senate IDs, the agreement ID
and commitment. It does not include the receiver's private committee or agent.
It is not a bearer credential. A reference does not replace the peer's
independent assessment of the public terms.

## Exchange

1. Authenticate the channel and select the agreement locally. Confirm the
   public destination, direction, profile and expected commitment out of band.
   Both sides must agree on the terms. The host is responsible for any
   negotiation UI. The receiver records its own ratification. The sender's
   operational signature binds each request to the commitment.
2. The receiver calls `federation.challenge_for(&reference).await?` and retains the one-use
   Challenge. Send only the serializable Prompt. Never accept the retained
   receiver state from a network input. Limit pending challenges per peer.
3. The sender checks the prompt's sender, receiver, treaty ID and terms digest
   against the approved connection. Use
   `reference.sign(&prompt, &credential, device, bytes)` to check the pinned
   identities, agreement ID and digest before signing the exact JSON bytes. Return the serializable Proof
   and the unchanged bytes. Do not sign an unverified challenge.
4. The receiver consumes the challenge via
   `federation.dispatch(&local_service, challenge, &proof, bytes).await`.
   A proof cannot be reused with a different request, receiver or challenge.
   The challenge has a 60-second ceiling with both wall and monotonic checks.
   Hosts need reliable clocks for treaty windows and credential expiry.
5. Use a fresh challenge for each document, including retries. Apply the
   [task exchange recovery rules](rpc.md) to lost replies. Do not automatically
   fall back to a direct Dispatcher or a legacy method after any rejection.

A ticket read over a treaty always has the status `accepted`.
`federation.dispatch` builds its own dispatcher and takes no `with_status`
projection. Tell the peer about progress over a channel of your own.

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
| Disconnected peer | No automatic propagation is promised. A receiver can act on a signed change only after receiving it. Limit exposure through short terms and explicit local withdrawal. |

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
clock integrity and backup history. SINS has no universal
trust directory, background federation service, network enrollment or global
revocation channel.
