# Architecture

SINS coordinates principals, their agents and their work inside an application. The application supplies identities, storage and callbacks. It chooses a transport, a user interface and any model provider. The kernel starts without a listener.

## A request through the kernel

1. A host builds a [Charter](../src/engine/sdk.rs) and convenes a Senate. A service principal can hold the Speaker office. The office, a seat in a committee and an execution grant each answer a different question.
2. A [Client](../src/engine/embedded.rs) invokes a [Procedure](../src/engine/procedure.rs) with credentials. Authentication binds a principal to that request. A host adapter can translate protocol inputs using the same operation rules.
3. The committee writer serializes the change and checks live authority before committing. A stable event ID allows the caller to reconcile a retry with the stored receipt. Readers can replay the log by sequence. A sequence has meaning within a particular committee and log epoch.
4. A task can be visible without permission to execute it. A mandate limits the callback, target, time and budget. A delegated child remains subject to its parent. Callers must reconcile an interrupted external action against their own system before retrying it.
5. The owner controls lifetime. Dropping the owner initiates shutdown. Await `adjourn()` to wait for cleanup and observe errors. A retained client cannot keep an organization alive.

See the [standalone service](../verification/standalone/src/main.rs) for a bounded callback and a duplicate retry. The [independent consumer](../verification/embedded) covers durable recovery, delegation and withdrawal.

## Budget boundaries

An eligible direct human approval stamps a child count and deadline on one Chair request.
An explicit service run ceiling applies independently to each execution
policy or scheduled window at startup. The compatibility default is
`min(delegation.max_children, 8)`. Both charter preflight and recovered
roster validation use the same limit. The policy's declared run count
is bound to its ID, along with the other policy terms. Claims, retries and revocation keep their existing keys.

Size the host for the sum of registered slots. Each slot reserves two event
IDs. At the maximum of 255 windows with 255 runs each, one schedule has 65,025 slots. Prefer
smaller bounded policies unless the workload needs that capacity.

A mandate status read requests occupied slots for one policy or window.
Memory reads its ordered key range under one lock. SQLite uses one indexed
range query and validates matching JSON values. Stores that only implement
exact registry reads keep the previous per-slot behavior through the default
`LogStore::registry_slots`. Results are ordered numerically. The revocation
lookup is separate. A status read neither reserves a slot nor authorizes work.

## Storage and replay

The default feature set exposes data types and deterministic folds. The `memory` feature adds the in-process engine using a volatile log. The `log` feature adds SQLite. The `embedded` feature combines them. Check the feature graph of the final application because Cargo unifies dependency features.

The engine reserves a persistent store before restoring writers. Keep its sidecar files and the database together in an application-controlled directory. Test migrations on a copy before upgrading a durable installation. Do not write to the active store through an independent handle. Raw writes would skip live delivery and the engine's admission checks.

## Trust boundary

- Give routine consumers a Client. Limit an Observer to its intended projection. Keep raw storage and administrative handles inside the trusted host.
- A transport host owns connection handling, display text and configuration files. It authenticates external callers before mapping them to local identities. The kernel enforces committee visibility and the authority of a request at the point of action.
- `host` enables transport operations and host-specific workflows. `assembly` enables explicit grants at startup. `fixture` is for tests. Cargo features do not identify a principal.
- Callbacks run in the embedding process. SINS cannot undo external effects or sandbox callback code. Apply application-specific isolation, resource limits and idempotency outside the kernel.
- Local cross-organization locators and scoped queries do not establish a network trust relationship. A deployment must negotiate compatibility and authorization independently.

## Compatibility

Before opening an older store, read the migration notes for [0.2.0 consumers](../CHANGELOG.md#migrating-from-020) and, if applicable, [0.1.0 consumers](../CHANGELOG.md#migrating-from-010). Pin a compatible version in the final application and test old records, interrupted operations and a restore before changing versions. A missing capability must never expand a grant. The crate does not promise independent version interoperability across transports.

See the [compatibility matrix](compatibility.md) for the task exchange contract and verification matrix. The [optional RPC API](rpc.md) leaves transport with the host.

See [Federation](federation.md) for organization identity, operational credentials, local treaty authority and recovery.

## Seat-grant evidence

For a request from another agent, the trusted Speaker records the matched
grant ID, target seat, grantor and grantee in each entry of
`meta.triage.seat_grants`. Root decisions and inline Speaker relays use the
same representation. Supply the authoritative decision for that request
to the delivery check. A caller-supplied list is never evidence of authority.

A new receiver checks the recipient mapping and the exact grant for the
seat being delivered to against current state. Revoking one grant stops
delivery to that seat. A person can still be matched directly. The list
neither grants execution rights nor replaces live ownership and expiry checks.

Only an absent field selects legacy reason matching for an agent. Explicit
null and malformed entries fail decoding. Empty or inconsistent evidence
cannot be rescued by a matching reason. Readers must retain structured
evidence when caching decisions and refuse delivery on a decoding error.
Older readers ignore the new field and still need the original localized
reason. Keep both representations during mixed-version operation. No
database migration or rewrite of historical events is required.

## Personal secretaries

A team appointment gives a registered session access to the team's shared work.
Intelligent tasks require a separate intelligent grant or an independent office
role. Clearing a scoped override restores any independently held office rights.
A team assignment or handoff transfers no execution authority.

The trusted local adapter uses `engine::host::ops::secretary_work` with the
`host` feature. See [the hosted consumer](../tests/personal.rs). The adapter
verifies human presence for grant changes and authenticates the originating
session on dispatch. Only the host's local person identity can call
`issue_grant`, `issue_tenure_grant`, `list_grants`, `revoke_grant` and
`dispatch`. Never derive an actor or consent from chat text.

1. Appoint the session with `put_session`. Present the full terms of
   `secretary_work::SecretaryGrant` to the person. Call `issue_grant` with
   a fresh ID for one owned session, committee and owned Chair. Keep the ID
   and terms for review and revocation. An interrupted reservation without
   terms is inert. Reconcile before issuing a replacement.
2. Call `dispatch` with the authenticated session, grant ID, zero-based slot
   below `max_requests`, and exact body. Keep that slot across retries.
   One durable request consumes the slot even if the reply is lost.
   The event returned by `dispatch` is a receipt. Revocation after commit
   can prevent execution while the receipt remains valid.
   A changed request cannot reuse it. Only the current named Chair qualifies.
   The root records the Secretary as sender and the person as authorizer.
3. Use the existing Chair delegation command. Each root gets the lower of
   the grant and server child ceilings. A disabled delegation policy or zero
   children permits root work only. A positive budget expires at the earlier
   of grant expiry and the server deadline. A change of Chair invalidates
   outstanding permits from the old tenure. The personal grant names a seat
   holder, so unused slots can be used when that same Chair returns.
   To end the whole grant with the tenure instead, issue it with
   `issue_tenure_grant`. The Chair must hold an explicit appointment. Once
   the Chair changes, by appointment, seat removal or succession, no slot of
   that grant can be used again, even if the same Chair returns. A restart
   within the tenure keeps the grant. A retry of the issue keeps the first
   tenure and is refused after it ends. Use a fresh ID for the next tenure.
   The tenure is the one in office when the committee's writer handles the
   issue, not when the person confirmed the terms. If the Chair left and
   returned in between, the grant binds the new tenure.
4. Read a fresh delegation permit for the root or child immediately before
   work and check it with `allows` against the stored event. A receipt or
   event alone cannot establish current authority. Revoke the personal ID
   with `revoke_grant` to stop future use across its roots. Dismissing the
   session retires that person's grants on it. Reappointment requires fresh IDs.
   Going offline alone has no such effect. Already committed effects require
   reconciliation by the host.

`list_grants` returns the calling person's own registered, unexpired terms for
sessions on their current team, including grants that were never used. Use it to
find a grant whose receipt was lost or to settle an unknown issue or revocation.
It has no remaining count. Count distinct slots in the committee's complete
history, and treat a partial history as unknown. Unused slots are not a promise:
the listing does not check the Chair, seats or committee access and may be stale
once returned. It never replaces the checks in steps 2 and 4. Once outstanding calls settle, an absent ID is
not usable at the time of the reading. Absence alone does not say why. Compare the receipt's expiry.
Retry an unknown issue with its original ID and terms only while the person's
consent still stands. An ID reserved by an interrupted issue refuses the retry
and needs a fresh ID. `revoke_grant` rejects an ID that never arrived.

A grant from `issue_tenure_grant` stays listed after its tenure ends, though no
slot can be used again. The listing does not say which call issued a grant.
Record the kind in the host's own receipt. The end of the tenure does not
delete the terms. While they are unexpired, the Secretary session still
cannot act as an ordinary delegated worker on other tasks, as with any
personal grant it holds. The session can be an ordinary worker again only
once it holds no unexpired personal grant, from either call, and meets the
usual worker conditions. Revoke each remaining grant with `revoke_grant`,
dismiss the session, or wait for expiry.

The committee's writer checks whether the caller of `issue_tenure_grant` is
still waiting after it takes the personal gate. If the call was cancelled or
timed out by then, the writer writes nothing. A cancel or timeout after that
check can still commit, even before the first write lands, and a failed
second write can leave only the reservation. `list_grants` waits for the
gate, so it shows the real result once the writer is done. An absent entry
does not prove that the ID is unreserved.

Hosts must handle these boundaries themselves:

- An issue with an unknown outcome is settled with its original ID, kind,
  terms and slots, never with a fresh ID alone. After a 5xx, retry once with
  the same ID and terms. A 400 can mean an interrupted reservation, a revoked
  ID, or the same ID already holding different terms that may still be
  live. A 403 can mean the Chair changed before the issue. Let in-flight
  calls finish, then compare `list_grants` with the receipt. Issue a fresh
  ID only after `revoke_grant` has succeeded for the original or, with no
  call in flight, reports it unknown. It succeeds for a bare reservation, which stays
  inert. An
  unknown outcome must never become two live grants.
- A dispatch that answers 403, 500 or 503 may still have committed. A 503 can be
  a timeout while the original call is still queued. Let in-flight calls
  finish first, then read the committee history. After that the log decides.
- Revocation writes no committee event. A host that watches only the event
  log does not see it, and a permit read earlier still passes `allows`.
  Take a host lock around "read permit, record start" and hold it for
  writing while revoking, so no task starts after a revocation returns.
- The built-in SQLite store uses WAL with `synchronous=NORMAL`. Power loss
  can drop the latest commits, including a revocation that returned
  success. Keep revocation intents and revoke again after an unclean restart.

The personal gate orders grant changes against committee admission. There is
no periodic grant sweep. Expired terms are filtered at use and pruned on
later writes. Permanent ID reservations prevent reuse. The host enforces
access to actual tools, releases, deployments and other external effects.
