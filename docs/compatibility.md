# S6 · Compatibility and interoperability

**S6 design and acceptance criteria · baseline SINS 0.1.0.**

SINS 0.2.0 implements a [JSON-RPC binding](rpc.md). The binding defines the exact method names, error codes, storage variants and limitations. This document retains the original design examples and the broader interoperability goals. The published 0.1.0 kernel has no RPC dispatcher.

Two independently deployed products should be able to exchange a task through an explicitly configured connection, even when they use different kernel versions. Compatibility is directional and scoped to a named operation contract. A product may accept requests without originating them. Every organization controls its own execution.

The first acceptance case is a request from iSentinel to Commons. Reverse the roles for a second test. Both names are examples. Neither product, their credentials nor their endpoint defaults belong in the kernel.

## 1. What can be promised

| Contract | Version or identity | S6 promise to test |
| --- | --- | --- |
| Rust SDK | Cargo crate version and enabled features | Compile frozen consumer source with each supported replacement. Record intentional source breaks separately. No Rust ABI contract. |
| Local history | SQLite schema, event and registry semantics, log epoch | Read supported old data, reject unsafe opens before mutation, replay the same decisions, and preserve task identity through supported migrations. |
| Inter-product operations | Profile ID, major version, direction and required behavior | A sender and receiver with a common tested profile and compatible binding can exchange that operation. No synchronized product release required. |
| Transport | Concrete binding and authentication configured by the host | Show the same normalized outcomes through each claimed binding. A common JSON shape alone proves nothing about authorization or retry behavior. |

A successful exchange also requires an authenticated route, an eligible resource and current authorization. A compatible receiver can legitimately refuse a request. A refusal cannot become a permission to attempt the same work through a weaker route.

### Existing anchors

- [Me](../src/api.rs) carries an optional product version and a log epoch. Hosts can override the reported version. The epoch namespaces log positions. Neither value identifies a trusted peer or negotiates a contract.
- [RequestTask](../src/engine/procedure.rs) requests work. [SubmitTask, ResolveTask and GetTask](../src/engine/procedure/task_ref.rs) provide a local handle and lookup. TaskRef contains epoch, committee, root sequence and event ID. ResolveTask can return no visible matching record. Some requests have no readable task-board root.
- [Execution](../src/engine/procedure/execution.rs) and [delegation](../src/engine/procedure/autonomous.rs) have local mandates, claim state and receipts. An interrupted callback can have external effects. A duplicate need not return its original output.
- [SQLite migrations](../src/storage/sqlite/migration.rs) include the flat-name conversion. The schema number does not version semantics of every stored payload. [Discovery](../src/engine/ops/discovery.rs) searches locally visible records. It does not negotiate with a different organization.

## 2. A small first contract

Start with one optional profile, `task-exchange/1`. All three operations below are required for the receiving role. No remote execution, grant issuance, task cancellation, live subscription, conference access or directory replication is implied. Keep the existing SDK and HTTP routes usable unchanged. Do not serialize the Rust Procedure trait or expose a generic remote invoke endpoint.

| Operation | Request from the peer | Minimum response | Local mapping |
| --- | --- | --- | --- |
| Submit | Stable request ID, public destination, text, expected receiver epoch | Durable acceptance with the same request ID and an opaque ticket, or an explicit refusal | Validate the route, bind a local sender and a task-capable destination, submit an ordinary request, verify that the task can be recovered. |
| Resolve | Original request ID and receiver epoch | Same ticket, no match, or indeterminate | Check peer ownership, read the durable mapping, use ResolveTask to reconcile a missing receipt. |
| Read | Ticket and receiver epoch | Coarse status and optional explicitly shareable outcome | Recheck visibility, load via GetTask, verify the local root and project approved fields only. |

The required statuses are `accepted`, `in_progress`, `completed`, `failed` and `unknown`. Report completion only with an explicit product-level completion decision. A raw reply, archived thread, delivery receipt or successful process exit alone cannot prove it. An unknown future state stays unknown. The host persists a shareable outcome before advertising it as retrievable. An application that needs guaranteed artifacts needs a separate tested contract.

An acceptance means that a recoverable local request exists. The receiver can require triage, wait for a human or decline further execution. If execution proceeds, a local Service Speaker can use its own bounded authority to delegate internally. The caller's credentials, roles, deadlines and budgets never become local grants.

### Illustrative logical exchange

The following objects illustrate semantics. They are not routes, a published wire schema or a proposed change to the Rust Me struct.

```json
{"offers":[{"profile":"task-exchange/1","role":"receive"}],"epoch":"log-A"}
{"profile":"task-exchange/1","op":"submit","epoch":"log-A","request_id":"case-19-r2","destination":"ios-review","text":"Review the proposed fix for case 19."}
{"request_id":"case-19-r2","ticket":"t-782","status":"accepted","epoch":"log-A"}
```

The connection supplies the verified peer and receiver identity. The public destination is an explicitly exported service identifier, resolved by the receiver. It can map to a private committee. The sender cannot supply internal author, committee, chair, execution policy, operator identity or raw log metadata. A ticket is a locator. A read still needs authentication and current access.

## 3. Negotiation without ambient trust

1. The host selects an explicit connection, binding and identity mapping. SINS never scans a network or automatically selects a service. An A2A adapter or an explicitly configured Senate connection may carry the exchange. Prove one binding before adding another.
2. On that authenticated connection the receiver advertises supported profiles and roles available to this peer. Derive the offer from implemented operations, configured routes and policy. Do not publish private membership, credentials, worker names, internal capability lists or provider details. Unauthenticated callers receive no private offer.
3. For a new request choose a mutually supported major in the sender's allowed order. The sender must support sending and the target must support receiving. Pin the selected profile, expected epoch, connection identity, operation and destination before sending. Every request carries the selection and the receiver enforces it again before effects.
4. Optional descriptive fields may be ignored only where the schema permits. Unknown required constraints, versions, actions and decision semantics fail before a write. A behavior change to authorization, required outcomes or retry identity needs a distinct contract. Keep offer revisions and cache invalidation local until concrete workloads justify more machinery.
5. On reconnect, identity change, epoch change, withdrawal or incompatible response, discard stale offers. A cached offer is never sufficient to commit. A missing or malformed offer does not prove legacy compatibility. Preserve existing explicit legacy operations on their original path. Never translate a failed profiled task into chat or a less constrained request.

Use the host's existing authenticated discovery mechanism where possible. A fixed adapter can return its preconfigured offer for the first local prototype. The proof must include receiver-side enforcement. Keep discovery out of the default feature graph and avoid a second long-running service.

## 4. Retry and recovery

The sender records the stable request ID, logical receiver, authenticated sender identity, selected profile, destination, expected epoch and original intent **before** sending. Transport IDs may change. The operation identity must survive reconnects and token rotation for the same authenticated principal.

The receiver owns a durable map. Scope each key by receiver identity, epoch, verified sender identity, operation family and request ID. Bind the profile, public destination, original request fields and resolved route at reservation. Changing a field under the same ID is a conflict, including after an alias or route changes. Compare a versioned canonical representation of meaningful fields. Do not base identity on arbitrary JSON serialization or a localized string.

```text
sender saves intent → submit → receiver reserves one local event ID
                                  ↓
                        local request committed
                                  ↓
                       verify root → save ticket → reply
                                  ↓
lost reply → resolve by original key → read the same ticket
```

- Before any reservation, check current admission and expected epoch. At commit, recheck authority and bind to the same live engine. If a receiver cannot guarantee this through switchover it must not advertise the profile.
- Serialize competing submissions with a durable unique reservation. In a split-store adapter, persist the local event ID and the mapping needed to reconstruct the ticket before appending. After interruption, resolve against the original log, verify the root and reconstruct the same ticket. A reservation alone is not acceptance. Never create a fresh local ID to recover a lost acknowledgement.
- After a timeout, query first. An empty lookup is not proof that a concurrent write cannot finish. Resubmission is allowed only with the identical pinned key and intent under the same verified contract. An unavailable authority, unconfirmed commit or ambiguous external effect remains indeterminate. Reconciliation is an application responsibility.
- On epoch mismatch or a restored backup with uncertain continuity, stop automatic writes. A byte-for-byte database clone can preserve an epoch. Epoch alone cannot prove single ownership or continuity across machines. Require a trusted rebind and reconciliation before resuming. A known rollback must invalidate affected recovery paths.
- A duplicate never bypasses current visibility. A caller that loses access cannot use a previous ticket as a grant. A receiver that no longer supports new submissions should retain read/resolve for outstanding tickets where policy permits. If retention is finite, document the horizon and refuse expired keys instead of recycling them. For the first prototype, retain mappings for the lifetime of the log.
- A purely volatile receiver can exercise the local model within one process. It cannot advertise durable acceptance across restarts without durable backing for both the mapping and the accepted work. SQLite alone does not make external side effects exactly once.

### Stable semantic outcomes

| Condition | Receiver behavior | Sender behavior |
| --- | --- | --- |
| No common profile or unknown requirement | Refuse before reserving work | Stop and surface incompatibility |
| Identity or scope denied | Return a disclosure-safe refusal | Do not downgrade or try another identity |
| Different intent with the same ID | Conflict, no second task | Inspect original operation |
| Stale epoch | Reject the old binding | Rebind and reconcile explicitly |
| Uncertain result or interruption | Preserve reservation and any committed root | Resolve first, never infer failure from a timeout |
| Unknown outcome code | Preserve raw information for diagnostics without exposing it to peers | No automatic write or declaration of success |

These are semantic categories. Bindings may map them to existing ApiError codes where unambiguous. Preserve legacy status handling. Distinguish an unavailable adapter from an unsupported profile. Do not inspect human-facing text to select retry behavior.

## 5. Delivery plan and evidence

| Stage | Deliverable | Acceptance gate |
| --- | --- | --- |
| S6.0 | Freeze published 0.1.0 consumer source, lockfiles, serialized fixtures and expected outcomes. | Run each version in an independent Cargo workspace with a distinct target. Identify package checksum, enabled features and data provenance. Demonstrate that the harness detects an intentionally changed expected outcome. |
| S6.1 | Compare SDK, wire data and local history across versions. | Compile unchanged old consumers against the candidate. Test old and new readers on both data sets. Reject newer unsupported storage before mutation. Preserve epoch, sequence, receipts, grants, revocations and partially reserved tasks on supported upgrades. |
| S6.2 | Implement the smallest offer and task exchange in two independent synthetic hosts. | Exchange in both directions, one receiver with only an explicit exported route. A missing offer produces zero task writes. Verify logical results without an HTTP requirement or a production service. |
| S6.3 | Prove one real binding and recovery. | Two processes, separate homes, stores and credentials on loopback. Drop the response after commit, restart the receiver, rotate the credential, revoke a route, and replay concurrently. Exactly one admitted task root per key, no extra callback from a duplicate, no private fields in responses. |
| S6.4 | Publish a compatibility matrix and a reusable consumer test suite. | State versions, direction, supported role, binding, fixture revisions, outcome and limitations. Run an independent host implementation against the same suite. Keep unsupported combinations explicit. |

**Version matrix.** Start with frozen 0.1.0 and the candidate. Test each baseline against itself, each mixed direction, and the candidate against itself. For SDK compatibility compare source and dependency replacements. For process interoperability compare binaries. A 0.1.0 kernel behind a new adapter is a distinct case from an unchanged old application. No profile is present in a legacy application unless proven. A mixed test can pass by refusing unsupported work safely. Count it separately from successful exchange. Test a non-SINS mock peer that implements the profile to identify accidental coupling to Rust types.

**Data matrix.** Use copies of synthetic SQLite databases produced by each version and portable event fixtures. Test old write → new read → new write → restart, fresh creation, interrupted migration, a newer schema presented to an older reader, and backup rollback. Compare normalized public decisions and receipt identity. Preserve unknown data on supported round trips. For unknown authority-bearing fields, deny the affected operation or require a new profile. Do not silently discard a condition. A downgrade is supported only when explicitly tested. Do not assume the presence of a compatible SQLite header makes every registry namespace readable.

**Ablations.** The rows vary the successful two-host scenario. `verification/exchange/tests/ablations.rs` runs one test per row. See [S6 results](#s6-results) for what they establish.

| Change | Expected observation |
| --- | --- |
| Change only product version strings | Same agreed behavior |
| Keep the same kernel version, remove receiver support | Detect incompatibility before writing |
| Use a different kernel behind the same conforming adapter | Same normalized outcome |
| Use volatile storage, then lose a receipt | Receiver cannot recover after restart and offers only the session profile |
| Change epoch between discovery and commit | No root in the new log |
| Withdraw access between submission and read | No newly disclosed task data |
| Reuse a request ID with a different exported destination | Conflict and unchanged root count |
| Reuse a request ID with a changed body | Conflict and unchanged root count |
| Stop the remote process | No impact on unrelated local work |

### S6 results

| Stage | Status | Evidence |
| --- | --- | --- |
| S6.0, S6.1 | Done | `verification/compat`: published 0.1.0 to 0.9.1 and the candidate. See [Implementation matrix](#implementation-matrix). |
| S6.2 | Done | `verification/exchange/tests/stdio.rs`: both directions over host-owned pipes. |
| S6.3 | Done for the loopback binding | `verification/exchange/tests/loopback.rs`: two processes on 127.0.0.1 with separate homes, stores, local credentials and bearer tokens. In both directions the reply is lost after commit (exit 42), the receiver restarts on the same store with a rotated token and refuses the old one, and resolve recovers the ticket. 16 concurrent identical replays released by one barrier get the same ticket. After route revocation submit, resolve and read return only the bare `-32001` refusal. Each key has exactly one root, and a restart that serves duplicates appends no more events than an idle restart. |
| S6.4 | Done with one independent host | `verification/peer`: a Python standard-library receiver written from these documents without SINS code. `verification/exchange/HOST.md` defines the host contract. Point `SINS_EXCHANGE_HOST_CMD` at the peer to run the loopback gate and all nine ablations against it, including the cross-kernel comparison. Its README lists the points where the documents allow more than one reading. |

The memory test replaces both the mapping and the task store and changes the epoch. It demonstrates session loss without isolating the effect of losing just the mapping.

Each of the nine ablation rows passes on the SINS host and on the independent peer. Broken copies of the peer, each with one defect added, each failed at least one test.

Limits:

- "No extra callback from a duplicate" is inferred from event counts. No executor is installed, so no callback is observed directly.
- The product-version row is weak. Neither host lets the string reach negotiation, so the row only shows that the offer is unchanged.
- The private-name check searches for the SINS host's internal names. It says little about another host's private data.
- Covered failure modes are process exit (code 42), SIGKILL and stdin EOF. Power loss, SIGTERM, Linux, Windows and the minimum Rust toolchain were not tested for these suites.
- The loopback host never refreshes its chair's presence. It is a test fixture for short runs, not a service.

### Pre-S6 baseline

On macOS, an independent consumer using the crates.io archive of `sins = "=0.1.0"` passed 12 tests across `recover_task`, `task_execution`, `autonomous_delegation`, `delegation_limits`, `seats` and `identity`. These cover local recovery, scope, ownership, revocation, delegation and execution. They do not establish any cross-version or two-product result. The archive checksum was `4575bb819f1d3f85b36728c8a505f5764f2d2c684d4a0819fce10d78961aa0db`.

### Scope of the prototype

- Keep the first implementation and its test fixtures in independent verification consumers. Move only demonstrated reusable types and invariants into SINS. Add no new crate, generic capability registry, always-on service or storage migration for discovery at this stage.
- Start with an explicit bilateral route and a small loopback binding. Use the existing Senate adapter where it can preserve the contract. An A2A client that lets a remote agent sit in Senate proves one direction only. An A2A service endpoint needs its own receiver tests and mapping.
- Keep rustc feature names, product versions, HTTP route versions and SQLite schema versions out of profile selection. Do not add a required field to a public Rust struct just to advertise an offer.
- S7 owns establishing and governing trust between independent organizations, including multiple memberships, treaty lifecycle and selective withdrawal. S6 assumes a configured connection and must already respect removal of its local access. S8 owns application delivery criteria and external effects.

## Implementation matrix

Run `python3 verification/compat/run.py` and the stdio tests described in
`verification/exchange` from the source checkout. Each version uses an
independent Cargo target. The local SDK matrix covers all 225 combinations
of writer and next reader across published 0.1.0 to 0.9.1 and
the candidate. The original writer reopens the log after the second
process mutates it.

Each combination exercises task identity, cursor advancement, private
scope, receipts, budget and withdrawal, plus controls for altered
references and an unsupported schema. This is a tested
subset of the local storage contract. It does not certify arbitrary
downgrades or every future wire change.

| Sender | Receiver | Expected result |
| --- | --- | --- |
| Profile-aware host | Unmodified 0.1.0 Me | No offer and no profiled write |
| Profile-aware host | Candidate with RPC off | No dispatcher unless the host implements its own |
| Profile-aware host | Candidate with RPC and memory | Explicit session profile only |
| Profile-aware host | Candidate with RPC and persistent SQLite | Durable profile with queryable receipts |
| Unmodified 0.1.0 application | Candidate | Legacy operations only through an independently supported legacy binding |

The stdio test uses separate databases for both directions. In CI it runs
once per published SDK as the intervening local reader and writer. It
exercises abrupt exit before a reply, a reply written via the older SDK, new
credentials on restart, scope checks, request conflicts and single-root
replay. There is no automatic network enrollment. The stdio test uses direct RPC routes. See [Federation](federation.md)
for the separate opt-in treaty flow and its verification limits.

### Appointed chairs and secretaries

The execution mode `appointed` and the `by` and `basis` fields of a chair
event are new after 0.5.0, and so are `meta.secretary_appointment`,
`meta.handoff` and `meta.handoff_accepted`. No SQLite migration is needed.
Chair events written by any earlier release still name the chair, but appoint
nobody.

- Releases before 0.6.0 open such a log, keep every event as written and give no
  permit for work a chair assigned under its appointment or accepted from a
  secretary.
- Their typed task view (`ThreadsPage`) cannot decode work a chair assigned. Raw
  events decode. Upgrade every client before switching appointed authority on.
  SINS does not see client versions, so the host has to turn older ones away.
  `Me::appointed_authority` says whether the switch is on.
- To them a request a secretary handed over is an ordinary one that waits for
  approval, and one from another committee is a discussion without a permit.
- A standing mandate authorizes requests again on an earlier release, and here
  while appointed authority is off. Dissolve it first if it should not.
- They do not protect an appointed chair. Naming another chair there ends the
  appointment for good. Otherwise it is in force again after the upgrade, and so
  is a secretary's.
- Before going back to an earlier release, switch appointed authority off and
  let work under it finish or stop. The earlier release does not know the
  work was authorized. Remove secretaries too if they should not be in office
  after the next upgrade.

This version keeps an execution mode or basis it does not know as written, and
treats it as no authorization. `verification/appointment` runs each published
release against a log written by this version, and this version against a log
written by each release since 0.6.0.

### The command chain

`waiting_on` in a `status` is new in 0.10.0, and so are the registry keys
`command-chain` and `in-person-actions`. Earlier releases ignore them. To them a
thread that waits for an office is suspended without saying on whom, so they count
it as waiting on a person. They take the answer to such a question for the answer
to the task. A token is enough there to approve any action. No migration is needed.

`in_person` in an event's metadata says that the host knew the person themselves
to decide it. Earlier releases ignore it and do not write it. What they let through
has no such word here: approve an action on the list again if it did not start yet.

With the switch on, an event can have `redirected`: whom its sender named before
the server put it to somebody else. What answers a question to an office has it as well,
also with the switch off, if its author did not name whoever asked. Earlier releases
ignore that too, and show the event as it is stored.

`for_office` says that an event in a thread is the word of the Speaker's office,
although the Speaker or the person who runs it wrote it under their own name. The
server writes it with the switch on, and without it on what ends a question to an
office. It does not judge older events by who is the Speaker now. Earlier releases
ignore it, so a message to the Speaker stays on their docket until the office
writes there as `speaker`.

With the switch on, a log can also hold these. Earlier releases start no work on
either:

- `{"speaker": {…}}` as the mode of an `execution_auth`: work that the Speaker
  gave an agent.
- `{"kind": "chain"}` as the basis of a `handoff`: a request for the chair to take
  on.

They cannot read these values, so to them both are requests like any other. When
their server starts, it asks the person who runs the addressed agent about each
that nobody has written to yet. Those threads still wait on that person when you
return to this release.

An older client of this server cannot read them either: 0.9 gets an error for the
whole of `ReadHandoffs` once one request has the new basis. Update every client
before you switch the chain on.

The watchdog writes two more notes with the switch on. One is about `chair` in the
thread that waits, the other opens a thread on `office` and names no root (`0`).
Earlier releases show them like its other notes.

Before you go back to an earlier release, switch the chain off, and let what waits
be finished or closed.

### Standing-order runs

Since 0.7.0, an order's entry in the registry (`order-state:<committee>:<name>`)
can hold `staged`: a dispatch or a completion note that the server decided and
has not yet confirmed in the log. The field is there only between two writes, or
after a stop or a failing log cut a change off. The server finishes such a
change when it starts. No SQLite migration is needed, the log format is
unchanged, and an entry with nothing staged is what 0.6.2 stores.

- Releases up to 0.6.2 read an entry with `staged` and ignore the field. To
  them the order is as it was before the change: a staged run was not
  dispatched, so they may dispatch one of their own, and a staged completion
  note is never written, so the run it belongs to is not in flight and gets no
  end in the log. Their first write of the entry removes the field.
- After that write, a later upgrade replays nothing. If the earlier release
  only read the entry, this version finds the field as it was and finishes the
  change.
- Before going back to an earlier release, start this version once with a log
  that can be written, and stop it. It then leaves nothing staged.
- Runs that an earlier release dispatched twice, or left in flight after their
  completion note was written, stay as they are.

After 0.7.1 the entry can hold two more times, both for a clock that was wrong:
`seen_at` in `active`, the earliest look at a run whose start is still to
come, and `counted`, the next tick as it was before a clock that had been ahead
was corrected. Both are left out when empty. Releases up to 0.7.1 ignore them and
remove them with their next write of the entry. Then a run dispatched by a clock
that was ahead ends six hours after the start it was given, and a next tick that
was corrected by a clock that was itself behind is not taken back.

The ID of a scheduled run now follows from its order and its tick. Releases up to
0.7.1 draw a new one, and read these like any other. When this version finds the
run of a due tick in the log, it does not dispatch it again. It does not
recognize a run that an earlier release dispatched for that tick.

`verification/compat/order_runs.sh` lets a published release and this version
take turns on one SQLite file. With 0.6.2, the default: a run that 0.6.2
dispatched is completed here, 0.6.2 starts a run over a staged entry and removes
the field, and a staged entry that 0.6.2 only read is finished here and its run
completed by 0.6.2. With 0.7.0, each version dispatches the run that the other
left staged, and the other completes it.

### Closing records

Since 0.7.0, the registry entry of a conference (`conference:<id>`) can hold
`refused`, and that of a joint mandate (`joint:<name>`) can hold `summary`,
`owed` and `unrecorded`. They say which records of an adjournment or a
dissolution a committee's log does not hold. `refused`, `owed` and `unrecorded`
are left out when empty, and `summary` is kept once a person gave an outcome.
No SQLite migration is needed and the log format is unchanged: the records are
the same events under the same IDs.

Upgrade:

- A conference that an earlier release left adjourned with records still
  listed in `publications`, or in session with every seat approved, is finished
  at the first start, with nobody calling. A record that a committee refuses is
  set aside in `refused` and shown as `unrecorded`.
- A mandate that an earlier release dissolved is left as it is. Its entry has
  neither the outcome nor the committees a note is owed to, so a note that was
  not written then is not written now, also when `dissolve` is repeated.

Downgrade:

- 0.7.0 knows these fields and finishes what is owed at its start.
- Releases up to 0.6.2 read the entries and ignore the new fields. Their
  answers do not show `owed` or `unrecorded`.
- A conference that owes records is finished by 0.6.2 as it always was: when
  somebody repeats `adjourn`, `signoff`, `rsvp` or `start`. Nothing happens
  without such a call. That write of the entry removes `refused`.
- A conference with nothing owed and a record set aside is not stored again by
  0.6.2, which answers a repeated `adjourn` with 409. The record is still
  listed after a later upgrade.
- 0.6.2 never writes a note that a mandate owes. If it only reads the entry,
  this version writes the note at its next start. A repeated `dissolve` on
  0.6.2 stores the entry without the new fields: the note is then lost, and
  the outcome with it.
- Before going back to an earlier release, start this version once with logs
  that can be written, and stop it. It then leaves nothing owed. Records that
  a committee refused stay refused.

`verification/compat/closings.sh` lets a published release, 0.6.2 or the one
named, and this version take turns on one SQLite file for each of these cases.

### Other registry entries

After 0.7.1 the registry can also hold the following. No SQLite migration is
needed.

- `alias-release:<committee>:<event>`: an unseat that has yet to release the
  agent's aliases on that committee. It is there only while the call runs, or
  after it was cut off, and this version finishes it when it starts. Releases up
  to 0.7.1 ignore it. There the alias stays taken until somebody repeats the
  unseat or this version starts again.
- `counted` in the status of a configured schedule (`trigger:schedule:<name>`):
  the same as for a [standing order](#standing-order-runs). Releases up to 0.7.1
  ignore it and remove it with their next write of the status. From 0.10.0 on
  there are no configured schedules or webhooks. Their entries (`trigger:`) stay
  as they are, and an earlier release goes on from them.
- `host:<name>:<key>`: checkpoints that a host keeps with
  `Admin::save_checkpoint`. Releases up to 0.7.1 leave them as they are, but
  refuse to read or write them.

### Origins from a child Senate

`meta.origin` names who wrote the message that was sent on. If that was the
office of a child Senate, versions up to 0.8.0 stored a name that they could not
read, and took the message for one without an origin:

```json
{"locator": "/acme::plans::north::ledger::speaker", "thread": 3}
```

Later versions read it, and store the office in a field of its own:

```json
{"locator": "/acme::plans::speaker", "thread": 3, "child": "north::ledger::speaker"}
```

- Versions up to 0.8.0 ignore `child`. They take the question for one that the
  Speaker's office asked in that thread, and address the answer to that office.
- A request with one form is a retry of the same request with the other, so a
  retry can come after an upgrade. An older version that gets a retry of a
  message stored by a later one refuses it with 409.
- Every other origin is stored as before.

### Older authorizations

Versions before 0.6.0 let work start on a budget for child requests that came
with a person's approval, on the approval of an execution proxy and, since 0.4.0,
on a personal secretary grant. From 0.10.0 on nothing starts on them. Their
stamps `delegated`, `secretary_proxy` and `personal_secretary` still count as
authorized, so every thread keeps its state.

Until appointed authority is turned on, the log can go back to 0.5.0. Once it has
been on, see [appointed chairs and secretaries](#appointed-chairs-and-secretaries).
An earlier version goes on from what it finds:

- What has not run out works there again. This version has no call that revokes
  it. Before the update, use the earlier version to revoke what should not
  return: a personal grant with `revoke_grant`, a budget with
  `ThreadOperation::RevokeDelegation`, and a proxy with an empty
  `execution_proxies` list.
- What ends here stays ended there. Another chair ends the budgets of the former
  one and the personal grants that were bound to its term. Dismissing a session
  removes its personal grants, and a change of somebody's secretaries removes the
  proxies among them.
- One thing is not recorded here: a budget also ended when its person was removed
  from the Senate. If that person is added again before the log goes back, the
  budget works there again until it runs out.

### Batch plans

A batch plan (`meta.batch_plan`) was a person's approval of a list of runs in
advance. From 0.10.0 on it releases nothing, and nobody can write or revoke one,
or report on a run with `meta.batch_receipt`. A run that one released keeps its
state and its verdict, with the rule `batch_plan`.

The plans stay in the log, each with an end. An earlier version that opens the log
again goes on from one that is not over, so use it before the update to revoke what
should not return.

### Seat grants

Until 0.9 a person could let somebody else, and also that person's agents, send
requests to one of their agents (`meta.seat_grant`). From 0.10.0 on such a grant
releases nothing, and nobody can write or revoke one. A request that one released
keeps its state and its verdict, with the rule `seat_grant`. A request that an
earlier version stored without a verdict waits for the person who owns the agent.

The grants stay in the log, and some have no end. An earlier version that opens
the log again goes on from them, so use it before the update to revoke what
should not return. Requests that waited here for a person go on waiting there.
