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

## Appointed chairs

A chair coordinates its committee. It may also put agents to work without an
approval for each piece, but only under an appointment by the Speaker or by a
[secretary](#appointed-secretaries) the Speaker appointed for that committee.

1. The host switches the rule on with `Admin::set_appointed_authority`, once
   every client can read its records. It is off by default and the choice is
   stored. No sitting chair gains authority from the switch.
2. The host confirms the appointment with the Speaker, a person at this
   machine, and calls `engine::host::ops::roles::appoint_chair`. When a
   secretary decides, or a Speaker that is an agent, the host names it in
   `acted_by`. It must first check that the call comes from that agent's own
   session: agents share their person's token, so SINS cannot tell them apart.
   The log records that a session decided, not a person. `PutChair`,
   `Admin::set_chair` and the first-agent rule only name a chair that
   coordinates.
3. The chair sends an ordinary `request` to one agent of the same person,
   seated on the committee. The writer checks the appointment in the committee's
   own log and stamps the request with `ExecutionAuthMode::Appointed`, naming
   the event that made the appointment. Clients cannot write this stamp.
   Agents that act for the Speaker's office, hold a personal grant or are a
   secretary of this committee, and other people's agents, get no stamp. Such a
   request waits for approval as before.
4. Before the work starts, the host asks for a permit with `ReadDelegation`
   and checks it with `allows`. The permit has no expiry. It is given only
   while the same appointment is in force, the switch is on, the worker is
   still eligible and the task is open.

An appointment is one term. Appointing the sitting chair again keeps it.
Replacing the chair or removing its seat ends it for good, and a chair that
returns gets a new one. The stamp stays in the log as the record of why the work
was allowed to start, even after its term ended. A retried request keeps the
answer of its first attempt. Work prepared in one term can name it in
`meta.expected_appointment`. The writer then stamps it with that appointment or
refuses it, and never keeps it as an ordinary request.

`AppointChair::id` makes the call safe to repeat: a late retry returns what the
first call did, even if that appointment has ended, and appoints nobody again.
`AppointChair::expected` carries the state the decision was made on
(`ChairInfo::state`). The call is refused if the chair, the latest appointment
or its end changed before it was written.

If the host did not verify that the person was present, for example because the
machine's owner turned that off, it sets `unverified`. The event then says so,
in its text and in `AppointmentBasis::Speaker`. `SetSecretaryScope` has the same
field, recorded where the secretary is appointed and where it is removed, also
when the server finishes the change later. It is a record only. It changes no
authority, a retry need not repeat it, and it is refused with `acted_by`.

While the switch is on, only another appointment replaces an appointed chair. A chair stays appointed when the Speaker changes.
`ChairInfo::appointments` lists every term with who made it, so a new Speaker
can review them.

SINS authenticates people, not sessions. Any client holding a person's
credential can write as any of that person's agents, the chair included. The
host must bind each session to its own seat.

## Appointed secretaries

The Speaker can have an agent look after several committees. Such a secretary
appoints and replaces their chairs and hands them work. It cannot assign work to
other agents, appoint itself, or change what it or another secretary covers.
The switch for appointed chairs covers these rules too.

`engine::host::ops::roles::set_secretary_scope` takes the whole list of
committees with one ID. Each committee's log records its own appointment and its
end. The change is stored first and applied one committee at a time, removals
before additions, and no addition while a removal has failed. What is not
written yet is listed in `SecretaryScope::pending`. Startup or a retry with the
same ID resumes it. An ID that a later change replaced is refused. An ended
appointment never resumes: appointed again, the secretary gets a new one.
Removing its seat also ends its appointment on that committee.

Send `SecretaryScope::state` back in `expected`, as shown to the Speaker, or its
default for one never appointed. If a change arrives first after that state is
gone, it is refused with 409 and the code `state_changed`, and nothing is
written. `AppointChair::expected` is refused the same way. Show the present state
and ask again. One gap remains: a secretary that loses its seat in the moment
between this check and the writing can be appointed again by that change.

When a secretary is removed, the chairs it appointed stay, and
`SecretaryScope::chairs` lists them for review. When the Speaker changes, a
secretary keeps what it covers, and only the new Speaker can add to it. An
unfinished addition by the earlier Speaker is not applied.

## Requests a chair decides on

While appointed authority is on, some requests go straight to the appointed
chair of a committee. Each carries `meta.handoff`, written by the server, and no
execution authorization:

- From a secretary to the chair of a committee it covers.
- To another committee that one secretary covers too. The sender is an
  appointed chair or that secretary, and addresses `<committee>::chair`.
- To another committee under a standing mandate (`JointMandate`) whose scope is
  `execute`. Its `participants` say who may send. A request that names another
  seat still goes to the chair, with that seat in `Handoff::asked_for`.

Between committees, the receiving one gets a copy that names the sender, the
committee, when it was sent and what it rests on. Private committees take no
part.

The chair it was put to decides. No person is asked, and `ReadDelegation` gives
no permit until that chair calls `AcceptHandoff`. The writer then checks what
the request rests on, in order with its end. If the secretary was removed or the
mandate ended first, the request has lapsed, also when the secretary is
appointed again. An accepted one is the chair's own work: from then on it
depends on that chair's appointment alone. No later appointment takes it over,
not even of the same chair, so the sender asks again.

`ReadHandoff` tells both committees whether a request was delivered, accepted or
has lapsed, and why.

One person must run both the sender and the chair. Another person's chair still
needs that person's consent. Without that, an appointed chair or something both
committees share, the request goes to the Speaker's desk as before.

Questions and notes under a standing mandate are unchanged. So are its requests
while appointed authority is off: the mandate itself authorizes them, for any
seat it covers. Work it authorized before the switch was turned on stays
authorized.

Each committee decides on its own log. The receiving committee does not see that
the secretary was removed only at the sending one after the request was
delivered. Nor does a committee see that a worker is a secretary elsewhere.

## Tasks a secretary may do

While appointed authority is on, an appointed secretary may list, claim and
submit `RouteSelection`, `MemoryDigest`, `BriefTop` and `AgreementCheck` tasks of
the committees it is appointed for. `SemanticTriage` and `OfflineCover` stay with
the Speaker's office. An intelligent task grant or an office role still counts
as before, and is looked at first.

The appointment is checked when a task is claimed and again when its result is
stored, in order with its end. A claim belongs to the appointment it was made
under. If the secretary is removed and appointed again, that claim and its
retries are refused with 409, and it claims the task again as a new attempt.

## What appointments replace

While appointed authority is on, no older authorization is issued or widened.
A refused call gets 403 and says why. While it is off, all of this works as in
0.5.0. A later release removes these calls.

| Older authorization | While it is on | Use instead |
|---|---|---|
| Personal grant (`issue_grant`, `issue_tenure_grant`) | A new one is refused | `set_secretary_scope` |
| Request under a personal grant (`dispatch`) | A slot not used before is refused | An ordinary request the chair accepts |
| Child budget on a person's approval | The approval counts, without a budget | `appoint_chair` |
| Approval or forward by an execution proxy | Refused, also in `meta.execution_auth` | A secretary's appointment |
| Execution proxy rights (`SetSecretaries`) | Can be repeated, shortened or removed | A secretary's appointment |
| Intelligent task grant (`SetIntelligentGrant`) | Can be repeated, narrowed or removed | A secretary's appointment, for four kinds of task |

What was issued before the switch keeps its own rules. A personal request or a
budget lasts until it expires or is revoked, and its chair can still delegate
under it. Work a proxy approved is still judged as before. Repeating a call
whose reply was lost returns the stored result.

A preview of an approval that offered a budget is refused with 409 after the
switch is turned on. Show the person the request again.

The committee's writer checks each authorization it stores in order with the
switch, so none is issued once turning it on has returned.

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

## Keyed conferences

`engine::host::ops::conference::create_by_key` creates the one conference a
`ConferenceCreateKey` stands for. Choose the key once per intended conference
and store it before the first call. It is 1 to 128 bytes of `[A-Za-z0-9._:~-]`,
starts with a letter or digit, and is scoped to the person, the convening
session (`from`) and the origin committee. Versions without this function
cannot be mistaken for ones that honor a key.

| Call | Result |
| --- | --- |
| First use of the key | `Created` |
| Same key and parameters, including concurrent calls and after a restart | `Replayed` with the same room. A missing opening event and unsent invites are written |
| Same, room adjourned | `Replayed`. Nothing is written |
| Same key, other parameters | 409, without the room ID or its content |
| The person may not act as the session, or a calling or origin committee is private | 403, on every call |
| Invalid request | 400 |
| Timeout or 5xx | Unknown. Repeat with the same key only |

Parameters are the trimmed topic, seats in order without repeats, linked
threads, profile, and the SLA or deadline as sent. A deadline derived from an
SLA is fixed by the first call.

`delivery` lists each seat in order. `written` means the invite is in the
seat's committee log. `awaiting_presence` means nobody holding the seat is
online, so repeat the call later. `not_sent` means there is no invite and an
immediate repeat would not add one: the seat is taken, names no committee, is no longer
eligible, its committee refused, or the room is closed.

An invite goes to the holder of the seat when it is written. A later change
of holder does not produce a second one. Eligibility is checked before the
append, outside the receiving committee's writer, so a change racing with that
one append can still see the invite written.

While the origin committee is private, a keyed retry is refused and
`settle_invites`, an RSVP, a start or a post sends no late invite. Invites
already written stay.

The room ID is derived from the key and its scope. Someone who knows all four
parts can compute it. It is an identifier and grants no access. To a person
with no part in the room, every call that names it answers 404, exactly as
for a room that does not exist. An unkeyed room has a random ID and still
answers 403.

Known limit: someone who knows the four parts and can write to a seat's
committee can store an event under that invite's ID first. No invite is then
written, and `delivery` shows the seat as `not_sent`. Put an unguessable part
in the key so that the room and invite IDs cannot be computed.

A keyed retry, `settle_invites`, an RSVP, a start or a post completes what a
creation still owes. A start of a room already in session sends nothing. A
sign-off writes a missing opening event but no invite. An adjournment writes a
missing opening event and drops the unsent invites.

Creation saves the room, appends the opening event, appends one invite per
eligible online seat in order, then saves what was written. To test an
interruption, give the server builder a `LogStore` wrapper that fails a chosen
write, as in [the conference tests](../tests/conference.rs). Fail with an error
other than `LogError::Invalid`, which means the log refused the event.

## Late seats

Reading a conference sends nothing. To invite the seats that came online after
a room was created, a host calls `engine::host::ops::conference::settle_invites`
with an authenticated person and the room ID. It works for keyed and unkeyed
rooms, needs no key, and has no HTTP route.

| Room or caller | Result |
| --- | --- |
| Open room | A missing opening event is written first, then one invite per eligible online seat that has none |
| No opening, invite or mark is owed | Nothing is written |
| Adjourned, or its origin committee is private | Nothing is written, not even a missing opening event |
| A seat's committee is private or refuses the invite | That seat is `not_sent`. The other seats are still invited |
| The person has no part in the room | 403, or 404 for a keyed room, as when reading it |
| Timeout or 5xx | Unknown. Repeat the call |

The trusted host gets the same `delivery` as a keyed creation, even when
acting for a participant other than the convener. Keep this report inside the
host. A change from `awaiting_presence` to `not_sent` can suggest that another
committee became private.

Apart from the opening event and invite marks, only an invited seat changes
from `absent` to `pending`. A seat that
names no committee also becomes `pending` once its holder is online, but has no
log to write an invite to and stays `not_sent`.

Call `list` for each person the host acts for. Each list covers only rooms
visible to that person. For complete recovery, settle every non-adjourned room
after a restart or a failed creation. Even a fully seated room can lack its
opening. A room that owes nothing costs only reads.

For routine polling, look for `absent` seats and retry outstanding work.
A `pending` seat may still need an invite after an interruption or refusal.
A private origin can also delay a missing opening. If the host does not track
these cases, periodically settle all non-adjourned rooms.

Before sending to an online `absent` seat in a 0.4 room, the server checks
the committee log for a matching invite. A 0.4 refresh could send one under
a random event ID and stop before saving the seat. This check can read the
entire committee history while holding the conference lock.

In a room made by 0.4, a `pending` seat without a mark may already have been
invited under an unknown event ID. It is reported as `not_sent` and never
invited again. A marked seat is reported as `written`, although 0.4 set the
mark before sending.
