# S8.6 / v0.4.1 Adversarial API-Minimization Review (R3)

Subject: SINS `v0.4.1` candidate (`2df6db9`) compared against `v0.4.0` (`a823f36`).
Scope: `engine::host::ops::secretary_work::{list_grants, issue_tenure_grant}`, exact listing and tenure-issue boundary semantics, and documentation fidelity across `docs/architecture.md`, `docs/compatibility.md`, and `CHANGELOG.md`.
Product source changed: none. Probe suite: [tests/api_min.rs](../../tests/api_min.rs).

Status on `release/0.4.1-candidate`: the documentation findings on `CHANGELOG.md` (listing wording, writer rebuild scope, registry guard scope) and the missing `issue_tenure_grant` in `docs/architecture.md` were corrected in `99999a1`. The cancellation wording was already conservative and is unchanged. The internal rustdoc on `personal::list` was left as is to keep `src/` frozen for this candidate.

## Verdicts

| Public host API | Verdict | Signature & type footprint | Summary |
| --- | --- | --- | --- |
| `secretary_work::list_grants` | **Keep** | `async fn(&Context, &Person) -> Result<Vec<SecretaryGrant>, ApiFailure>` (0 new public types) | Cannot be met by team reads, `Admin` checkpoints, `ReadDelegation`, event history, raw `LogStore` reads, or host receipts without losing linearizability under `personal_gate` or creating a second state system. Shrinking to by-ID fails lost-receipt recovery and takes more arguments; pagination adds types and breaks single-instant snapshot consistency without saving blob I/O. |
| `secretary_work::issue_tenure_grant` | **Keep** | `async fn(&Context, &Person, SecretaryGrant) -> Result<(), ApiFailure>` (0 new public types) | Cannot be merged into `SecretaryGrant` or `issue_grant` without breaking `0.4.0` Rust source compatibility or poisoning `0.4.0` `Vec<SecretaryGrant>` deserialization (`#[serde(deny_unknown_fields)]`). Cannot be replaced by preconditions, public Chair reads (`ChairInfo` / `ChairFold`), or host-side revoke-before-change without TOCTOU races across `A -> B -> A`, uninterceptable chair-change paths, or cross-principal `403` blocks. |

---

## 1. Adversarial Evaluation of `secretary_work::list_grants`

### 1.1 Can existing mechanisms replace `list_grants`?

| Candidate mechanism | Concrete code reference | Probe / failure mode |
| --- | --- | --- |
| Existing team or secretary reads (`SecretaryWorkOp::Members`, `ListSecretaries` / `ops::roles::secretaries`) | `src/engine/hub/secretary_work.rs:279`, `src/engine/ops/roles.rs:107`, `src/engine/registry.rs:166,229` | `SecretaryWorkOp::Members` reads `secretary-team:<person>` and returns only `Vec<SenatorName>` (identical before issuance, after issuance, and after `revoke_grant`). `ListSecretaries` reads `secretaries:<senator>` (office/proxy secretaries), an unrelated registry namespace that stays empty for personal grants. Proven in `existing_reads_cannot_replace_list_grants`. |
| Generic registry reads or `Admin` checkpoints (`Admin::checkpoints`, `Admin::checkpoint`, raw `LogStore`) | `src/engine/admin.rs:737-768`, `src/engine/observation.rs:60-216`, `src/engine/seats.rs:25`, `src/engine/ops.rs:51` | `Client`, `Observer`/`Reader`, and `Procedure` expose no registry reads. `Admin::checkpoints` / `Admin::checkpoint` enforce `Admin::state_key`, permitting only five service prefixes (`speaker:direct-approval:v1:`, `presence-card:`, `uplink:`, `gateway:bind:v1:`, `gateway:pending-bind:v1:`) and rejecting `personal-grants:`, `personal-id:`, and `secretary-team:`. `Admin::fixture_registry` (`src/engine/admin/fixtures.rs:12`) is `#[cfg(feature = "fixture")]` test-only. Even if the embedding binary retains a clone of `Arc<dyn LogStore>` passed to `Server::builder`, `Seats::personal_gate` is `pub(crate)`: a raw `store.registry_value("personal-grants:...")` bypasses `personal_gate`, observing stale pre-revocation grants while a dropped caller's spawned revocation task is still writing, couples the host to private registry keys, and bypasses `local(ctx, person)` + `person.check(ctx)`. Proven in `existing_reads_cannot_replace_list_grants`. |
| `ReadDelegation(committee, seq)` | `src/engine/procedure/tasks.rs:28`, `src/engine/actors/committee.rs:558-629`, `src/engine/delegation.rs:148-167` | Requires the `(CommitteeId, Seq)` of an already-committed event, so zero-use grants cannot be queried at all. Even for a used grant, `ReadDelegation` checks one root/child thread rather than the grant registration: archiving or suspending root 0 (`StatusState::Archived`) causes `ReadDelegation(committee, root0.seq)` to return `None` while slots `1..max_requests` of the grant remain live and usable (`existing_reads_cannot_replace_list_grants`). Conversely, during a temporary Chair change `A -> B` on a default grant, `ReadDelegation` returns `None` while the grant remains registered; and on a tenure-ended strict grant, `ReadDelegation` returns `None` while unexpired terms still keep the session `personal::privileged`. |
| Committee event history (`ReadEvents`, `Admin::read`) | `src/engine/personal.rs:198-270`, `src/engine/hub/personal_api.rs:170-201` | `issue_grant`, `issue_tenure_grant`, `revoke_grant`, and `put_session(..., appointed: false)` write zero committee events. Zero-use grants, revocations, and dismissals leave no trace in any committee log (`tests/personal_query.rs:208`). Even committed personal roots carry only that root's clamped `DelegationBudget` (`min(g.max_children, policy.max_children)` and `min(g.expires_at, now + ttl)`), omitting `g.max_requests` and post-commit revocation state. |
| Host-held receipts alone | `src/engine/hub/personal_api.rs:57-66,96-99,117-123`, `docs/architecture.md:158-177` | Without a read path into SINS's `personal-grants:*`, a host receipt table becomes an authoritative second state system that diverges whenever an issue, revocation, or dismissal returns an uncertain outcome (`500`/`503`, caller timeout, crash, or SQLite WAL `synchronous=NORMAL` power-loss rollback) or when another local CLI invocation revokes/dismisses a grant. Every other `secretary_work` call mutates state (`issue_*` writes or errors, `revoke_grant` retires a live grant, `dispatch` consumes a slot and appends a task). |

### 1.2 Could `list_grants` be shrunk to a by-ID check, and does it need pagination?

- **By-ID (`get_grant(ctx, person, &id)`) vs `list_grants(ctx, person)`**:
  - In storage cost, `personal::load` (`src/engine/personal.rs:140-153`) reads 3 keys (`personal-id:<id>`, `personal-grants:<worker>`, `secretary-team:<person>`), whereas `personal::list` (`src/engine/personal.rs:165-180`) reads `1 + T` keys (`secretary-team:<person>` plus `personal-grants:<worker>` for each of `T` appointed sessions).
  - In API surface and fault recovery, a by-ID function is *larger* (3 arguments vs 2, same `SecretaryGrant` type) and **cannot recover lost host receipts or enumerate unknown IDs**. Because `revoke_grant` requires `&EventId` (`src/engine/hub/personal_api.rs:113`), any unexpired grant whose ID was lost by the host would become an unrevokable "dark grant" that keeps `personal::privileged` true on the Secretary session (`src/engine/personal.rs:155-160`), blocking ordinary worker delegation until the user dismisses the entire session. `list_grants` handles both lost-receipt discovery and known-ID reconciliation (`list.iter().find(|g| g.id == id)`).
- **Pagination**:
  - **Not needed, and counterproductive here.** All grants for a session live in a single registry JSON blob `personal-grants:<worker>` (`Vec<SecretaryGrant>`), which SINS already reads and deserializes in full on every `issue`, `revoke`, `dismiss`, `dispatch`, `ReadDelegation`, and child allocation (`src/engine/personal.rs:92-116`), pruning expired entries on writes (`src/engine/personal.rs:221,247,265`).
  - Adding cursor/limit pagination would introduce new public request/response types, save zero SQLite blob reads, and break the single-instant snapshot invariant (`let now = Utc::now()` under one `personal_gate.read()` acquisition at `src/engine/hub/personal_api.rs:139` and `src/engine/personal.rs:172`).
  - *Note*: Neither `set_secretary_session` nor `personal::issue` enforces a hard numeric cap on team size or concurrent unexpired grants per session, relying on `local(ctx, person)` (trusted local human confirmation). Under realistic human-confirmed personal grants (`T` ~ 1–5 sessions), `1 + T` point lookups need no pagination.

---

## 2. Adversarial Evaluation of `secretary_work::issue_tenure_grant`

### 2.1 Merging into `issue_grant` or `SecretaryGrant`

1. **Field or flag on `SecretaryGrant` (`src/desk/secretary_work.rs:34-46`)**:
   - **Source compatibility break**: `SecretaryGrant` has 8 public fields, no constructor, and no `#[non_exhaustive]`. Adding any field breaks struct literals in unchanged `0.4.0` consumers (`verification/personal/src/lib.rs`, `verification/tenure/v040.rs:124`), disqualifying a `0.4.1` patch release.
   - **Wire and downgrade poisoning (`#[serde(deny_unknown_fields)]`)**: `SecretaryGrant` carries `#[serde(deny_unknown_fields)]` (`src/desk/secretary_work.rs:35`) and is serialized into the per-session array `personal-grants:<session>`. Any new serialized field on even one tenure-bound entry causes `0.4.0` to fail deserializing `Vec<SecretaryGrant>` for the whole session — breaking all sibling default `0.4.0` grants on that session and even breaking `0.4.0` session dismissal (`personal::dismiss` reads `grants()` first at `a823f36:src/engine/personal.rs:152`). Storing `Tenure` exclusively in `personal-id:<id>` (`Reservation::Bound`, `src/engine/personal.rs:29-41`) isolates `0.4.0` failures to that specific bound `EventId` while preserving sibling default grants and `put_session(appointed: false)` recovery (`secretary_grant_deny_unknown_fields_blocks_inline_flag_merge`).
   - **`#[serde(skip)]` hazard**: An unserialized flag on `SecretaryGrant` would silently reset to `false` whenever a host persists and reloads `SecretaryGrant` JSON receipts, violating *"A missing capability must never expand a grant"* (`docs/architecture.md:50`).
2. **Extra parameter on `issue_grant` or an options wrapper**:
   - Adding a parameter to `issue_grant(ctx, person, grant)` breaks existing `0.4.0` Rust call sites (`E0061`).
   - An options variant (`issue_grant_with(ctx, person, grant, mode)`) adds one function *plus* a new public option/enum type, whereas `issue_tenure_grant(ctx, person, grant)` adds one function and zero public types while making the stricter `ChairSource::Set` requirement, writer serialization, and `0.4.0` downgrade boundary explicit.
   - Making `issue_grant` itself tenure-bound by default would break `0.4.0` `A -> B -> A` slot reuse (`docs/architecture.md:107-108`), reject `ChairSource::FirstAgent` committees, and break `0.4.0` storage rollback for default grants.

### 2.2 Precondition (`expected_tenure`) and reusing existing tenure markers (`ChairView.since`, `ChairFold`, `ChairInfo`)

- **Inspection of existing markers**:
  - `ChairInfo` (`src/api.rs:195-201`, returned by `GetChair`, `PutChair`, `Admin::set_chair`, and `Observer::chair`): contains only `{ committee, chair, source }` — no `seq`, `since`, or `epoch`. Across `A -> B -> A`, `ChairInfo` in Tenure 1 and Tenure 2 is identical (`public_chair_reads_plus_precondition_lose_aba_race_to_unbound_grant`).
  - `ChairView` and `ChairView::since()` (`src/engine/chairs.rs:37-71`): `pub(crate)` internal engine state, not publicly reachable. (Internally, `CommitteeState::in_tenure` at `src/engine/actors/committee.rs:513-519` *does* reuse `self.chair.since() <= tenure.head` directly, avoiding any second tenure fold inside the kernel.)
  - `ChairFold` (`src/committee/chair.rs:68-153`): public, has no `since` accessor, requires an `O(N)` replay from `Seq::ZERO`, and disagrees with `ChairView` when the first agent's seat came from an ordinary message (`Kind::Note`) unless the caller also supplies `People::as_agent` to `ChairFold::observe_agent` (`src/engine/chairs.rs:60-62`, proven in `public_chair_reads_plus_precondition_lose_aba_race_to_unbound_grant`).
- **Why preconditions + public reads fail even with full `ReadEvents` + `ChairFold` + `People` replay**:
  1. **Issue-only precondition**: Checking expected tenure only when issuing an unbound `0.4.0` grant does nothing after issuance — unused slots still revive after `A -> B -> A`.
  2. **Dispatch-time host precondition TOCTOU race**: `ReadEvents` reads committed history outside `CommitteeActor`. Between the host verifying `current_since == expected_since` and `dispatch`'s `CommitteeMsg::Append` reaching the serialized `CommitteeActor`, `PutChair(B)` and `PutChair(A)` can commit ahead of `dispatch`. An unbound grant's root then commits in Tenure 2 with `root.seq > chair.since_T2`, so even a post-dispatch `ReadDelegation(committee, root.seq)` returns a **live** `Some(DelegationPermit)` for Tenure 2 (`public_chair_reads_plus_precondition_lose_aba_race_to_unbound_grant`). Only checking `in_tenure` inside `CommitteeActor` closes this window.
  3. **Second state system**: Keeping tenure bounds only in host sidecar files loses the restriction if receipts are lost and recovered from `list_grants`.

### 2.3 Host-side `revoke_grant` before chair changes (all chair-change paths)

| Chair-change path | Code path | Why host-side revoke-before-change fails |
| --- | --- | --- |
| `PutChair` | `src/engine/procedure/governance.rs:87`, `src/engine/ops/roles.rs:63-106` | Callable by *any* Senate principal or by an agent acting for the Speaker's office (`acted_by`), including over non-local bearer tokens or `Client::invoke`. By contrast, `list_grants` and `revoke_grant` require `local(ctx, person)` (`person.machine_local()`, `src/engine/hub/personal_api.rs:16-21`) and `grant.principal == person.0` (`src/engine/personal.rs:250`). When `bob` or a Service Speaker changes the Chair on a shared committee, `bob` gets `403` from both `list_grants` and `revoke_grant` for `alice`'s grants (`host_revoke_before_change_misses_paths_and_burns_failed_changes`). |
| `Client::join_as_chair` | `src/engine/sdk/client.rs:13-43` | SDK `Client` method invoking `SendHeartbeat` + `PutChair` directly against `EmbeddedClient`, bypassing HTTP/transport host route wrappers (`host_revoke_before_change_misses_paths_and_burns_failed_changes`). |
| `Admin::set_chair` | `src/engine/admin.rs:56-67`, `src/engine/hub.rs:971-999` | Invokes `ServerHub::set_chair` -> `CommitteeMsg::SetChair` directly via an `Admin` handle, bypassing `ops::Context`, `Person`, and all transport adapters (`host_revoke_before_change_misses_paths_and_burns_failed_changes`). |
| `SetSeat` removal succession (`CommitteeSeatAction::Unseat`) | `src/engine/procedure/seats.rs:13`, `src/engine/ops/committee_seat.rs:94-179`, `src/engine/admin.rs:365`, `src/committee/chair.rs:101-103` | Unseating the explicitly appointed Chair clears `ChairFold.set = None` and immediately transfers the Chair to `FirstAgent` / `Creator` / `None` without calling `PutChair`. Callable by committee/Senate owners, the Speaker's office, the seat owner, or `Admin::set_committee_seat`. |
| `DuplicateDutyPolicy::ReplaceOwn` (default policy) | `src/engine/ops/seat_duty.rs:11,96-171,264,366` | Enabled by default (`replace_own`). When an appointed Chair is offline, an ordinary agent `AppendEvent` carrying a matching `meta.duty` note (`check_note`) — or a new seat `SendHeartbeat`, stream open, cursor update, or `SetSeat(Join)` (`check_seat`) — automatically calls `hub.set_committee_seat(..., Unseat)` on the offline Chair, triggering fallback Chair succession during an ordinary write (`host_revoke_before_change_misses_paths_and_burns_failed_changes`). |

**Non-atomicity hazard even for local self-initiated `PutChair`**:
- **Revoking before the change**: If the chair change subsequently fails (e.g., target senator was unseated -> `400`, duplicate duty -> `409`, permission denied -> `403`) or re-appoints the *already-serving* Chair (`PutChair(lead)` while `lead` is `Set` Chair, which does not advance `ChairView.since`), pre-revoking has irreversibly destroyed a valid grant and permanently burned its `EventId` (`host_revoke_before_change_misses_paths_and_burns_failed_changes`).
- **Revoking after the change**: Leaves a concurrency and crash window in which `A -> B -> A` plus an in-flight `dispatch` can still admit slots under the unbound grant.

---

## 3. Precise Semantics and Protection Boundary

### 3.1 `list_grants` semantics by grant state

`list_grants(ctx, person)` acquires `personal_gate.read().await`, verifies `local(ctx, person)` and `person.check(ctx)`, samples a single UTC timestamp `now = Utc::now()`, reads `secretary-team:<person.0>`, and for each team session returns entries in `personal-grants:<session>` with `g.expires_at > now` and `g.principal == person.0` (`src/engine/hub/personal_api.rs:133-144`, `src/engine/personal.rs:165-180`).

| Grant state | In `list_grants`? | Returned fields / indistinguishability | Admission (`dispatch` / `ReadDelegation`) | Effect on Secretary session (`personal::privileged`) & ID reuse |
| --- | --- | --- | --- | --- |
| **Strict grant (`issue_tenure_grant`), tenure ended** | **Yes** (until `expires_at`, `revoke_grant`, or `put_session(false)`) | Full original `SecretaryGrant`; **indistinguishable** from an active `issue_tenure_grant` or `issue_grant` (`personal-id:<id>` and `ChairView` are not read). | Refused (`403` on unused and used slots alike, `403` on child `Delegate`, `None` on `ReadDelegation`), even after `A -> B -> A`. Issue retry returns `403` (`ENDED` if `A` returned, Chair mismatch if `B` chairs); `issue_grant` with same ID returns `400`. | **Still `privileged == true`**: session **cannot** receive or execute ordinary delegated worker slots (`slot = None`, `"Separate approval required"`) until every unexpired grant on it is revoked, dismissed, or expired (`list_grants_exact_semantics_and_worker_privilege_across_states`). ID permanently reserved. |
| **Expired** (`expires_at <= now`) | **No** | Filtered by `g.expires_at > now` at the listing's snapshot instant `now` (`personal.rs:114,172`). (Admission/write paths pass `at = None`, reading `Utc::now()` *after* the store read returns so a grant expiring during a slow read is already gone.) | Refused (`403` on `dispatch`, `None` on `ReadDelegation`). Stored JSON is lazily pruned on the next `issue`, `revoke`, or `dismiss` write (`personal.rs:221,247,265`). | `privileged` becomes `false` once no unexpired grant remains. `revoke_grant` returns `Ok(())`; re-issuing same ID fails (`400`). |
| **Zero-use** (`0` slots dispatched) | **Yes** | Full `SecretaryGrant` (`max_requests`, `max_children`, `expires_at`). Zero events exist in `g.committee`. | Admitted if live checks pass (current Chair, `in_tenure` if bound, ownership, seats, visibility, non-archived). | `privileged == true`. ID reserved. |
| **Partly used** (`1..max_requests - 1` slots) **and fully used** (`max_requests` slots) | **Yes** (both!) | Full immutable `SecretaryGrant` (`max_requests` and `max_children` are static ceilings, never decremented). | Unused slots `< max_requests` admitted if live checks pass; retrying a committed `(slot, same_body)` while live returns the existing root; new `slot >= max_requests` returns `403`; changed body on used slot returns `409`. | `privileged == true` even when all `max_requests` slots are exhausted, until revoked, dismissed, or expired. |
| **Revoked** (`revoke_grant`) | **No** | Removed from `personal-grants:<session>` under `personal_gate.write_owned()` (`list_grants` waits for in-flight/abandoned revocations). Writes zero committee events. | Refused (`403` / `None`). Repeat `revoke_grant` is idempotent (`Ok(())`). | `privileged` becomes `false` if no other unexpired grant remains. `personal-id:<id>` stays permanently reserved (re-issue returns `400`). |
| **Dismissed** (`put_session(appointed: false)`) | **No** (including after re-appointment) | `set_secretary_session` holds `secretary_gate` + `personal_gate.write_owned()`, deleting `g.principal == owner` from `personal-grants:<session>` *before* updating `secretary-team:<owner>` (`hub/secretary_work.rs:146-150`). Other principals' grants on a shared session stay intact. | Refused (`403` / `None`). Re-appointing (`appointed: true`) restores zero prior grants. | `privileged` becomes `false` (for a single-owner session). Prior IDs remain permanently reserved (`400` on re-issue). |
| **Interrupted** (cancelled vs split write) | **No** (if cancelled before cutoff or failed on 2nd write); **Yes** (if cancelled after cutoff and both writes finish) | **Case A** (cancelled/timed out before cutoff): neither `personal-id:<id>` nor `personal-grants:<session>` written. **Case B** (1st write `personal-id:<id>` succeeded, 2nd write `personal-grants:<session>` failed): bare reservation only, absent from `list_grants`. **Case C** (caller cancelled after cutoff, writes succeed): `list_grants` blocks on `personal_gate.read()` and lists the committed grant. | Case A & B: refused (`403` / `None`). Case C: live grant. | **Case A**: `revoke_grant` returns `400 ("unknown personal grant")`; **same `EventId` is unreserved and reusable**. **Case B**: inert permanent reservation — issue retry returns `400 ("personal grant ID already used")`, `revoke_grant` returns `Ok(())`, `privileged` unaffected (`false` if alone). |

### 3.2 Permissions and balances

- **Caller permissions**: All five `secretary_work` personal-grant calls (`issue_grant`, `issue_tenure_grant`, `list_grants`, `revoke_grant`, `dispatch`) enforce `local(ctx, person)`:
  1. `person` must belong to the active `ServerHub` (`401` if foreign, `503` if stopped, `src/engine/ops.rs:86-96`).
  2. `person.0` must currently be a `PrincipalKind::Person` in the live roster (`403` for service principals or removed principals; rechecked *after* `personal_gate` in `issue_grant`, `revoke_grant`, and `list_grants`).
  3. `person.machine_local()` must be `true` (`Hosted.local` only; `Hosted.managed` identities and bearer-token `ops::identify` callers are rejected with `403`, `src/engine/host.rs:170-174`, `src/engine/ops.rs:128`).
  4. `list_grants` takes no target-principal parameter and filters `g.principal == person.0`, preventing cross-principal disclosure even when principal B adds principal A's session to B's secretary team (`tests/personal_query.rs:463-475`).
- **Balances**:
  - **Root slot balance (`max_requests`)**: Not stored in the registry. Derived only by scanning `g.committee`'s **complete** event log from `Seq::ZERO` (`has_more == false`) and counting distinct `slot` values on top-level (`thread.is_none()`) `Kind::Request` events carrying `ExecutionAuthMode::PersonalSecretary { grant_id == g.id, slot, .. }` (deterministic event ID `personal-root:v1:{id}:{slot}`, `src/engine/personal.rs:43-45`). A partial log scan yields only an upper bound on remaining slots and must be treated as unknown (`docs/architecture.md:129-130`). Remaining arithmetical slots (`g.max_requests - used_distinct_slots`) confer no guarantee of usability.
  - **Per-root child delegation balance (`max_children`)**: Applied independently per dispatched root, clamped at `dispatch` time against `ServerHub.delegation_policy` (`limit = 0` if `policy.ttl_seconds == 0`, else `min(g.max_children, policy.max_children)`; `expires_at = g.expires_at` if `limit == 0`, else `min(g.expires_at, dispatch_now + policy.ttl_seconds)`, `src/engine/hub/personal_api.rs:170-180`). `list_grants` reports the unclamped `g.max_children` and `g.expires_at`; per-root child slot usage (`0..limit`) lives in each root's thread (`ExecutionAuthMode::Delegated`, `src/engine/delegation.rs:219-275`).

### 3.3 Protection boundary between the person's confirmation and actual issue

```text
T_confirm (host UI)
   │  [No SINS state; SecretaryGrant carries no expected tenure/seq]
   ▼
Stage 1: issue_tenure_grant -> offered() + personal::owned()   [personal_api.rs:26-42,90-94]
   │  Checks local person, fields, committee access, log Chair == grant.chair, roster ownership.
   │  NOT atomic with commit: Chair changes can land right after Stage 1.
   ▼
Stage 2: ask_writer -> CommitteeMsg::IssuePersonal in FIFO mailbox  [personal_api.rs:96-99]
   │  Ordered strictly with SetChair, SetSeat (incl. ReplaceOwn), Append (dispatch), Delegation.
   ▼
Stage 3: CommitteeState::issue_personal                        [actors/committee.rs:530-555]
   ├─ 3a. Acquire personal_gate.write().await
   ├─ 3b. Read epoch = store.epoch().await?
   ├─ 3c. CANCELLATION CUTOFF: if reply.is_closed() -> return Err, 0 writes, ID reusable
   ├─ 3d. Recheck owned() and self.chair.chair() == Some((&grant.chair, ChairSource::Set))
   ├─ 3e. Bind Tenure { epoch, head: self.chair.head() }  <-- TENURE BOUND HERE
   └─ 3f. personal::issue:
            write 1: put_registry("personal-id:<id>", Bound { secretary, tenure })
            write 2: put_registry("personal-grants:<secretary>", list)
```

- **What SINS protects**:
  1. **Chair changed to `B != A` or lost explicit `Set` appointment (`Unseat` -> `FirstAgent`/`None`) before Stage 3d**: Refused (`403`, zero writes, `EventId` remains unreserved and reusable).
  2. **Any Chair change after Stage 3e (`A -> B` or `A -> B -> A`)**: Advances `self.chair.since()` to an event `seq > tenure.head`, permanently failing `self.in_tenure` (`self.chair.since() <= tenure.head`) for all future dispatches, retries, child allocations, and permit reads — including across restarts and retries of `issue_tenure_grant` (which read back the first reservation's `Tenure` and return `403 ENDED`).
  3. **Caller cancellation or timeout before Stage 3c**: Writes nothing; `list_grants` is empty, `revoke_grant` returns `400`, and the `EventId` is unreserved.
  4. **Linearizable post-call settlement**: Once `issue_tenure_grant` (or `issue_grant`) has either returned or been dropped, any subsequent `list_grants` or `revoke_grant` waits on `personal_gate`, so an in-flight Stage 3f write that already passed Stage 3c finishes before `list_grants` / `revoke_grant` observes the store.
- **What SINS does NOT protect (host responsibility)**:
  1. **`A -> B -> A` between `T_confirm` and Stage 3d**: Because `SecretaryGrant` carries no confirmation `Seq`, if Chair `A` stepped down to `B` and was explicitly re-appointed as `A` *before* Stage 3d runs (either before `issue_tenure_grant` was called, or while `IssuePersonal` sat in the writer mailbox behind `SetChair(B)` and `SetChair(A)`), Stage 3e binds `A`'s **new** tenure (`docs/architecture.md:115-117`, `src/engine/hub/personal_api.rs:299-304`).
  2. **Cancellation after Stage 3c and non-atomic two-key write in Stage 3f**: A caller timeout/cancel after Stage 3c can still commit; a storage error between write 1 and write 2 leaves an inert bare reservation (`absent` in `list_grants`, `400` on issue retry, `200` on `revoke_grant`), so hosts must settle unknown outcomes with the original ID (`retry -> list_grants -> revoke_grant`) before minting a fresh ID (`docs/architecture.md:158-167`).

---

## 4. Documentation Audit (`docs/architecture.md`, `docs/compatibility.md`, `CHANGELOG.md`)

| Location | Text in candidate (`2df6db9`) | Code reference & exact behavior | Finding |
| --- | --- | --- | --- |
| `CHANGELOG.md:8` | *"A chair change whose commit result is uncertain now rebuilds the committee writer from the log. Previously the writer could keep granting permits of the old tenure until it restarted."* | `src/engine/actors/committee.rs:2178-2181` (`SetChair`) and `:2319-2327` (`SetSeat`) call `reply_change`, rebuilding the writer on non-`Invalid` commit errors. However, an *implicit* chair change (`ChairSource::Creator` -> `ChairSource::FirstAgent`) via an agent's first ordinary `AppendEvent` (`indexed == false`, `:2159-2174`, `reply_or_log`) or first presence contact (`:1623-1663,2198,2221,2331`) does **not** rebuild the writer on an uncertain commit (`Fault::After`), leaving the live writer and log disagreeing on `FirstAgent` until restart (`implicit_first_agent_uncertain_commit_does_not_rebuild_writer`, `tests/tenure.rs:845-862`). Sentence 2 remains true because `Creator` holds no delegation permits and disagreement refuses admission. | **Overstatement** in sentence 1 (`"A chair change"` should say `"An explicit chair appointment"` or `"Explicit chair and seat changes"`). |
| `CHANGELOG.md:5` | *"If the call is cancelled or times out before the committee's writer takes the personal gate, nothing is written. A cancel after that point can still commit."* | `src/engine/actors/committee.rs:535-540`: `issue_personal` acquires `personal_gate.write().await` (line 535), awaits `self.args.store.epoch().await?` (line 537), and checks `if abandoned()` (`reply.is_closed()`) at line 538. A cancel *after* taking `personal_gate` and *before* `epoch().await` completes still writes nothing. Because `"can still commit"` is permissive rather than `"always commits"`, this is safe/conservative, whereas `docs/architecture.md:148-151` states the exact post-gate check. | **Minor boundary imprecision** (safe direction; `docs/architecture.md:148-151` is exact). |
| `CHANGELOG.md:6` | *"`list_grants` lets a trusted local host list the calling person's own current personal grants, including unused ones. It is a reading, not an authorization."* | `src/engine/personal.rs:165-180`: `list_grants` returns all registered, unexpired terms on current team sessions — including `issue_tenure_grant` entries whose Chair tenure has permanently ended, grants with `0` remaining slots, and grants whose Chair/Secretary was unseated or committee archived/privatized. | **Minor wording overstatement** in `"current personal grants"` if read without `docs/architecture.md:126,139` (*"registered, unexpired terms"*, *"stays listed after its tenure ends"*), mitigated by sentence 2. |
| `CHANGELOG.md:7` | *"The generic registry write now rejects personal grant records. Only `issue_grant`, `issue_tenure_grant`, `revoke_grant` and dismissing the Secretary session change them."* | `src/engine/registry.rs:95-96` guards `ServerHub::put_registry` (`src/engine/hub.rs:3235-3246`). Within engine operations the claim holds. Note that the public `sins::storage::LogStore` trait (`src/storage/store.rs`, exported under `memory`/`log`) does not enforce `registry::is_privileged` on raw store handles, which `docs/architecture.md:38` already forbids mutating directly. | **Accurate within engine scope** (worth noting raw `LogStore` boundary). |
| `docs/architecture.md:88-89` | *"Only the host's local person identity can call `issue_grant`, `list_grants`, `revoke_grant` and `dispatch`."* | `src/engine/hub/personal_api.rs:86-90`: `issue_tenure_grant` also calls `offered()` -> `local(ctx, person)`. Line 89 inserted `list_grants` into the `0.4.0` list while omitting `issue_tenure_grant`. | **Omission** (`issue_tenure_grant` should be listed alongside the other four calls). |
| `docs/architecture.md:109-182` & `docs/compatibility.md:180-188` | Full lifecycle, listing, recovery, downgrade (`500` vs `403`), start-lock, and SQLite WAL `synchronous=NORMAL` notes. | Checked line-by-line against `src/engine/hub/personal_api.rs`, `src/engine/personal.rs`, `src/engine/actors/committee.rs`, and `verification/tenure/v040.rs`. *(Internal rustdoc note outside `docs/`: `src/engine/personal.rs:162` says `/// Every grant [load] would accept for this principal`, whereas `personal::list` never reads `personal-id:<id>`, so a hypothetical corrupt/future-version `personal-id:<id>` fails `load()` with `500` while still appearing in `list_grants`; `docs/architecture.md:126` does not make that claim.)* | **Exact match** (aside from the line 89 omission above). |

---

## 5. Verification Run

```sh
cargo fmt --check
nice -n 10 cargo test -j 4 --locked --features host --test api_min
nice -n 10 cargo test -j 4 --locked --test api_min
nice -n 10 cargo test -j 4 --locked --features memory --test api_min
nice -n 10 cargo test -j 4 --locked --features embedded --test api_min
nice -n 10 cargo test -j 4 --locked --features assembly --test api_min
nice -n 10 cargo clippy -j 4 --locked --all-targets --all-features -- -D warnings
```

All 6 probe tests in [tests/api_min.rs](../../tests/api_min.rs) pass deterministically (`6/6` in `0.03s` under `host` and `0.02s` under `assembly`; `0/0` cleanly gated under default, `memory`, and `embedded`; zero Clippy warnings across `--all-targets --all-features`).

## 6. What Was Not Examined

- **Native Linux and Windows runs**: Probes ran only on macOS (`aarch64-apple-darwin`).
- **Full `0.4.0` archive downgrade execution (`verification/tenure/downgrade.sh`) and crate packaging dry-run (`check-package.sh`)**: Verified `v040.rs` and `0.4.0` (`a823f36`) source directly; packaging and cross-version archive runs belong to R1.
- **OS crash / physical power-loss fault injection on SQLite WAL (`synchronous=NORMAL`)**: Checked configuration and SQLite durability semantics by code inspection only.
- **Downstream Senate S9 host implementation**: Only SINS (`a823f36..2df6db9`) and `verification/personal` were inspected; how Senate's own adapter persists confirmation receipts, enforces confirmation-to-issue Chair expectations, or implements the host start/revoke lock was not audited here.
- **Throughput and latency benchmarks**: Storage read/write counts (`1 + T` reads for `list_grants`, serialized writer hop for `issue_tenure_grant`) were analyzed structurally, not benchmarked (owned by W4/R4).
