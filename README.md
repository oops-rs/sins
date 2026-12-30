# SINS Is Not Senate

SINS is an embeddable coordination kernel for autonomous organizations. Give a service the Speaker role, authorize a chair to dispatch a bounded task, and follow the result through an append-only committee log. The host supplies workers and decides how to present results. No daemon, model provider or network listener is required.

[API documentation](https://docs.rs/sins) · [Architecture](docs/architecture.md) · [Standalone example](https://github.com/oops-rs/sins/tree/v0.10.0/verification/standalone) · [Contributing](https://github.com/oops-rs/sins/blob/v0.10.0/CONTRIBUTING.md)

**New in 0.10.0** · [The command chain](docs/architecture.md#the-command-chain) · [Changes](CHANGELOG.md#0100-unreleased) · [Changed answers](CHANGELOG.md#changed-answers-since-091) · [Upgrade from 0.9](CHANGELOG.md#upgrading-to-0100)

**New in 0.9.0** · [Changes](CHANGELOG.md#090-2026-12-27) · [Changed answers](CHANGELOG.md#changed-answers-since-081) · [Upgrade from 0.7](CHANGELOG.md#upgrading-to-080)

**New in 0.6.0** · [Appointed chairs](docs/architecture.md#appointed-chairs) · [Appointed secretaries](docs/architecture.md#appointed-secretaries) · [Upgrade from 0.5](CHANGELOG.md#upgrading-to-060) · [Compatibility](docs/compatibility.md#appointed-chairs-and-secretaries)

[Task exchange](docs/rpc.md) · [Federation](docs/federation.md) · [Migration from 0.1.0](CHANGELOG.md#migrating-from-010)

## Convene a Senate

In a Rust 2024 application, add the library and an async runtime.

```toml
[dependencies]
sins = { version = "0.10", default-features = false, features = ["memory"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use sins::prelude::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ci = Credentials::generate()?;
    let senate = Senate::charter("isentinel")
        .service("ci", &ci)
        .agent("lead", "ci")
        .appoint_speaker("ci")
        .authorize_dispatch("ios", "lead")
        .convene().await?;

    let client = senate.client();
    client.join_as_chair(&ci, "ios", "lead").await?;
    let me = client.me(&ci).await?;
    println!("Visible committees: {}", me.committees.len());
    Ok(())
}
```

The default store is private memory. No network listener, config file, workspace discovery, secret store, or administrative grant is required. Use `.person("alice", &alice)` to add a human. Each generated credential stays with its caller. The builder keeps a digest and never saves the token. Register fresh credentials on restart or use your own credential source. Use the advanced builder for a live identity provider or in-place revocation.

`join_as_chair` explicitly announces a new agent session at cursor zero and then names that agent as chair. Each operation checks authority. If naming the chair fails, the heartbeat stays in place. Naming the agent that was named last writes nothing, so a service may do it at every start. Use the lower-level presence procedure to resume an existing session with its own cursor.

A chair named this way coordinates its committee. It has no authority to assign work. What it asks of other agents waits for approval like any other request, except where a [standing mandate](docs/architecture.md#standing-mandates) between two committees covers it. An agent run by a service cannot send a request that waits for approval at all: nobody approves for a service. Its chair hands out work under an appointment, as below, or within a budget with [`delegable_mandate`](#delegating-from-a-chair).

An [appointed chair](docs/architecture.md#appointed-chairs) may assign work without an approval for each piece. Only a trusted host can have one: `engine::assembly::launch` returns the `Admin` that switches the rule on and the identity of the person at the machine who appoints. For a service that is Speaker, the `Admin` itself appoints.

### An organization without people

A service can lead a Senate in which work goes down without an approval: from the Speaker to the chair, and from the chair to its agents. The host opens the charter with `convene_administered`, switches the [command chain](docs/architecture.md#the-command-chain) on and appoints the chair. This needs no more than the `memory` feature.

```rust,ignore
let (senate, admin) = Senate::charter("isentinel")
    .service("ci", &ci)
    .agent("lead", "ci")
    .agent("dev", "ci")
    .appoint_speaker("ci")
    .convene_administered(Administration::Governance).await?;
admin.set_appointed_authority(true).await?;
admin.set_command_chain(true).await?;
admin.appoint_chair(&"ios".parse()?, "lead".parse()?).await?;
```

A `request` that `ci` sends as the Speaker to `lead`, or `lead` to `dev`, then carries its authorization when it is stored, and `ReadDelegation` gives a permit for it. What `dev` asks of anybody waits for `lead` to accept it, and what `lead` asks of somebody it does not lead is on the Speaker's docket. Both agents first need a seat: they join by a heartbeat or by their first message. The switches and the appointment are stored, and repeating these calls at every start changes nothing. There is no limit on runs in this. Use a [mandate](#mandate-registry) for work that needs a budget.

### Ownership

`Senate::charter(name)` returns a `Charter` with no running tasks. Calling `convene().await` consumes that definition and returns the owning `Senate`. Keep it in scope while using clients. A retained client, observer or subscription cannot keep the Senate open.

Scope exit starts shutdown automatically. It closes admission and subscriptions immediately, then signals background tasks to stop without blocking. To wait for the supervision tree and SQLite lease release before reopening a database, use `senate.adjourn().await?`. This consumes the owner and reports cleanup errors. Finish caller-owned service callbacks before ending the Senate. Neither shutdown path joins arbitrary work spawned by your application.

The earlier `Organization` and `Kernel` names remain available. They refer to the same types as `Charter` and `Senate`. Existing `speaker`, `allow_dispatch`, `start` and `shutdown` calls are supported.

### Persistent storage

Replace `features = ["memory"]` with `features = ["embedded"]` in Cargo.toml. Add `.sqlite(absolute_file_path)` before `.convene()`. Supply an existing private parent directory. The SDK rejects relative paths, never picks an alternative location, and preserves SQLite locking, migration and sidecar behavior. Await adjournment before reopening the same file. Persist your organization definition and grant terms in your own application. The database preserves events and execution receipts. Reopening a database does not grant previous credentials access.

On macOS, put private state under the application's Application Support directory. Use a file picker when the user explicitly selects external inputs. The host manages consent, sandbox access and bookmarks. A callback runs with the host's permissions.

### Run a preauthorized service task

The standalone application in `verification/standalone` uses only SINS and Tokio. From the source directory run `cargo run --locked --manifest-path verification/standalone/Cargo.toml`. Its service counts synthetic iOS reports and confirms the same slot cannot run twice. With a fixed grant, add the executor to the builder before starting.

```rust,ignore
let id = grant.id.clone();
let senate = charter.service_executor(grant, |work| async move {
    count_local_reports(work.id).await
}).convene().await?;
let client = senate.client();
client.join_as_chair(&ci, "ios", "lead").await?;
let result = client.run_service_task(&ci, &id, 0).await?;
```

Provide your own callback and retain the grant ID, deadline and terms for persistent use. See [bounded service execution](#bounded-service-execution) for limits and retry semantics. A dispatch route alone does not authorize execution.

## Features

| Cargo features | Available capabilities |
| --- | --- |
| Default | Core types, folds and governance rules |
| `log` | Core plus memory and SQLite storage |
| `memory` | Authenticated in-process engine and typed subscriptions with volatile storage |
| `embedded` | Log plus an authenticated in-process engine and typed subscriptions |
| `rpc` | Transport-free JSON-RPC task exchange with the memory engine. Add `embedded` for SQLite. |
| `federation` | Signed organization credentials and explicit treaties over RPC. The host supplies signing and transport. |
| `host` | Embedded plus the privileged transport-host interface, without HTTP dependencies |
| `assembly` | Host plus service startup for trusted daemon components |
| `fixture` | Administrative test controls. Keep this out of shipped binaries. |

The SDK retains task execution, standing-order scheduling and subscription updates for conferences in which the authenticated agent participates. Enable `host` to serve secretary work and intelligent task discovery, receive order intake, mutate conferences, or open a direct conference feed. Of the cryptographic libraries, `host` depends on `subtle` and `federation` on `ring`. Choose features on the final consumer because Cargo unifies features. Enabling a feature grants no identity or execution rights.

### Task exchange

Enable `rpc` to accept bounded JSON documents via [task exchange](docs/rpc.md). The embedding host authenticates the connection, selects an explicit service route and delivers the response. Neither an HTTP server nor a socket is part of this feature. See [compatibility](docs/compatibility.md) for the test matrix.

### Organization identity and federation

Use `senate.id()` for the public organization label. A new memory store
gets a fresh ID. SQLite preserves it across restarts. Local use requires
no key setup. Enable [`federation`](docs/federation.md) only for
explicit peer relationships. Ordinary RPC endpoints still require
independent host admission.

## Four handles

| Handle | Scope |
| --- | --- |
| `Senate` (also `Kernel`) | Owns one running instance, creates clients and read projections, and coordinates shutdown |
| `Client` | Accepts credentials on each operation and enforces the current identity, scope and writer admission rules |
| `Observer` | Read-only projection of selected public committees. The host selects the ceiling and the transport checks the live grant |
| `Admin` | Explicit startup authority for trusted host code. Never pass this handle to model tools, external callers or an untrusted plugin |

Use `Senate::charter(name)` for routine startup. The advanced `Kernel::builder(config, store)` entry point remains available for custom storage and authentication. Ordinary governance actions use credentials and roster policy. Only trusted administrative maintenance requires an explicit startup grant.

```rust,ignore
use sins::prelude::*;

let (kernel, admin) = Kernel::builder(config, store)
    .start_administered(Administration::Governance)
    .await?;
let client: Client = kernel.client();
let observer: Observer = kernel.observer(Some(allowed_committees), false);
kernel.adjourn().await?;
```

`Governance` allows typed seat, roster, agenda and decision updates. `Services` allows trusted event production, mirroring, cursors and service checkpoints. Both have broad internal reads. A trusted host can request `ServicesAndGovernance`, then hand out reduced grants via `restrict`. That operation cannot widen the original grant. Clients, observers and request contexts cannot create administrators.

Keep a host's own checkpoints under `host:<name>:<key>` with `Admin::save_checkpoint`, where `<name>` is the component they belong to. SINS never uses a key that starts with `host:`. A checkpoint is private data beside the log. It is no event and gives no authority.

## Mandate registry

A Senate may host several preauthorized operations. Select each policy by its stable ID and bind it to one explicitly allowed committee and chair. Callbacks are supplied by the embedding application. One Chair may have multiple operations. For example, the owner can authorize both repair and review on iOS and a separate repair workflow on Android.

```rust,ignore
let senate = Senate::charter("isentinel")
    .service("ci", &ci)
    .appoint_speaker("ci")
    .agent("ios-lead", "ci")
    .agent("android-lead", "ci")
    .authorize_dispatch("ios", "ios-lead")
    .authorize_dispatch("android", "android-lead")
    .mandate(ios_policy, repair_ios)
    .mandate(android_policy, repair_android)
    .mandate(review_policy, review_ios)
    .convene().await?;

for entry in senate.mandates().iter() {
    println!("{} {} {}", entry.id, entry.committee, entry.chair);
}
```

Each handler above accepts TaskWork. Use service_executor for fixed ServiceWork handlers. Both forms may coexist under different IDs. For a complete SQLite example see [the registry integration test](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/mandate_registry.rs). Registering a mandate neither names the chair nor reports participation. The writer checks the live seat, issuer, route and deadline on each admission.

- The runtime owner can inspect MandateRegistry with len, is_empty, get and iter. Registration order does not affect selection. The view omits prompts and callbacks. Entries describe configured limits, not remaining credits or a live authorization decision.
- A policy has its own zero-based slots. Slot zero of one policy is independent of slot zero of every other policy. Changing a task's policy requires a distinct submission and an intentional business decision. Never treat an untrusted report's policy ID as a trusted route.
- Reuse the policy ID, mode, service, committee, primary chair, exact prompt, run budget and expiry on restart. Callback implementation identity is the host's responsibility. Rotate the ID for a changed operation. Restarts preserve consumed slots. An inactive or expired policy cannot silently redirect work to another handler.
- Registration is fixed at startup. Use RevokeMandate to permanently withdraw a delegable policy. To temporarily disable a configured policy, omit it when reopening. This disables new claims under that ID. Reinstalling identical terms can allow unspent slots again. Previously admitted work may finish and the originating service can still read its history.
- Every registration is additive, including repeated service_executor or task_executor calls on the low-level ServerBuilder. Duplicate IDs are rejected even if the terms match. Earlier low-level code that depended on replacing a previous callback must choose its final set explicitly before startup.
- The built-in stores bind the complete fingerprint batch atomically. A conflict leaves other new IDs unbound. Custom LogStore backends retain the single-policy default and must implement atomic bind_registry for multiple entries. No SQLite schema change is required.

## Delegating from a chair

Use `delegable_mandate` to opt a service-owned route into one level of delegation. A regular mandate still cannot delegate. The registered worker set is part of the immutable policy fingerprint, sorted independently of input order. It must consist of distinct, non-desk, service-owned agents other than the chair. The examples below assume a policy for ios and lead, with at least two runs.

```rust,ignore
let senate = Senate::charter("isentinel")
    .service("ci", &ci)
    .appoint_speaker("ci")
    .agent("lead", "ci")
    .agent("dev", "ci")
    .agent("review", "ci")
    .authorize_dispatch("ios", "lead")
    .delegable_mandate(policy, ["dev".parse()?, "review".parse()?], handle_work)
    .convene().await?;
```

The host supplies truthful participation for each seat through the existing session or heartbeat API. The authenticated service acts for the chair. The worker name is a seat assignment and never a bearer credential. Keep the service credential inside the trusted host. Do not forward it to worker code. The application maps the approved name in DelegatedWork.delegation to its handler. No third-party process is spawned by SINS.

```rust,ignore
use sins::procedure::*;

let child = client.invoke(&ci, DelegateTask {
    parent: parent.clone(),
    chair: "lead".parse()?,
    worker: "review".parse()?,
    id: child_id,
    slot: 1,
}).await?;
let run = client.invoke(&ci, ExecuteTask(child.clone())).await?;
let receipt = client.invoke(&ci, GetExecution(child)).await?;
```

The policy ID, committee, fixed operation and expiry are inherited from the registered parent. Only the parent reference, named seats, stable child ID and a different slot are supplied. A child cannot create a grandchild. At both registration and claim the committee writer checks for intervention on the parent, current chair, current worker eligibility and revocation. An intervening reply, including a comment or close, stops new work under that parent. Successful execution alone does not close a task.

For a non-scheduled policy the budget covers the whole log. A root and every child each reserve a slot at registration. A four-slot policy with one root has at most three additional slots. Pending, failed, closed and interrupted work do not return slots. A retry must use the original ID, slot, parent and worker. Concurrent assignments cannot spend the same slot twice. Use GetMandateStatus for an advisory view of reserved slots. That read does not reserve a slot.

```rust,ignore
let seq = client.invoke(&ci, RevokeMandate(policy_id.clone())).await?;
let status = client.invoke(&ci, GetMandateStatus(policy_id)).await?;
assert_eq!(status.revoked_at, Some(seq));
```

Only the unscoped service principal may revoke. RevokeMandate withdraws this entire delegable policy in the log, even while archived. Reopening with the same policy ID cannot restore it. Issue a fresh ID for new authority. A closed parent only stops its own family. A revocation serialized after a claim cannot undo an already admitted effect. Read history using GetTask and GetExecution. Omission of a policy on startup is a separate, reversible configuration choice.

See [the autonomous callback and concurrency tests](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/autonomous_delegation.rs) and [governance controls](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/delegation_limits.rs).

## Read-only recovery

Before submitting a case, durably record its original log epoch, committee, event ID, immutable business revision and, for bound work, the exact policy ID and slot. Save the child's ID separately before delegation. If the host loses the submission reply, recover without repeating a write.

```rust,ignore
use sins::procedure::{ResolveTask, InspectReservation, ReservationState};

let reference = client.invoke(&ci, ResolveTask {
    epoch: saved_epoch.clone(),
    committee: room.clone(),
    id: case_id.clone(),
}).await?;
if reference.is_none() {
    let state = client.invoke(&ci, InspectReservation {
        epoch: saved_epoch, committee: room, id: case_id, mandate,
    }).await?;
    match state {
        ReservationState::Missing => { /* no reservation observed */ }
        ReservationState::ReservedWithoutRoot => { /* reconcile the old reservation */ }
        ReservationState::Registered(task) => { /* a concurrent commit is now visible */ }
    }
}
```

ResolveTask checks the epoch, uses the log's event-ID index and repeats GetTask's visibility and root checks. The caller must still have read access. A service can find its registered root or child after revocation or removal of its executor. A stale epoch is a conflict. A reply or a non-task event does not produce a TaskRef. A missing event alone does not imply a free slot.

InspectReservation is a narrower diagnostic for a configured bound policy. It requires the matching Service Speaker, committee and slot. An incompatible or incomplete key pair returns a conflict. An orphan with two matching keys is never released automatically. Only the identical, still-authorized original submission may finish that old reservation. Keep the original input. Never mint a new task or spend a new slot merely because a receipt was lost.

In the built-in stores, service control events commit together with their append receipt, optional slot binding and any window marker. SQLite uses one immediate transaction. Memory uses one lock. A custom LogStore must implement append_bound to accept these writes. The default refuses nonempty bindings. Existing unbound history cannot be retroactively claimed. Ordinary routing and unrelated multi-event workflows retain their previous boundaries. A separate host database cannot join this transaction.

## Finite budget schedules

For a service-owned chair with authorized workers, opt in using a fixed start, an explicit number of periods and the registered policy's end. Plain mandates keep their original lifetime budgets. For example, divide an explicitly approved seven-day interval into seven equal periods.

```rust,ignore
use sins::prelude::*;
use sins::procedure::Mandate;

let schedule = BudgetSchedule { starts_at: approved_start, periods: 7 };
let windows = schedule.windows(&policy)?;
let family_id = policy.id.clone();
let senate = charter.scheduled_mandate(
    policy, schedule, ["dev".parse()?], handle_work
).convene().await?;
let active = windows.iter().find(|w| w.contains(now_utc)).ok_or("no current window")?;
let grant = Mandate { policy_id: active.policy_id.clone(), slot: 0 };
```

The owner authorizes max_runs **per window**. Seven windows of eight authorize at most 56 registrations in total. One root plus one child per report gives at most four reports per window. The existing worker, role, expiry, slot and revocation checks still apply. The schedule must span at most 90 days. The deadline must be within the existing grant horizon. Use 1–255 periods of at least one second each. Intervals are half-open in UTC. Interior offsets use microsecond precision. These are equal durations, not calendar-month or local daylight-saving rules. No timer is started.

Only select the current window for a new case. Persist its ID and reuse it for all retries. A pending task cannot cross into a new window. There is no carryover. Its children inherit the same window. A committed later window prevents spending older slots after clock rollback. Slot history remains readable. The family and window fingerprints are permanent for this database. Changing the schedule, deadline, scope, budget or operation requires a new family ID.

Use GetMandateStatus with a window's policy ID. The expired flag alone does not establish that a future window has opened. RevokeMandate accepts the family or any window ID and withdraws the entire family. Keep the original schedule on restart until the series ends. Omit an expired series to reopen for historical reads. This API does not renew approval indefinitely or choose slots on behalf of the host.

## Task and execution lifecycle

A **Task** describes a particular root and its local thread. A **Mandate** identifies one slot of a host-installed policy. An **Execution** links the durable task to the mandate and the stable invocation ID. A **Receipt** records the claim sequence, optional terminal sequence and status. All four are available from `sins::procedure`. A reference alone never grants authority.

### Ordinary requests

`SubmitTask(RequestTask { ... })` returns a serializable `TaskRef` with epoch, committee, root sequence and event ID. Retain it in the private case index. `GetTask(reference)` reads that local root and its replies, checks the identity and folds the thread without listing all other tasks. Only board-eligible roots and registered bound tasks have this projection. It omits downstream expansion and out-of-scope origin. For a cross-committee view, use ReadThreads. Neither ordinary requests nor prior human approvals can become a task-executor invocation.

### Preauthorized tasks

Register a task-bound callback with `Charter::mandate(policy, callback)`. The earlier `task_executor` spelling is equivalent. The callback receives a TaskWork with the validated TaskRef and the original ServiceWork. The host should resolve the immutable case from its own store, check its business permissions, and use the execution ID for external idempotency. Keep arbitrary reporter prose outside the mandate.

```rust,ignore
use sins::procedure::*;

let mandate = Mandate { policy_id, slot: 0 };
let task = client.invoke(&ci, SubmitBoundTask { id: case_id, mandate }).await?;
let before = client.invoke(&ci, GetExecution(task.clone())).await?;
let run = client.invoke(&ci, ExecuteTask(task.clone())).await?;
let execution = client.invoke(&ci, GetExecution(task)).await?;
```

Submitting a bound task reserves one slot and writes a kernel-owned note without recipients. It does not send another ordinary request to an agent. An ordinary inbox will not show this control record as a request. The chair must be a live member under the same service owner and the configured Speaker route must still apply. Rotate the policy ID when changing its mode or terms.

The writer serializes admission. A closed root or any intervening reply prevents a new claim, including a benign comment. The conservative rule is intentional in this prototype. A repeated submission with an identical ID and terms is idempotent. Another ID cannot use the reserved slot. Closing a task does not return the slot. A successful callback does not close the business task or certify that a patch shipped.

GetExecution is a read-only operation for bound tasks. None means unclaimed. A claim without a terminal note means in progress or interrupted. GetServiceRun reads a slot by committee and mandate, including legacy fixed runs. It never allocates a slot. An authorized originating service can recover its receipts after restart without installing an executor. The callback output is returned only to the original invocation. Never start a new execution to poll for status.

## Embedded procedures

Import `sins::procedure` or use the prelude. For example, given a client and a credential, `client.invoke(&who, procedure::WhoAmI).await?` returns the visible roster and committee list. Existing client methods use these same procedures. Each submitted operation is checked in its own request scope, including a retry. The optional host adapter supplies transport details to the same engine handlers.

| Area | Typed inputs |
| --- | --- |
| Autonomous delegation | `DelegateTask`, `RevokeMandate`, `GetMandateStatus` |
| Task lifecycle | `SubmitTask`, `GetTask`, `ResolveTask`, `InspectReservation`, `SubmitBoundTask`, `ExecuteTask`, `GetExecution`, `GetServiceRun` |
| Service execution | `RunServiceTask` |
| Events and requests | `ReadEvents`, `AppendEvent`, `RequestTask`, `Subscribe` |
| Governance | `ListProposals`, `GetProposal`, `ResolveProposal`, `ListAgendas`, `PutAgenda`, `ReadDocket`, `GetChair`, `PutChair`, `ListSecretaries`, `AddSecretaries`, `ReplaceSecretaries` |
| Identity | `Identify`, `WhoAmI`, `ReadDirectory`, `ReadFederationMemory`, `ReadPresence`, `SendHeartbeat`, `ListAliases`, `ListCommitteeAliases`, `AssignAlias`, `DeleteAlias`, `ResolveName` |
| Memory | `ReadMemory`, `SearchEvents`, `ReadBrief`, `LatestCheckpoint`, `GetCursor`, `PutCursor` |
| Seats | `GetSeat`, `SetSeat`, `GetSeatPolicy`, `SetSeatPolicy`, `ListBotSeats`, `SetBotSeat`, `SetArchive`, `GetVisibility`, `SetVisibility` |
| Tasks | `ReadPending`, `ReadThreads`, `ReadDelegation`, `ReadHandoff`, `ReadHandoffs`, `AcceptHandoff`, `TaskCommand` |

A public committee opens on its first accepted event. Use SetVisibility for a private committee. Membership, seat ownership and live participation are separate. Establish chair and worker participation with SendHeartbeat or an agent subscription. Setting a chair or posting a note alone does not establish both participants.

The [independent task example](https://github.com/oops-rs/sins/blob/main/verification/embedded/tests/tasks.rs) demonstrates a request, its approval and a command retry. Use a stable event ID across retries. A request receipt alone never guarantees a valid execution permit. ReadDelegation uses the sequence of the grant or delegated request. `None` means that the work may not start on a permit now. It does not say why, or whether that will change, so do not drop the work on it alone. Work that a person approved directly never has a permit: its approval is on the task that ReadThreads returns. ReadDirectory excludes external host cards. ReadFederationMemory searches locally visible records and does not establish a network connection.

## Service Speaker

A runtime owner can permit one local Service principal to issue work to a fixed chair in each selected committee. Configure the principal as a Service, explicitly name it as the local Speaker, and register the target agents in the roster before starting. The runtime checks the resolved roster, including recovered registrations. The target agent may be owned by another principal. The route grants no authority to act as that owner.

```rust,ignore
use sins::{Kernel, Name, engine::ServiceSpeakerPolicy, procedure::RequestTask};
use sins::{Address, EventId};

let ios = "ios".parse::<sins::CommitteeId>()?;
let chair = "codex".parse::<sins::SenatorName>()?;
let policy = ServiceSpeakerPolicy::new(
    Name::new("ci")?,
    [(ios.clone(), chair.clone())],
);
let kernel = Kernel::builder(config, store)
    .auth(directory)
    .service_speaker(policy)
    .start_embedded().await?;

// After the target joins and is named chair, retain this ID for retries.
let request = RequestTask {
    id: EventId::new(),
    committee: ios,
    from: Address::Speaker,
    to: Address::Senator(chair),
    body: "Reproduce the reported issue".into(),
};
let receipt = kernel.client().invoke(&ci, request.clone()).await?;
```

The same builder option is available on the Senate HTTP adapter. No ambient or serialized policy is read. Omit the option on restart to disable dispatch. Revoking the credential or changing the current chair also stops further dispatch. A repeat of a request that was stored before still gets its receipt, and stores nothing. Naming the configured agent as chair again can restore eligibility. Policy is pinned to the primary name, not to a particular term of office.

Only a nonempty local root request with one named recipient is eligible. The engine rejects caller-supplied metadata, provenance, references, forwarding and thread context. It verifies the current office and checks the final recipient, joined seat and committee visibility at the writer. A committed request remains in the append-only log.

The caller selects the office with `Address::Speaker`. The stored event records the actual Service senator in `from` and the engine-stamped name in `acted_by`. This keeps the request on the existing triage path. Receipt confirms filing only. In the absence of separate execution authority a request can remain pending human approval indefinitely, even in a service-only roster. See [the executable examples](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/service_speaker.rs).

## Bounded service execution

The embedded builder accepts fixed operations for service-owned chairs with distinct policy IDs. The existing Speaker dispatch policy is required. Keep the policy ID, deadline and other terms stable across restarts. This example assumes a configured local service named ci and its registered agent lead.

```rust,ignore
use sins::{EventId, Kernel, Name, CommitteeId, SenatorName};
use sins::engine::{ServiceExecutionPolicy, ServiceSpeakerPolicy};
use sins::procedure::RunServiceTask;

let room: CommitteeId = "ios".parse()?;
let chair: SenatorName = "lead".parse()?;
let routes = ServiceSpeakerPolicy::new(
    Name::new("ci")?, [(room.clone(), chair.clone())],
);
let grant = ServiceExecutionPolicy {
    id: saved_policy_id,
    committee: room,
    chair,
    prompt: "Count iOS reports".into(),
    expires_at: saved_deadline,
    max_runs: 2,
};
let request = RunServiceTask { policy_id: grant.id.clone(), slot: 0 };
let kernel = Kernel::builder(config, store)
    .auth(directory)
    .service_speaker(routes)
    .service_executor(grant, |work| async move {
        count_local_reports(work.id).await
    })
    .start_embedded().await?;

// The chair must first join and hold the office.
let run = kernel.client().invoke(&ci, request).await?;
```

The application supplies count_local_reports and its trusted inputs. The closure receives ServiceWork with an idempotency ID and the owner's policy. No caller-supplied prompt, arbitrary request metadata or selected command reaches the closure. No external harness runs unless the host explicitly supplies such an integration.

### Service execution budgets

Call `.service_run_limit(32)` on the charter or set `config.service_run_limit = Some(32)` on the runtime configuration to let the host accept service policies with up to 32 runs each. The policy still supplies its own positive `max_runs`. A policy with four runs has four slots even if the ceiling is 32. A scheduled policy gets that budget in each window. All workers and their parent share those slots.

In TOML, that is `service_run_limit = 32`, a top-level key.

- Omit the key for a ceiling of 8. A `[delegation]` section from an earlier version still loads: its `max_children` lowers that default if it is less, and nothing else in it has an effect. Explicit limits range from 0 through 255. A zero ceiling rejects any installed executor at startup. A Speaker with only a dispatch route can still start.
- Raising the ceiling does not refill a policy or change its fingerprint. Lowering it below an installed policy's budget rejects startup. Remove that registration or use a new policy ID for changed terms. A host running an older version may ignore the new key. Before rolling back, verify its registrations against the old limit, especially when disabling execution.

A grant has a maximum lifetime of 90 days. The ID and terms bind on startup. The deadline binds at full precision, so save and pass it unrounded. A new policy must expire in the future. On `Kernel::builder`, a policy that the store already holds with the same terms may stay registered after its deadline: the kernel starts, logs a warning and lists the policy in `mandates().expired()`, and the policy grants nothing. If it had already expired at the start, setting the clock back does not revive it until the next start. A policy that expires while the kernel runs follows the clock, so setting the clock back opens its unused slots again. `Senate::charter` checks deadlines before it opens a store, so omit an expired policy there. The runtime does not inspect the closure's code, enforce an OS sandbox or interrupt a running callback on expiry. Allocate distinct slots for distinct work. Resubmitting a slot returns its status without replaying output, also after the deadline while the policy stays registered. Only the first invocation returns the callback's result. Failed or interrupted work consumes the slot. An unresolved Claimed status can also mean a concurrent call is in progress. Reconcile by work ID before issuing another slot.

The callback runs inside the call. If the call is dropped while the callback runs, for example by a timeout around it or because a client disconnects, the callback stops at its next `await`. The slot stays spent and `Claimed`, and no retry runs it again. Spawn the call as its own task and put the timeout on waiting for that task.

[Working consumer with SQLite, concurrency and restart tests](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/service_execution.rs)

## Maintenance

Enable `embedded` for SQLite maintenance and recovery.

- `Admin::migrate(path)` explicitly upgrades an existing SQLite file offline. It takes the engine lock and rejects an active writer.
- `Kernel::recover(config, expected_epoch, grant)` replays a current SQLite log. It refuses a missing file, an old schema, a mismatched epoch or a competing owner.
- These are host operations under filesystem authority. The existing low-level `log` API is still available for trusted store owners, including automatic migration on open. No process isolation is implied.

## Transport hosts

Use `engine::host::launch` for bare transports. Use `engine::assembly::launch` with an explicit grant to start a trusted daemon. Only the latter returns an Admin. Keep the host-owned local identity and worker grants off public routes. A bearer identity belongs to one engine and one request scope. Use `Runtime::shutdown_with` to drain requests before releasing the lease. Feature flags compose builds and are not runtime grants.

`FixtureBackend` is an opt-in test double behind `fixture`. Verify the production graph excludes that feature. Run `python3 scripts/check-host-surface.py` for the external consumer compile checks.

## Source map

Each module starts in `src/<name>.rs`. Its submodules live in the matching directory. Large unit suites sit beside their implementation in `<name>/tests.rs`. For example, `sins::ids::CommitteeId` and `sins::identity::ids::CommitteeId` name the same type.

| Module | Responsibility |
| --- | --- |
| [identity](src/identity.rs) | Names, addresses, aliases and cross-Senate locators |
| [committee](src/committee.rs) | Rosters, seats, duties, chairs and continuity |
| [access](src/access.rs) | Execution authority and permits |
| [governance](src/governance.rs) | Agendas, proposals, orders and enacted decisions |
| [messaging](src/messaging.rs) | Events, shared metadata, conversations and delivery receipts |
| [task](src/task.rs) | Task board, status, triage, commissions and recipient obligations |
| [desk](src/desk.rs) | Briefs, the docket and secretary workflows |
| [memory](src/memory.rs) | Committee memory and digests |
| [api](src/api.rs) | Wire types, error codes and worker contracts |
| [engine](src/engine.rs) | Embedded client, committee writers, replay, delivery streams and background schedules |
| [storage](src/storage.rs) | Optional log backends, SQLite operations and migrations |

[Locale](src/locale.rs) and [legacy name conversion](src/flatten.rs) remain available without storage.

## Use the core types

```toml
[dependencies]
sins = { version = "0.10" }
```

```rust,ignore
use sins::prelude::*;

let committee: CommitteeId = "ios".parse()?;
let sender: SenatorName = "alice".parse()?;
let message = NewEvent::new(committee, Kind::Chat, Address::Senator(sender), "Ready");
```

The prelude includes the common event and address types. Import specialized capabilities explicitly, for example `sins::DelegationPermit`.

## Enable storage

```toml
[dependencies]
sins = { version = "0.10", features = ["log"] }
```

The default build excludes SQLite. The `log` feature enables the memory and bundled SQLite backends together. It also adds the `LogStore` trait to the prelude. Select the backend with `sins::storage::MemoryStore`, `sins::storage::SqliteStore` or `sins::storage::connect`. Storage is a low-level interface. The host is responsible for authorization and must coordinate writes with its event publisher.

### In-memory engine

Select `default-features = false, features = ["memory"]` for the SDK with volatile storage only. This build omits SQLite, durable recovery and migration. Asking for a SQLite path fails at startup without creating a file. The existing `embedded` feature enables both `memory` and `log`. Cargo unifies features, so check the final application graph when other dependencies also use SINS.

Background order and watchdog checks use separate pending committee sets. Writers signal relevant commits and request a full committee recheck on recovery or uncertain writes. A pending timer or failed check stays scheduled. Explicit scans still inspect the full scope. Presence checks start when a lease or proxy needs them. Explicitly unseating the last agent stops the periodic checks once no lease or proxy remains. A paused agent or a disconnected stream can still need lease checks. No idle CPU guarantee is implied.

## Verify

Run these checks from a checkout of the source repository.

The [independent embedded consumer](https://github.com/oops-rs/sins/blob/v0.10.0/verification/embedded/tests/scenarios.rs) uses only SINS as its Senate dependency. It exercises people and service identities, permission refusals, task tracking, proposal decisions, revocation, memory and restart against a temporary SQLite log.


```sh
cargo test --locked --no-default-features
cargo test --locked --all-features
cargo run --locked --manifest-path verification/standalone/Cargo.toml
cargo test --locked --manifest-path verification/embedded/Cargo.toml
```
