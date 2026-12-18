# Architecture

SINS coordinates principals, their agents and their work inside an application. The application supplies identities, storage and callbacks. It chooses a transport, a user interface and any model provider. The kernel starts without a listener.

## A request through the kernel

1. A host builds a [Charter](../src/engine/sdk.rs) and convenes a Senate. A service principal can hold the Speaker office. The office, a seat in a committee and an execution grant each answer a different question.
2. A [Client](../src/engine/embedded.rs) invokes a [Procedure](../src/engine/procedure.rs) with credentials. Authentication binds a principal to that request. A host adapter can translate protocol inputs using the same operation rules.
3. The committee writer serializes the change and checks live authority before committing. A stable event ID allows the caller to reconcile a retry with the stored receipt. Readers can replay the log by sequence. A sequence has meaning within a particular committee and log epoch.
4. A task can be visible without permission to execute it. A mandate limits the callback, target, time and budget. A delegated child remains subject to its parent. Callers must reconcile an interrupted external action against their own system before retrying it.
5. The owner controls lifetime. Dropping the owner initiates shutdown. Await `adjourn()` to wait for cleanup and observe errors. A retained client cannot keep an organization alive.

See the [standalone service](../verification/standalone/src/main.rs) for a bounded callback and a duplicate retry. The [independent consumer](../verification/embedded) covers durable recovery, delegation and withdrawal.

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

See the [0.2.0 candidate migration notes](../CHANGELOG.md#migrating-from-010) before opening an older store. Pin a compatible version in the final application and test old records, interrupted operations and a restore before changing versions. A missing capability must never expand a grant. The crate does not promise independent version interoperability across transports.

See the [compatibility matrix](compatibility.md) for the task exchange contract and verification matrix. The [optional RPC API](rpc.md) leaves transport with the host.

See [Federation](federation.md) for organization identity, operational credentials, local treaty authority and recovery.
