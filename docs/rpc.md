# Task exchange over JSON-RPC

One SINS library provides the authenticated Rust client and, with `rpc`, a transport-free dispatcher and sender helpers. The embedding application owns the listener or pipe, framing, authentication of the connection, peer mapping, admission limits, timeouts and response correlation. SINS never connects to a peer. Neither an LLM nor an HTTP server is required.

## Receiver

```rust
use sins::{Client, Credentials, rpc::{Dispatcher, Route}};

async fn receive(client: Client, service: &Credentials, frame: &[u8])
    -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>>
{
    // In a host these values come from authenticated connection state and
    // local configuration. No value here is selected from the message.
    let route = Route {
        peer: "partner-a".into(),
        destination: "review".into(),
        committee: "internal".parse()?,
        agent: "lead".parse()?,
    };
    let dispatcher = Dispatcher::new(client, "my-organization");
    Ok(dispatcher.dispatch(service, &route, frame).await)
}
```

Provision a local Service Speaker and explicitly authorize dispatch to that committee and chair. The chair must be seated and participating for a new write. A person addressing their own agent can trigger different triage rules, so this interface rejects a human principal. Never expose the service credential to the peer. The route is a host-authorized snapshot for one document. On withdrawal the host must stop admitting documents on that route. For immediate in-flight revocation use revocable local credentials. A response can be lost after the task commits.

The kernel checks current service policy, the caller's scope and committee access. It uses the ordinary append path and the committee writer's final service and chair checks. Each batch item gets its own authenticated request scope. A successful reply also requires the local credential and access to remain valid. Private names, raw errors, event history, callbacks, internal task locators and mandates are never part of the response.

## Discovery and selection

Send `{"jsonrpc":"2.0","id":"hello","method":"sins.discover","params":{}}`. The result is a [Discovery](../src/engine/procedure/rpc/profile.rs) with an epoch and zero or more offers. For example:

```json
{"epoch":"log-A","offers":[{"profile":"task-exchange/1","role":"receive"}]}
```

| Receiver | Offer | Guarantee |
| --- | --- | --- |
| File-backed SQLite on a stable, exclusively owned store | `task-exchange/1` | Atomic event and binding, recoverable across normal restarts |
| MemoryStore or SQLite in memory | `task-exchange-session/1` | Same semantics only within the lifetime of the log |
| Custom store without explicit support | none | No RPC task admission |

`rpc` enables the in-memory engine. Add `embedded` to use SQLite. A custom store must implement atomic append with bindings and explicitly declare `ReceiptSupport`. A shared profile alone neither authenticates a peer nor guarantees a currently available chair. The host must reconcile backups, clones and restored identities before re-exporting a log. A copied log can retain its epoch.

The stable method names and effects come from `Procedure::DESCRIPTOR` on `SubmitTask`, `ResolveTask` and `GetTask`. The session variant uses the same methods with weaker retention. Only this explicit allowlist is reachable. No generic remote invocation is available. Discovery is a local dispatcher operation. No negotiation is inferred from a product version, Cargo feature, endpoint path or schema number.

## Sender

```rust
use sins::rpc::{Discovery, TASK_EXCHANGE};

fn prepare(offer: Discovery) -> Option<sins::rpc::Intent> {
    let selected = offer.negotiate(&[TASK_EXCHANGE])?;
    selected.intent("case-19".into(), "review".into(), "Review this change.".into())
}
```

Persist the serialized Intent and authenticated receiver identity **before** sending. Only pass approved text to an exposed route. Treat the received text as external input. Send `intent.submit("a")`, resolve ambiguous delivery with `intent.resolve("b")`, and use `intent.read("c", &ticket)` to query an acknowledged task. The first two calls return JSON values. The read helper returns `Option<Value>`. Reject `None` when the request ID, epoch or ticket format fails validation. Authenticate the response, verify the matching JSON-RPC ID and check the result envelope before decoding Discovery or Ticket. Reject duplicate keys. Never accept a different peer, epoch or request ID as a retry. Refuse a missing offer, an unsupported profile, or an unknown required constraint. There is no automatic downgrade to the session variant or to chat.

## Wire contract

This is a bounded [JSON-RPC 2.0](https://www.jsonrpc.org/specification) subset. Accept UTF-8 JSON, one object or 1–32 sequential batch entries per document, at most 256 KiB total. The host should enforce its size limit before buffering. An ID is a string up to 128 UTF-8 bytes or an integer from −9007199254740991 through 9007199254740991. Use a fresh nonempty string per call. No null or fractional IDs. A valid notification has no response and triggers no work. No batch rollback. Duplicate object members invalidate the affected entry. Parameters are named and strict. Missing parameters mean an empty object. Unknown fields cannot introduce undeclared constraints.

| Method | Required fields | Result |
| --- | --- | --- |
| `sins.discover` | none | Discovery |
| `task.submit` | profile, epoch, request_id, destination, text | Ticket |
| `task.resolve` | profile, epoch, request_id | Ticket or null |
| `task.read` | profile, epoch, ticket | Ticket |

All parameters are strings. Request IDs and destination names use 1–128 UTF-8 bytes without surrounding whitespace or control characters. Text must contain a non-whitespace character and fit 65,536 UTF-8 bytes and the document limit. The ticket is an opaque 64-character hex locator scoped to this exchange. It grants no rights.

```json
{"jsonrpc":"2.0","id":"a","method":"task.submit","params":{"profile":"task-exchange/1","epoch":"log-A","request_id":"case-19","destination":"review","text":"Review this change."}}
```

The result contains only `epoch`, `request_id`, `ticket` and `status`. Default status is `accepted`, meaning a recoverable task root exists. A host that builds its own `Dispatcher` can supply a nonblocking, read-only `with_status` projection for `in_progress`, `completed`, `failed` or `unknown`. A dispatch over a [treaty](federation.md) has none and always reports `accepted`. Completion requires an explicit persisted application decision. An unknown future status decodes as unknown. The adapter does not execute tasks, grant worker authority, or include raw callbacks or artifacts.

| Code | Meaning |
| --- | --- |
| −32700 / −32600 | Parse error or invalid envelope |
| −32601 / −32602 | Unknown method or invalid parameters |
| −32001 | Unavailable or not permitted |
| −32002 | Conflicting request |
| −32003 | Stale epoch |
| −32004 | Unsupported profile |
| −32005 | Indeterminate outcome |

A receiver derives a scoped lookup key from receiver, epoch, authenticated peer and business request ID. The immutable binding records the request ID, local event ID and fingerprints of route and content. The ordinary event and the mapping use one atomic storage commit. Resolve checks that the binding still matches the local route and uses the authenticated task lookup to validate the root. A concurrent retry can recover the winner. A different intent cannot take over a reservation. Resolve returning null is not proof that a concurrent submission cannot complete. Keep the same pinned intent and reconcile before further action. No exactly-once guarantee is made for external work.

A receiver refuses a destination that is not exported to the authenticated peer before any write. SINS checks the route before the binding and answers `-32001`, even for a request ID it already bound under another destination. Another conforming receiver may answer `-32002` for an ID it already bound. Either way no root is added. A sender never sends that intent again under another identity or destination.

`-32001` means that the receiver does not take the request now, and it never says why. The cause can be the peer's route or the receiver's own state: the chair has not joined yet, another chair is in place, or the committee is archived. So it can pass. The sender may send the same pinned intent to the same receiver and destination again later, which never adds a second root. A `-32001` also does not prove that an earlier attempt, or this one, left nothing behind: resolve the request ID before giving it up.

`-32002` means that the receiver already bound this request ID to another text or route. So an earlier request with this ID was accepted, and its task exists. It can even be the same intent, if the receiver's owner has since pointed the destination at another committee or chair. Do not use the ID for other work, and do not send the work again under a new ID before you settle with the receiver what became of the first request.

`-32005` means that the receiver cannot tell, for example because it is stopping. The task may be stored. Resolve the request ID once the receiver is back.

`-32602` always means that the document itself is wrong. SINS up to 0.7.0 also answered it when the receiver's own state refused a correct request, for example in an archived committee, or when it stopped just after it stored the task. After a `-32602` from such a receiver, resolve the request ID before giving it up.

See the [compatibility plan](compatibility.md) and the verification hosts in the source repository: `verification/exchange` (SINS hosts, the shared host contract and the S6.3 and ablation suites) and `verification/peer` (an independent receiver).
