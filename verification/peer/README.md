# Independent task-exchange peer

`peer.py` is a `task-exchange/1` receiver that contains no SINS code. It was written from [docs/rpc.md](../../docs/rpc.md) and [docs/compatibility.md](../../docs/compatibility.md) alone, without reading the Rust sources. Running one suite against both hosts exposes accidental coupling to Rust types and gaps in the documents.

It uses the Python 3 standard library, listens on 127.0.0.1 only and never executes a task. Use synthetic data. It is a test host, not a production receiver.

## Run

```sh
cd verification/peer
python3 -I -m unittest
```

Pass no module name: with `-I`, only unittest discovery adds the directory to the import path.

To run the Rust suite against this peer, once that suite is available in `verification/exchange`, run from the repository root:

```sh
SINS_EXCHANGE_HOST_CMD="[\"python3\",\"-I\",\"$PWD/verification/peer/peer.py\"]" \
  cargo test --locked --manifest-path verification/exchange/Cargo.toml
```

## Host contract

```sh
python3 -I peer.py serve --store PATH --org NAME --routes FILE \
  [--memory] [--crash-after-commit] [--no-offer] [--product-version V]
python3 -I peer.py audit --store PATH --org NAME
```

- `serve` prints one JSON line with `listen`, `senate` and `epoch`, then serves until it is killed or stdin reaches EOF. Keep stdin open: `/dev/null` stops it at once.
- `PATH` is a database file, or an existing directory that will hold `peer.sqlite3`. A store belongs to the first `--org` that opens it.
- `FILE` is `{"peers":{"<token>":{"peer":"<name>","destination":"review"}}}`. Replace it atomically. A missing or malformed file refuses everyone.
- Each connection carries a token line and one document, ended by a half-close. A silent connection is closed after 10 seconds.
- The route is read again inside every operation's transaction. A withdrawal before that point admits and discloses nothing.
- `--crash-after-commit` exits with status 42 after the first new task root commits. A duplicate commits nothing and does not trigger it.
- `--product-version` is accepted and never consulted.
- `audit` counts the stored events and does not modify or create a store. Every event in this host is a task root, so `roots` equals `events`.

## Document ambiguities

Each row is a choice made here where the documents allow more than one reading. A mismatch with the Rust host on one of these points is a gap in the documents before it is a defect in either host.

| Question left open | Choice here |
| --- | --- |
| Which code answers an oversized document? | `-32600` with a null ID, without parsing |
| Which code answers a batch of 0 or more than 32 entries? | One `-32600` object with a null ID, no work |
| Which ID accompanies `-32600`? | The request's ID if it is valid and unambiguous, otherwise null |
| Which code answers duplicate members, and does nesting count? | `-32600` at any depth in the entry. The ID is echoed unless the envelope itself has a duplicate. |
| Are unknown envelope members refused? "Unknown fields" may mean parameters only. | `-32600` |
| `params` is null, a scalar or an array | Null and scalars are `-32600`. An array is a valid JSON-RPC envelope but not named, so `-32602`. |
| Does an invalid entry without an ID get a reply? | Yes, `-32600` with a null ID. Only a valid envelope counts as a notification. |
| Is `1.0` an integer ID? Is the empty string an ID? | `1.0` is refused. The empty string is accepted, since "nonempty" is advice to the sender. |
| Unpaired surrogate escapes such as `"\ud800"` | `-32700` for the whole document, since the value has no UTF-8 form |
| Precedence of refusals | Method, parameters, route, profile, epoch, existing binding, destination |
| Which code answers `task.*` when nothing is offered? | `-32004`. The documents promise only that no task is admitted. |
| Which code answers a destination that is not exported? | `-32001` for a new request ID. An ID that is already bound gives `-32002`. |
| The same peer reuses a request ID through a route with another destination | Submit gives `-32002`. Resolve and read give `-32001`. The documents require the route to match but name no code. |
| Unknown ticket, or a ticket owned by another peer | `-32001` for both, with identical errors. The method table gives `task.read` no null result. |
| Malformed ticket, including uppercase hex | `-32602` |
| What are "whitespace" and "control characters"? | Unicode `White_Space` and category `Cc`. Control characters are allowed in `text`. |
| A binding whose task root is missing | `-32005` |
| When is a storage failure `-32005` rather than `-32001`? | `-32001` if the transaction never began, `-32005` afterwards |

## Limits

The tests cover this host only. They say nothing about the Rust receiver, SINS storage or sender behavior. Crash recovery covers process exit, not power loss. The route file stands in for real peer authentication, and a copied store keeps its epoch.
