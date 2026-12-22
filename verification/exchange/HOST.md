# Loopback host contract

The suites in `tests/loopback.rs` and `tests/ablations.rs` start hosts only
through this contract. A host can be written in any language and does not need
SINS. The JSON-RPC documents follow [the wire contract](../../docs/rpc.md).

## `HOST serve`

```text
HOST serve --store PATH --org NAME --routes FILE [--memory]
           [--crash-after-commit] [--no-offer] [--product-version V]
```

- Binds `127.0.0.1:0`, prints exactly one JSON line to stdout, flushes, then
  serves concurrent connections until killed (SIGTERM) or stdin reaches EOF.

  ```json
  {"listen":"127.0.0.1:PORT","senate":"<stable org id>","epoch":"<epoch>"}
  ```

- `FILE` is JSON. It is re-read on every connection. Rewriting it is how the
  suite revokes a route or rotates a credential without a restart.

  ```json
  {"peers":{"<token>":{"peer":"<peer name>","destination":"review"}}}
  ```

- Framing per TCP connection: line 1 is the bearer token (at most 128 ASCII
  bytes) and `\n`. Then one JSON-RPC document until the client half-closes, at
  most 256 KiB. The host writes the response (nothing for a pure
  notification) and closes. It reads the document to EOF within its size bound
  before closing, also for an unknown token. Closing with unread input can
  reset the connection and discard the reply.
- `destination` is the value to export to that peer, not a constant. The suite
  can re-export the same peer under a different destination.
- An unknown or revoked token gets this response and causes no work.

  ```json
  {"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"unavailable"}}
  ```

- `--memory`: no durable store. The host must offer only
  `task-exchange-session/1`, never `task-exchange/1`.
- `--crash-after-commit`: after the first `task.submit` commits durably, exit
  with code 42 without writing any response. A duplicate of a stored request
  commits nothing and gets its normal response.
- `--no-offer`: discovery returns zero offers and `task.*` methods are refused
  with no writes.
- `--product-version`: an arbitrary string the host may report as product
  metadata. It must not affect negotiation.
- The epoch is created with the store and stays stable across restarts of the
  same store file. A fresh store gets a new epoch.

## `HOST audit`

```text
HOST audit --store PATH --org NAME
```

Prints `{"senate":"…","epoch":"…","roots":N,"events":M}`: the committed task
roots and total events in the receiving committee or log, counted from storage
and not from responses.

The suite calls `audit` only after the `serve` process that owned the store has
exited. `task-exchange/1` assumes an exclusively owned store, so a host does not
need to support an audit while it is serving. `audit` appends nothing and
changes neither the epoch nor the organization ID.

A restart may append events of its own. The suite therefore measures one
restart without duplicates as a control and requires a restart with duplicates
to append exactly as many.

## Selecting a host

`SINS_EXCHANGE_HOST_CMD` is a JSON array, for example
`["python3","-I","/abs/peer.py"]`. Use absolute paths: each process runs in its
own home directory. The default is this crate's `loopback-host` binary.
