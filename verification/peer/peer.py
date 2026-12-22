#!/usr/bin/env python3
"""A task-exchange/1 receiver written from docs/rpc.md, without any SINS code.

Synthetic verification host. It listens on loopback only and never executes a
task. See README.md for the host contract and the documented ambiguities.
"""

import argparse
import hashlib
import json
import os
import re
import secrets
import socket
import socketserver
import sqlite3
import sys
import threading
import time
from pathlib import Path

DURABLE = "task-exchange/1"
SESSION = "task-exchange-session/1"

DOCUMENT_LIMIT = 256 * 1024
TOKEN_LIMIT = 128
BATCH_LIMIT = 32
NAME_LIMIT = 128
TEXT_LIMIT = 65_536
SAFE_INTEGER = 2**53 - 1

IDLE_SECONDS = 10
DRAIN_BYTES = 8 * 1024 * 1024

PARSE, INVALID, METHOD, PARAMS = -32700, -32600, -32601, -32602
UNAVAILABLE, CONFLICT, STALE, UNSUPPORTED, INDETERMINATE = range(-32001, -32006, -1)
MESSAGES = {
    PARSE: "parse error",
    INVALID: "invalid request",
    METHOD: "method not found",
    PARAMS: "invalid params",
    UNAVAILABLE: "unavailable",
    CONFLICT: "conflict",
    STALE: "stale epoch",
    UNSUPPORTED: "unsupported profile",
    INDETERMINATE: "indeterminate",
}

METHODS = {
    "sins.discover": (),
    "task.submit": ("profile", "epoch", "request_id", "destination", "text"),
    "task.resolve": ("profile", "epoch", "request_id"),
    "task.read": ("profile", "epoch", "ticket"),
}

# Unicode White_Space. str.strip() without arguments also strips U+001C-U+001F.
WHITESPACE = (
    "\t\n\v\f\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006"
    "\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)
CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
TICKET = re.compile(r"[0-9a-f]{64}")

SCHEMA = """
CREATE TABLE IF NOT EXISTS host (
    only INTEGER PRIMARY KEY CHECK (only = 1),
    org TEXT NOT NULL,
    senate TEXT NOT NULL,
    epoch TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    peer TEXT NOT NULL,
    destination TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bindings (
    scope TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    ticket TEXT NOT NULL UNIQUE,
    event_id TEXT NOT NULL UNIQUE REFERENCES events (event_id),
    route TEXT NOT NULL,
    content TEXT NOT NULL
);
"""


class Refusal(Exception):
    def __init__(self, code):
        super().__init__(MESSAGES[code])
        self.code = code


class Members(dict):
    """A JSON object that remembers whether a member name was repeated."""

    def __init__(self, pairs):
        super().__init__(pairs)
        self.repeated = len(self) != len(pairs)


def fingerprint(kind, *fields):
    """Hash a versioned, length-prefixed list, independent of JSON encoding."""
    digest = hashlib.sha256()
    for field in (f"sins-peer/{kind}/1", *fields):
        data = field.encode("utf-8")
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return digest.hexdigest()


def valid_name(value):
    return (
        1 <= len(value.encode("utf-8")) <= NAME_LIMIT
        and value == value.strip(WHITESPACE)
        and not CONTROL.search(value)
    )


def valid_text(value):
    return len(value.encode("utf-8")) <= TEXT_LIMIT and value.strip(WHITESPACE) != ""


FORMATS = {
    "request_id": valid_name,
    "destination": valid_name,
    "text": valid_text,
    "ticket": lambda value: TICKET.fullmatch(value) is not None,
}


class Routes:
    """The host's token map. Every lookup reads the file; any fault refuses."""

    def __init__(self, path):
        self.path = path

    def lookup(self, token):
        try:
            data = json.loads(self.path.read_bytes(), object_pairs_hook=Members)
            if data.repeated or data["peers"].repeated:
                return None
            for known, entry in data["peers"].items():
                if secrets.compare_digest(known.encode("utf-8"), token):
                    peer, destination = entry["peer"], entry["destination"]
                    if entry.repeated or not peer or not valid_name(destination):
                        return None
                    return peer, destination
        except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError):
            pass
        return None


class Store:
    """One connection behind one lock. SQLite supplies atomicity and recovery."""

    def __init__(self, path, org):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(
            path, timeout=5, isolation_level=None, check_same_thread=False
        )
        self.db.execute("PRAGMA synchronous = FULL")
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.executescript(f"BEGIN IMMEDIATE; {SCHEMA} COMMIT;")
        self.db.execute(
            "INSERT OR IGNORE INTO host VALUES (1, ?, ?, ?)",
            (org, f"org-{secrets.token_hex(16)}", f"log-{secrets.token_hex(16)}"),
        )
        self.senate, self.epoch = identity(self.db, org)

    def transact(self, work):
        """Run work in one write transaction. Refusals and faults roll back."""
        with self.lock:
            try:
                self.db.execute("BEGIN IMMEDIATE")
            except sqlite3.Error:
                raise Refusal(UNAVAILABLE) from None
            try:
                result, committed = work(self.db)
                self.db.execute("COMMIT")
            except BaseException as error:
                try:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                if isinstance(error, sqlite3.Error):
                    raise Refusal(INDETERMINATE) from None
                raise
            if committed:
                committed()
            return result


def identity(db, org):
    stored, senate, epoch = db.execute("SELECT org, senate, epoch FROM host").fetchone()
    if stored != org:
        raise SystemExit("the store belongs to a different organization")
    return senate, epoch


class Host:
    def __init__(self, store, routes, offer, crash_after_commit=False):
        self.store = store
        self.routes = routes
        self.offer = offer
        self.crash_after_commit = crash_after_commit

    # Framing

    def exchange(self, stream):
        """Read one framed document. Return response bytes, or None."""
        line = stream.readline(TOKEN_LIMIT + 1)
        token = line[:-1]
        route = None
        if line.endswith(b"\n") and token and token.isascii():
            route = self.routes.lookup(token)
        if route is None:
            return encode(failure(None, UNAVAILABLE))
        document = stream.read(DOCUMENT_LIMIT + 1)
        if len(document) > DOCUMENT_LIMIT:
            return encode(failure(None, INVALID))
        reply = self.document(token, route, document)
        return None if reply is None else encode(reply)

    # Envelope

    def document(self, token, route, data):
        try:
            value = json.loads(
                data.decode("utf-8"),
                object_pairs_hook=Members,
                parse_constant=reject_constant,
            )
            if any(isinstance(v, str) and has_surrogate(v) for v in walk(value)):
                raise ValueError("unpaired surrogate")
        except (ValueError, RecursionError):
            return failure(None, PARSE)
        if not isinstance(value, list):
            return self.entry(token, route, value)
        if not 1 <= len(value) <= BATCH_LIMIT:
            return failure(None, INVALID)
        replies = [self.entry(token, route, item) for item in value]
        return [reply for reply in replies if reply is not None] or None

    def entry(self, token, route, value):
        if not isinstance(value, Members):
            return failure(None, INVALID)
        ident = value.get("id")
        if value.repeated or not valid_id(ident):
            ident = None
        if (
            any(isinstance(v, Members) and v.repeated for v in walk(value))
            or not value.keys() <= {"jsonrpc", "id", "method", "params"}
            or value.get("jsonrpc") != "2.0"
            or not isinstance(value.get("method"), str)
            or not isinstance(value.get("params", {}), (dict, list))
            or ("id" in value and ident is None)
        ):
            return failure(ident, INVALID)
        if "id" not in value:
            return None
        try:
            result = self.call(token, route, value["method"], value.get("params", {}))
        except Refusal as refusal:
            return failure(ident, refusal.code)
        except Exception as error:  # Never expose a local fault to the peer.
            print(f"internal fault: {type(error).__name__}", file=sys.stderr)
            return failure(ident, INDETERMINATE)
        return {"jsonrpc": "2.0", "id": ident, "result": result}

    # Operations

    def call(self, token, route, method, params):
        if method not in METHODS:
            raise Refusal(METHOD)
        if (
            not isinstance(params, dict)
            or params.keys() != set(METHODS[method])
            or not all(isinstance(value, str) for value in params.values())
            or not all(FORMATS[k](v) for k, v in params.items() if k in FORMATS)
        ):
            raise Refusal(PARAMS)

        def work(db):
            # The write lock is held. A route withdrawn before this point
            # admits nothing; one withdrawn later is ordered after this call.
            if self.routes.lookup(token) != route:
                raise Refusal(UNAVAILABLE)
            if method == "sins.discover":
                offers = [{"profile": self.offer, "role": "receive"}] if self.offer else []
                return {"epoch": self.store.epoch, "offers": offers}, None
            if params["profile"] != self.offer:
                raise Refusal(UNSUPPORTED)
            if params["epoch"] != self.store.epoch:
                raise Refusal(STALE)
            if method == "task.submit":
                return self.submit(db, route, params)
            if method == "task.resolve":
                return self.resolve(db, route, params), None
            return self.read(db, route, params), None

        return self.store.transact(work)

    def submit(self, db, route, params):
        request_id = params["request_id"]
        scope = self.scope(route, request_id)
        routed = self.route_fingerprint(route)
        content = fingerprint(
            "content", params["profile"], params["destination"], params["text"]
        )
        bound = db.execute(
            "SELECT ticket, event_id, route, content FROM bindings WHERE scope = ?",
            (scope,),
        ).fetchone()
        if bound:
            ticket, event_id, bound_route, bound_content = bound
            if (bound_route, bound_content) != (routed, content):
                raise Refusal(CONFLICT)
            self.require_root(db, event_id)
            return self.ticket(request_id, ticket), None
        if params["destination"] != route[1]:
            raise Refusal(UNAVAILABLE)
        event_id, ticket = secrets.token_hex(16), secrets.token_hex(32)
        db.execute(
            "INSERT INTO events (event_id, kind, peer, destination, body)"
            " VALUES (?, 'task.request', ?, ?, ?)",
            (event_id, *route, params["text"]),
        )
        db.execute(
            "INSERT INTO bindings VALUES (?, ?, ?, ?, ?, ?)",
            (scope, request_id, ticket, event_id, routed, content),
        )
        crash = (lambda: os._exit(42)) if self.crash_after_commit else None
        return self.ticket(request_id, ticket), crash

    def resolve(self, db, route, params):
        request_id = params["request_id"]
        bound = db.execute(
            "SELECT ticket, event_id, route FROM bindings WHERE scope = ?",
            (self.scope(route, request_id),),
        ).fetchone()
        if bound is None:
            return None
        ticket, event_id, bound_route = bound
        if bound_route != self.route_fingerprint(route):
            raise Refusal(UNAVAILABLE)
        self.require_root(db, event_id)
        return self.ticket(request_id, ticket)

    def read(self, db, route, params):
        bound = db.execute(
            "SELECT scope, request_id, event_id, route FROM bindings WHERE ticket = ?",
            (params["ticket"],),
        ).fetchone()
        # Unknown and foreign tickets are indistinguishable to the caller.
        if bound is None:
            raise Refusal(UNAVAILABLE)
        scope, request_id, event_id, bound_route = bound
        if (scope, bound_route) != (
            self.scope(route, request_id),
            self.route_fingerprint(route),
        ):
            raise Refusal(UNAVAILABLE)
        self.require_root(db, event_id)
        return self.ticket(request_id, params["ticket"])

    def scope(self, route, request_id):
        return fingerprint(
            "scope", self.store.senate, self.store.epoch, route[0], request_id
        )

    def route_fingerprint(self, route):
        return fingerprint("route", self.store.senate, *route)

    @staticmethod
    def require_root(db, event_id):
        root = db.execute(
            "SELECT 1 FROM events WHERE event_id = ? AND kind = 'task.request'",
            (event_id,),
        ).fetchone()
        if root is None:
            raise Refusal(INDETERMINATE)

    def ticket(self, request_id, ticket):
        return {
            "epoch": self.store.epoch,
            "request_id": request_id,
            "ticket": ticket,
            "status": "accepted",
        }


def reject_constant(name):
    raise ValueError(f"{name} is not JSON")


def has_surrogate(text):
    return any("\ud800" <= char <= "\udfff" for char in text)


def walk(value):
    """Yield every value and member name without recursion."""
    pending = [value]
    while pending:
        item = pending.pop()
        yield item
        if isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)


def valid_id(value):
    if isinstance(value, str):
        return len(value.encode("utf-8")) <= NAME_LIMIT
    return type(value) is int and abs(value) <= SAFE_INTEGER


def failure(ident, code):
    return {
        "jsonrpc": "2.0",
        "id": ident,
        "error": {"code": code, "message": MESSAGES[code]},
    }


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class Connection(socketserver.StreamRequestHandler):
    timeout = IDLE_SECONDS

    def handle(self):
        try:
            reply = self.server.host.exchange(self.rfile)
            if reply is not None:
                self.wfile.write(reply)
            self.connection.shutdown(socket.SHUT_WR)
            self.drain()
        except OSError:
            pass  # The peer left or stalled. It resolves by its request ID.

    def drain(self):
        """Discard a refused remainder so closing does not reset the reply."""
        deadline = time.monotonic() + IDLE_SECONDS
        self.connection.settimeout(IDLE_SECONDS)
        discarded = 0
        while discarded < DRAIN_BYTES and time.monotonic() < deadline:
            chunk = self.connection.recv(65_536)
            if not chunk:
                return
            discarded += len(chunk)


class Listener(socketserver.ThreadingTCPServer):
    daemon_threads = True
    request_queue_size = 128

    def handle_error(self, request, client_address):
        print("connection fault", file=sys.stderr)


def store_file(path):
    """Accept a database file, or an existing directory that holds one."""
    return path / "peer.sqlite3" if path.is_dir() else path


def serve(args):
    os.umask(0o077)
    if args.memory:
        store = Store(":memory:", args.org)
    else:
        path = store_file(args.store)
        path.parent.mkdir(parents=True, exist_ok=True)
        store = Store(path, args.org)
    offer = None if args.no_offer else SESSION if args.memory else DURABLE
    with Listener(("127.0.0.1", 0), Connection) as server:
        server.host = Host(store, Routes(args.routes), offer, args.crash_after_commit)
        ready = {
            "listen": "127.0.0.1:%d" % server.server_address[1],
            "senate": store.senate,
            "epoch": store.epoch,
        }
        print(json.dumps(ready), flush=True)
        threading.Thread(target=stop_at_eof, args=(server,), daemon=True).start()
        server.serve_forever()


def stop_at_eof(server):
    try:
        while os.read(0, 4096):
            pass
    except OSError:
        pass
    server.shutdown()


def audit(args):
    path = store_file(args.store)
    try:
        # Read-write access lets SQLite roll back an interrupted transaction.
        # mode=rw still refuses to create a missing store.
        db = sqlite3.connect(f"{path.resolve().as_uri()}?mode=rw", uri=True, timeout=5)
        db.execute("PRAGMA query_only = ON")
        senate, epoch = identity(db, args.org)
        roots, events = db.execute(
            "SELECT count(*) FILTER (WHERE kind = 'task.request'), count(*) FROM events"
        ).fetchone()
    except sqlite3.Error as error:
        raise SystemExit(f"cannot audit the store: {error}") from None
    print(json.dumps({"senate": senate, "epoch": epoch, "roots": roots, "events": events}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, run in (("serve", serve), ("audit", audit)):
        command = commands.add_parser(name)
        command.set_defaults(run=run)
        command.add_argument("--store", type=Path, required=True)
        command.add_argument("--org", required=True)
        if name == "serve":
            command.add_argument("--routes", type=Path, required=True)
            command.add_argument("--memory", action="store_true")
            command.add_argument("--crash-after-commit", action="store_true")
            command.add_argument("--no-offer", action="store_true")
            command.add_argument(
                "--product-version", help="metadata only; accepted and never consulted"
            )
    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
