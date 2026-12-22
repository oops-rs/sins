"""Wire and recovery tests for peer.py. Run: python3 -I -m unittest"""

import concurrent.futures
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PEER = Path(__file__).resolve().with_name("peer.py")
ORG = "synthetic-org"
DURABLE = "task-exchange/1"
SESSION = "task-exchange-session/1"
LIMIT = 256 * 1024
REFUSED = b'{"jsonrpc":"2.0","id":null,"error":{"code":-32001,"message":"unavailable"}}'


class Host:
    def __init__(self, store, routes, *flags):
        self.process = subprocess.Popen(
            [sys.executable, "-I", str(PEER), "serve", "--store", str(store)]
            + ["--org", ORG, "--routes", str(routes), *flags],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
        line = self.process.stdout.readline()
        if not line:
            self.stop()
            raise AssertionError("the host did not start")
        self.ready = json.loads(line)
        self.epoch = self.ready["epoch"]
        address, port = self.ready["listen"].split(":")
        self.address = address, int(port)

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        self.process.stdin.close()
        self.process.stdout.close()

    def send(self, data):
        """Write raw connection bytes, half-close, then return the whole reply."""
        with socket.create_connection(self.address, timeout=20) as conn:
            conn.sendall(data)
            conn.shutdown(socket.SHUT_WR)
            reply = b""
            while chunk := conn.recv(65_536):
                reply += chunk
            return reply

    def raw(self, document, token="token-a"):
        if isinstance(document, str):
            document = document.encode("utf-8")
        reply = self.send(token.encode() + b"\n" + document)
        return json.loads(reply) if reply else None

    def call(self, method, params=None, token="token-a", ident="call"):
        request = {"jsonrpc": "2.0", "id": ident, "method": method}
        if params is not None:
            request["params"] = params
        return self.raw(json.dumps(request), token)

    def intent(self, **changes):
        return {
            "profile": DURABLE,
            "epoch": self.epoch,
            "request_id": "case-19",
            "destination": "review",
            "text": "Review this synthetic change.",
            **changes,
        }

    def submit(self, token="token-a", **changes):
        return self.call("task.submit", self.intent(**changes), token)

    def resolve(self, token="token-a", **changes):
        params = {"profile": DURABLE, "epoch": self.epoch, "request_id": "case-19"}
        return self.call("task.resolve", {**params, **changes}, token)

    def read(self, ticket, token="token-a", **changes):
        params = {"profile": DURABLE, "epoch": self.epoch, "ticket": ticket}
        return self.call("task.read", {**params, **changes}, token)


class Case(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(prefix="sins-peer-")
        self.addCleanup(scratch.cleanup)
        self.home = Path(scratch.name)
        self.store = self.home / "store.sqlite3"
        self.routes = self.home / "routes.json"
        self.export(**{"token-a": ("partner-a", "review"), "token-b": ("partner-b", "review")})

    def export(self, **peers):
        entries = {t: {"peer": p, "destination": d} for t, (p, d) in peers.items()}
        staged = self.home / "routes.next"
        staged.write_text(json.dumps({"peers": entries}))
        os.replace(staged, self.routes)

    def serve(self, *flags, store=None):
        host = Host(store or self.store, self.routes, *flags)
        self.addCleanup(host.stop)
        return host

    def audit(self, store=None):
        output = subprocess.run(
            [sys.executable, "-I", str(PEER), "audit"]
            + ["--store", str(store or self.store), "--org", ORG],
            check=True,
            capture_output=True,
        ).stdout
        return json.loads(output)

    def assertRoots(self, count):
        audit = self.audit()
        self.assertEqual((audit["roots"], audit["events"]), (count, count))

    def assertCode(self, reply, code, ident="call"):
        self.assertEqual(set(reply), {"jsonrpc", "id", "error"}, reply)
        self.assertEqual((reply["error"]["code"], reply["id"]), (code, ident))

    def accepted(self, reply, request_id="case-19"):
        result = reply["result"]
        self.assertEqual(set(result), {"epoch", "request_id", "ticket", "status"})
        self.assertEqual((result["request_id"], result["status"]), (request_id, "accepted"))
        self.assertRegex(result["ticket"], r"\A[0-9a-f]{64}\Z")
        return result["ticket"]


class Framing(Case):
    def test_token_line(self):
        self.export(**{"t" * 128: ("partner-a", "review"), "u" * 129: ("partner-a", "review")})
        host = self.serve()
        hello = b'{"jsonrpc":"2.0","id":1,"method":"sins.discover"}'
        self.assertIn(b"result", host.send(b"t" * 128 + b"\n" + hello))
        for prefix in (b"u" * 129 + b"\n", b"\n", b"", b"nobody\n", b"\xff\n", b"t" * 128):
            with self.subTest(prefix=prefix[:8]):
                self.assertEqual(host.send(prefix + hello), REFUSED)

    def test_unknown_token_survives_a_large_document(self):
        host = self.serve()
        self.assertEqual(host.send(b"nobody\n" + b" " * LIMIT), REFUSED)

    def test_document_limit(self):
        host = self.serve()
        request = json.dumps(
            {"jsonrpc": "2.0", "id": "call", "method": "task.submit", "params": host.intent()}
        ).encode()
        self.assertCode(host.raw(request.ljust(LIMIT + 1)), -32600, None)
        self.assertCode(host.raw(request.ljust(LIMIT * 8)), -32600, None)
        self.assertIsNone(host.resolve()["result"])
        self.accepted(host.raw(request.ljust(LIMIT)))

    def test_stops_at_end_of_input(self):
        host = self.serve()
        host.process.stdin.close()
        self.assertEqual(host.process.wait(timeout=10), 0)


class Envelope(Case):
    def test_parse_errors(self):
        host = self.serve()
        documents = (
            b"",
            b"{",
            b"{} {}",
            b"\xff",
            b"\xef\xbb\xbf{}",
            b'{"jsonrpc":"2.0","id":NaN,"method":"sins.discover"}',
            b'{"jsonrpc":"2.0","id":"\\ud800","method":"sins.discover"}',
            b"[" * 200_000,
        )
        for document in documents:
            with self.subTest(document=document[:40]):
                self.assertCode(host.raw(document), -32700, None)

    def test_invalid_envelopes(self):
        host = self.serve()
        cases = (
            ("1", None),
            ("null", None),
            ('"text"', None),
            ("{}", None),
            ('{"id":7,"method":"sins.discover"}', 7),
            ('{"jsonrpc":"1.0","id":7,"method":"sins.discover"}', 7),
            ('{"jsonrpc":2.0,"id":7,"method":"sins.discover"}', 7),
            ('{"jsonrpc":"2.0","id":7}', 7),
            ('{"jsonrpc":"2.0","id":7,"method":1}', 7),
            ('{"jsonrpc":"2.0","id":7,"method":"sins.discover","params":3}', 7),
            ('{"jsonrpc":"2.0","id":7,"method":"sins.discover","params":null}', 7),
            ('{"jsonrpc":"2.0","id":7,"method":"sins.discover","deadline":1}', 7),
            ('{"jsonrpc":"2.0","method":1}', None),
        )
        for document, ident in cases:
            with self.subTest(document=document):
                self.assertCode(host.raw(document), -32600, ident)

    def test_ids(self):
        host = self.serve()
        edge = 2**53 - 1
        for ident in ("a", "", "x" * 128, "é" * 64, 0, -1, edge, -edge):
            with self.subTest(ident=ident):
                reply = host.call("sins.discover", ident=ident)
                self.assertIn("result", reply)
                self.assertEqual(reply["id"], ident)
        refused = ("x" * 129, "é" * 65, edge + 1, -edge - 1, None, 1.5, 1.0, True, [], {})
        for ident in refused:
            with self.subTest(ident=ident):
                self.assertCode(host.call("sins.discover", ident=ident), -32600, None)

    def test_duplicate_members(self):
        host = self.serve()
        params = json.dumps(host.intent())
        repeated = params[:-1] + ',"text":"Other."}'
        escaped = params[:-1] + ',"te\\u0078t":"Other."}'
        cases = (
            (f'{{"jsonrpc":"2.0","id":1,"id":2,"method":"task.submit","params":{params}}}', None),
            (f'{{"jsonrpc":"2.0","id":1,"method":"task.submit","params":{repeated}}}', 1),
            (f'{{"jsonrpc":"2.0","id":1,"method":"task.submit","params":{escaped}}}', 1),
        )
        for document, ident in cases:
            with self.subTest(document=document):
                self.assertCode(host.raw(document), -32600, ident)
        # Only the affected batch entry is invalid.
        hello = '{"jsonrpc":"2.0","id":2,"method":"sins.discover"}'
        first, second = host.raw(f"[{cases[1][0]},{hello}]")
        self.assertCode(first, -32600, 1)
        self.assertIn("result", second)
        host.stop()
        self.assertRoots(0)

    def test_notifications_do_no_work(self):
        host = self.serve()
        note = {"jsonrpc": "2.0", "method": "task.submit", "params": host.intent()}
        self.assertIsNone(host.raw(json.dumps(note)))
        self.assertIsNone(host.raw(json.dumps([note, note])))
        self.assertIsNone(host.raw('{"jsonrpc":"2.0","method":"no.such.method"}'))
        host.stop()
        self.assertRoots(0)

    def test_batches(self):
        host = self.serve()

        def hello(ident):
            return {"jsonrpc": "2.0", "id": ident, "method": "sins.discover"}

        self.assertCode(host.raw("[]"), -32600, None)
        self.assertEqual(len(host.raw(json.dumps([hello(1)]))), 1)
        full = host.raw(json.dumps([hello(i) for i in range(32)]))
        self.assertEqual([reply["id"] for reply in full], list(range(32)))

        submit = {"jsonrpc": "2.0", "method": "task.submit", "params": host.intent()}
        excess = [{**submit, "id": i} for i in range(33)]
        self.assertCode(host.raw(json.dumps(excess)), -32600, None)
        self.assertIsNone(host.resolve()["result"])

        # Entries run in order. A failed entry does not roll back another.
        clash = {**submit, "id": 3, "params": host.intent(text="Other.")}
        note = {**submit, "params": host.intent(request_id="noted")}
        mixed = [{**submit, "id": 1}, 5, note, {**submit, "id": 2}, clash]
        one, scalar, two, three = host.raw(json.dumps(mixed))
        self.assertEqual(self.accepted(one), self.accepted(two))
        self.assertCode(scalar, -32600, None)
        self.assertCode(three, -32002, 3)
        host.stop()
        self.assertRoots(1)


class Operations(Case):
    def test_discovery(self):
        host = self.serve()
        expected = {"epoch": host.epoch, "offers": [{"profile": DURABLE, "role": "receive"}]}
        for params in (None, {}):
            self.assertEqual(host.call("sins.discover", params)["result"], expected)
        self.assertCode(host.call("sins.discover", {"extra": "1"}), -32602)

    def test_methods_and_params(self):
        host = self.serve()
        self.assertCode(host.call("task.cancel", {}), -32601)
        self.assertCode(host.call("Task.Submit", host.intent()), -32601)
        missing = host.intent()
        del missing["epoch"]
        for params in (None, [], missing, host.intent(chair="lead"), host.intent(text=5)):
            with self.subTest(params=params):
                self.assertCode(host.call("task.submit", params), -32602)
        bad_names = ("", " x", "x ", "\u00a0x", "a\nb", "a\x7f", "a\u0085b", "x" * 129, "é" * 65)
        for name in bad_names:
            with self.subTest(name=name):
                self.assertCode(host.submit(request_id=name), -32602)
                self.assertCode(host.submit(destination=name), -32602)
                self.assertCode(host.resolve(request_id=name), -32602)
        for text in ("", " \n\t\u3000", "x" * 65_537, "é" * 32_769):
            with self.subTest(text=text[:5]):
                self.assertCode(host.submit(text=text), -32602)
        for ticket in ("", "0" * 63, "0" * 65, "g" * 64, "0" * 64 + "\n"):
            with self.subTest(ticket=ticket):
                self.assertCode(host.read(ticket), -32602)
        host.stop()
        self.assertRoots(0)

    def test_largest_values(self):
        host = self.serve()
        for name, text in (("n" * 128, "x" * 65_536), ("é" * 64, "é" * 32_768)):
            self.accepted(host.submit(request_id=name, text=text), name)

    def test_same_intent_and_conflicts(self):
        host = self.serve()
        self.assertIsNone(host.resolve()["result"])
        ticket = self.accepted(host.submit())
        self.assertEqual(self.accepted(host.submit()), ticket)
        self.assertEqual(self.accepted(host.resolve()), ticket)
        self.assertEqual(self.accepted(host.read(ticket)), ticket)
        self.assertCode(host.submit(text="Other."), -32002)
        self.assertCode(host.submit(destination="elsewhere"), -32002)
        self.assertCode(host.submit(request_id="new", destination="elsewhere"), -32001)
        self.assertCode(host.read("0" * 64), -32001)
        host.stop()
        self.assertRoots(1)

    def test_profile_and_epoch(self):
        host = self.serve()
        ticket = self.accepted(host.submit())
        for profile in ("task-exchange/2", SESSION, ""):
            self.assertCode(host.submit(profile=profile, request_id="new"), -32004)
            self.assertCode(host.resolve(profile=profile), -32004)
            self.assertCode(host.read(ticket, profile=profile), -32004)
        self.assertCode(host.submit(epoch="log-old", request_id="new"), -32003)
        self.assertCode(host.resolve(epoch="log-old"), -32003)
        self.assertCode(host.read(ticket, epoch="log-old"), -32003)
        host.stop()
        self.assertRoots(1)

    def test_peers_are_isolated(self):
        host = self.serve()
        ticket = self.accepted(host.submit())
        self.assertIsNone(host.resolve("token-b")["result"])
        self.assertEqual(
            host.read(ticket, "token-b")["error"], host.read("0" * 64, "token-b")["error"]
        )
        self.assertCode(host.read(ticket, "token-b"), -32001)
        self.assertNotEqual(self.accepted(host.submit("token-b", text="Other.")), ticket)
        host.stop()
        self.assertRoots(2)

    def test_second_destination_shares_the_peer_scope(self):
        self.export(**{"token-a": ("partner-a", "review"), "token-c": ("partner-a", "audit")})
        host = self.serve()
        ticket = self.accepted(host.submit())
        self.assertCode(host.submit("token-c", destination="audit"), -32002)
        self.assertCode(host.submit("token-c"), -32002)
        self.assertCode(host.submit("token-c", request_id="new"), -32001)
        self.assertCode(host.read(ticket, "token-c"), -32001)
        self.assertCode(host.resolve("token-c"), -32001)
        self.accepted(host.submit("token-c", destination="audit", request_id="new"), "new")
        host.stop()
        self.assertRoots(2)

    def test_replies_hide_private_names(self):
        host = self.serve()
        ticket = self.accepted(host.submit())
        replies = [
            host.submit(),
            host.submit(text="Private text."),
            host.submit(request_id="new", destination="elsewhere"),
            host.read(ticket, "token-b"),
            host.call("private.method", {"secret": "1"}),
        ]
        output = json.dumps(replies)
        hidden = ("partner-a", "review", "elsewhere", "rivate", "secret", "token-", ORG)
        for name in (*hidden, host.ready["senate"], str(self.home)):
            self.assertNotIn(name, output)


class Recovery(Case):
    def test_crash_after_commit(self):
        host = self.serve("--crash-after-commit")
        request = {"jsonrpc": "2.0", "id": 1, "method": "task.submit", "params": host.intent()}
        self.assertEqual(host.send(b"token-a\n" + json.dumps(request).encode()), b"")
        self.assertEqual(host.process.wait(timeout=10), 42)
        self.assertRoots(1)

        again = self.serve()
        self.assertEqual(again.ready["epoch"], host.epoch)
        self.assertEqual(again.ready["senate"], host.ready["senate"])
        ticket = self.accepted(again.resolve())
        self.assertEqual(self.accepted(again.submit()), ticket)
        self.assertEqual(self.accepted(again.read(ticket)), ticket)
        again.stop()
        self.assertRoots(1)

    def test_concurrent_identical_submit(self):
        # Two processes prove that SQLite, not the process lock, picks the winner.
        hosts = [self.serve(), self.serve()]
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            replies = list(pool.map(lambda i: hosts[i % 2].submit(), range(16)))
        self.assertEqual(len({self.accepted(reply) for reply in replies}), 1)
        for host in hosts:
            host.stop()
        self.assertRoots(1)

    def test_concurrent_identical_submit_to_one_host(self):
        host = self.serve()
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            replies = list(pool.map(lambda _: host.submit(), range(16)))
        self.assertEqual(len({self.accepted(reply) for reply in replies}), 1)
        host.stop()
        self.assertRoots(1)

    def test_revocation_and_rotation(self):
        host = self.serve()
        ticket = self.accepted(host.submit())
        self.export(**{"token-b": ("partner-b", "review")})
        for reply in (host.submit(), host.resolve(), host.read(ticket)):
            self.assertCode(reply, -32001, None)
        # A new token for the same peer keeps the operation identity.
        self.export(rotated=("partner-a", "review"))
        self.assertEqual(self.accepted(host.submit("rotated")), ticket)
        self.assertEqual(self.accepted(host.read(ticket, "rotated")), ticket)
        self.routes.write_text("{")
        self.assertCode(host.read(ticket, "rotated"), -32001, None)
        host.stop()
        self.assertRoots(1)

    @unittest.skipUnless(hasattr(os, "mkfifo"), "needs a named pipe")
    def test_revocation_while_a_document_is_open(self):
        host = self.serve()
        request = {"jsonrpc": "2.0", "id": "call", "method": "task.submit"}
        body = json.dumps({**request, "params": host.intent()}).encode()
        live = self.routes.read_bytes()
        self.routes.unlink()
        os.mkfifo(self.routes)
        with socket.create_connection(host.address, timeout=20) as conn:
            conn.sendall(b"token-a\n" + body[:20])
            # Opening the pipe blocks until the host looks up the token, so the
            # connection is admitted before the route is withdrawn.
            self.routes.write_bytes(live)
            self.export()
            conn.sendall(body[20:])
            conn.shutdown(socket.SHUT_WR)
            reply = b"".join(iter(lambda: conn.recv(65_536), b""))
        # The echoed ID shows that the document, not the token line, was refused.
        self.assertCode(json.loads(reply), -32001)
        host.stop()
        self.assertRoots(0)

    def test_epoch_belongs_to_the_store(self):
        first = self.serve()
        ticket = self.accepted(first.submit())
        first.stop()
        again = self.serve()
        self.assertEqual(again.ready["epoch"], first.epoch)
        fresh = self.serve(store=self.home / "fresh.sqlite3")
        self.assertNotEqual(fresh.epoch, first.epoch)
        self.assertCode(fresh.submit(epoch=first.epoch), -32003)
        self.assertCode(fresh.read(ticket), -32001)
        fresh.stop()
        self.assertEqual(self.audit(self.home / "fresh.sqlite3")["roots"], 0)

    def test_sigterm_keeps_accepted_work(self):
        host = self.serve()
        self.accepted(host.submit())
        host.process.send_signal(signal.SIGTERM)
        host.process.wait(timeout=10)
        self.assertRoots(1)

    def test_audit_is_read_only(self):
        host = self.serve()
        self.accepted(host.submit())
        host.stop()
        before = self.store.read_bytes()
        audit = self.audit()
        self.assertEqual(self.audit(), audit)
        self.assertEqual((audit["epoch"], audit["senate"]), (host.epoch, host.ready["senate"]))
        self.assertEqual(self.store.read_bytes(), before)
        missing = self.home / "missing.sqlite3"
        with self.assertRaises(subprocess.CalledProcessError):
            self.audit(missing)
        self.assertFalse(missing.exists())


class Offers(Case):
    def test_memory(self):
        host = self.serve("--memory")
        offers = host.call("sins.discover")["result"]["offers"]
        self.assertEqual(offers, [{"profile": SESSION, "role": "receive"}])
        self.assertCode(host.submit(), -32004)
        ticket = self.accepted(host.submit(profile=SESSION))
        self.assertEqual(self.accepted(host.submit(profile=SESSION)), ticket)
        self.assertEqual(self.accepted(host.read(ticket, profile=SESSION)), ticket)
        host.stop()
        self.assertFalse(self.store.exists())
        self.assertNotEqual(self.serve("--memory").epoch, host.epoch)

    def test_no_offer(self):
        host = self.serve("--no-offer")
        self.assertEqual(host.call("sins.discover")["result"], {"epoch": host.epoch, "offers": []})
        for reply in (host.submit(), host.resolve(), host.read("0" * 64)):
            self.assertCode(reply, -32004)
        host.stop()
        self.assertRoots(0)

    def test_product_version_changes_nothing(self):
        plain = self.serve()
        expected = plain.call("sins.discover")
        ticket = self.accepted(plain.submit())
        plain.stop()
        labelled = self.serve("--product-version", "99.0.0-other")
        self.assertEqual(labelled.call("sins.discover"), expected)
        self.assertEqual(self.accepted(labelled.submit()), ticket)


if __name__ == "__main__":
    unittest.main()
