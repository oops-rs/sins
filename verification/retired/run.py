"""What each published release and this checkout make of the logs of
`tests/retired.rs` after the other one had them (Python 3.11+, offline)."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent / "compat"))
from run import RELEASES, since  # noqa: E402

VERSIONS = dict(RELEASES.values())
LOGS = {  # The version that wrote each log, and its agents.
    "0.5.0": ["lead=alice", "worker=alice", "asker=alice", "desk=alice", "codex-assistant=alice"],
    "0.9.1": ["lead=alice", "runner=alice", "scout=bob"],
}
ISSUER = "0.5.0"  # The last release that issued the older authorizations.


def build(out: Path, version: str | None, fetch: bool) -> Path:
    """Build the probe against one release, or against this checkout."""
    out.mkdir()
    source = f'version = "={version}"' if version else f"path = {json.dumps(str(ROOT))}"
    (out / "Cargo.toml").write_text(
        '[package]\nname = "probe"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n'
        '[workspace]\n[features]\nissuer = []\n[[bin]]\nname = "probe"\n'
        f"path = {json.dumps(str(HERE / 'probe.rs'))}\n"
        f'[dependencies]\nsins = {{ {source}, features = ["host"] }}\nserde_json = "1"\n'
        'tokio = { version = "1", features = ["macros", "rt"] }\n')
    # The checkout's lock pins every dependency. Only SINS itself is replaced.
    shutil.copyfile(ROOT / "Cargo.lock", out / "Cargo.lock")
    if fetch:
        subprocess.run(["cargo", "fetch", "--quiet"], cwd=out, check=True)
    features = ["--features", "issuer"] if version == ISSUER else []
    subprocess.run(["cargo", "build", "--offline", "--quiet", "--target-dir", out / "target",
                    *features], cwd=out, check=True)
    lock = tomllib.loads((out / "Cargo.lock").read_text())
    sins, = [p for p in lock["package"] if p["name"] == "sins"]
    if sins.get("checksum") != VERSIONS.get(version):
        raise RuntimeError(f"expected SINS {version or 'from this checkout'}, got {sins}")
    return out / "target" / "debug" / ("probe.exe" if os.name == "nt" else "probe")


class Log:
    """One of the two logs, in as many copies as needed."""

    def __init__(self, out: Path, name: str):
        self.out, self.name, self.copies = out, name, 0
        fixture = ROOT / "tests" / "retired" / name
        self.sql = fixture.with_name(f"{name}.sql").read_text()
        self.notes = json.loads(fixture.with_name(f"{name}.json").read_text())
        self.rows = self.events(self.copy())
        self.last = self.rows[-1][3]

    def copy(self) -> Path:
        self.copies += 1
        db = self.out / f"{self.name}-{self.copies}.db"
        with sqlite3.connect(db) as conn:
            conn.executescript(self.sql)
        db.with_suffix(".json").write_text(json.dumps(self.notes))
        return db

    def events(self, db: Path) -> list[tuple]:
        with sqlite3.connect(db) as conn:
            return conn.execute("SELECT * FROM events ORDER BY committee, seq").fetchall()

    def probe(self, binary: Path, act: str, db: Path):
        out = subprocess.run([binary, act, db, *LOGS[self.name]], capture_output=True, text=True)
        if out.returncode:
            raise RuntimeError(f"{binary} {act} {db}: {out.stderr}")
        return json.loads(out.stdout)

    def look(self, binary: Path, db: Path) -> dict:
        """The board of the threads that nobody wrote to since, and the permits."""
        rows = self.events(db)
        if rows[:len(self.rows)] != self.rows:
            raise RuntimeError(f"{db}: history was changed")
        written = {row[6] or row[1] for row in rows[len(self.rows):]}
        seen = self.probe(binary, "look", db)
        board = seen["board"]
        if isinstance(board, list):
            board = {t["root"]: t for t in board}
        else:  # The release cannot show it. It must not get better or worse.
            board = {"status": board}
        old = {root: self.undated(t) for root, t in board.items() if root not in written}
        permits = [p for p in seen["permits"] if (p if isinstance(p, int) else p[0]) <= len(self.rows)]
        return {"old": old, "all": board, "permits": permits}

    def undated(self, thread):
        """A thread as shown, whenever and wherever the server judged it: a
        request without a verdict gets one from each server that starts."""
        def value(key, seen):
            if isinstance(seen, dict):
                return {k: value(k, v) for k, v in seen.items()}
            if isinstance(seen, list):
                return [value(key, v) for v in seen]
            new_seq = key in ("seq", "since", "updated") and seen is not None and seen > len(self.rows)
            new_ts = key in ("ts", "since_ts", "last_at") and seen is not None and seen > self.last
            return "new" if new_seq or new_ts else seen
        return value(None, thread)


def expect(what: str, got, want):
    # `False` and 0 compare equal, so compare the JSON.
    if json.dumps(got, sort_keys=True) != json.dumps(want, sort_keys=True):
        raise RuntimeError(f"{what}: {json.dumps(got)}\nexpected {json.dumps(want)}")


def same(what: str, after: dict, before: dict):
    """Every thread that is still as it was is shown as before."""
    expect(what, after["old"], {root: before["old"][root] for root in after["old"]})


def states(board: dict) -> dict:
    """What a board says about each thread, in the words all releases share."""
    shared = ("state", "triage", "escalated_to", "agents", "answered")
    return {root: {key: thread.get(key) for key in shared} for root, thread in board.items()}


def check(version: str | None, there: Path, here: Path, log: Log) -> dict:
    name = f"{version or 'checkout'} on the log of {log.name}"
    before, ours = log.look(there, log.copy()), log.look(here, log.copy())
    decided = {t["root"]: t for t in log.notes["threads"]}
    expect(f"{name}: board here", {r: ours["all"][r] for r in decided}, decided)
    expect(f"{name}: permits here", ours["permits"], [])

    db = log.copy()
    log.probe(here, "work", db)
    after = log.look(there, db)
    same(f"{name}: board there after use here", after, before)
    expect(f"{name}: permits there after use here", after["permits"], before["permits"])

    db = log.copy()
    log.probe(there, "work", db)
    after = log.look(here, db)
    same(f"{name}: board here after use there", after, ours)
    expect(f"{name}: permits here after use there", after["permits"], [])
    seen = {"permits": before["permits"], "kept": len(after["old"])}
    theirs = log.look(there, db)["all"]
    if "status" not in theirs:
        got, want = states(after["all"]), states(theirs)
        seen["differ"] = {r: [got.get(r), want[r]] for r in want if got.get(r) != want[r]}

    if log.name == ISSUER:
        for act in ("dismiss", "rechair"):
            left = []
            for by in (here, there):
                db = log.copy()
                log.probe(by, act, db)
                left.append(log.look(there, db)["permits"])
            expect(f"{name}: permits there after {act} here, not there", *left)
    return seen


def resume(issuer: Path, here: Path, log: Log) -> dict:
    """What is left of each grant in the release that issued it."""
    seen = {}
    for act in ("look", "work", "dismiss", "rechair"):
        left = []
        for by in (here, issuer):
            db = log.copy()
            log.probe(by, act, db)
            left.append(log.probe(issuer, "resume", db))
        expect(f"{ISSUER} after {act} here, not there", *left)
        seen[act] = left[0]
        print(f"PASS {ISSUER} goes on after {act} here", flush=True)
    expect("a grant that nobody ended", set(seen["look"].values()) == {"ok"}, True)
    return seen


def main(out: Path, fetch: bool, only: list[str]):
    versions = [v for v in (*VERSIONS, None) if v is None or not only or v in only]
    with ThreadPoolExecutor(4) as pool:
        jobs = {v: pool.submit(build, out / f"build-{v or 'checkout'}", v, fetch) for v in versions}
        binaries = {v: job.result() for v, job in jobs.items()}
    logs = [Log(out, name) for name in LOGS]
    seen = {}
    for version, binary in binaries.items():
        for log in logs:
            seen[f"{version or 'checkout'} on {log.name}"] = check(version, binary, binaries[None], log)
            print(f"PASS {version or 'checkout'} and the log of {log.name}", flush=True)
    if ISSUER in binaries:
        seen["what is left"] = resume(binaries[ISSUER], binaries[None], logs[0])
    (out / "observed.json").write_text(json.dumps(seen, indent=1) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for the builds and logs")
    parser.add_argument("--fetch", action="store_true", help="fetch published dependencies before building")
    parser.add_argument("--only", nargs="*", default=[], metavar="VERSION", help="only these releases")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir()
    main(output, args.fetch, args.only)
