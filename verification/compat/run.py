"""Offline storage and SDK compatibility lab (Python 3.11+)."""
import argparse
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SHA = "4575bb819f1d3f85b36728c8a505f5764f2d2c684d4a0819fce10d78961aa0db"


def candidate_version() -> str:
    return tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]


def build(parent: Path, candidate: bool) -> Path:
    """Build one independent consumer, returning its absolute binary path."""
    out = parent.resolve() / ("candidate" if candidate else "published")
    out.mkdir()
    manifest = (HERE / "Cargo.toml.in").read_text()
    if candidate:
        manifest = manifest.replace('version = "=0.1.0"', f'path = {json.dumps(str(ROOT))}')
    (out / "Cargo.toml").write_text(manifest)
    shutil.copyfile(HERE / "baseline.lock", out / "Cargo.lock")
    shutil.copyfile(HERE / "probe.rs", out / "probe.rs")
    env = dict(os.environ, CARGO_TARGET_DIR=str(out / "target"), CARGO_NET_OFFLINE="true")
    if candidate:
        # Only the scratch copy may update when the local manifest changes.
        subprocess.run(["cargo", "tree", "--offline", "--depth", "1"],
                       env=env, cwd=out, check=True)
    lock = tomllib.loads((out / "Cargo.lock").read_text())
    package, = [p for p in lock["package"] if p["name"] == "sins"]
    if candidate:
        if "source" in package or package["version"] != candidate_version():
            raise RuntimeError("expected the local checkout")
    elif (package.get("checksum") != SHA or package["version"] != "0.1.0"
          or package.get("source") != "registry+https://github.com/rust-lang/crates.io-index"):
        raise RuntimeError("published baseline mismatch")
    subprocess.run(["cargo", "build", "--locked", "--offline", "--quiet"],
                   cwd=out, env=env, check=True)
    return out / "target" / "debug" / ("probe.exe" if os.name == "nt" else "probe")


def exercise(root: Path, binaries):
    local = subprocess.check_output([binaries["candidate"], "legacy"], cwd=root)
    if json.loads(local).get("version") != candidate_version():
        raise RuntimeError("candidate binary does not report the local package version")
    legacy = subprocess.check_output([binaries["published"], "legacy"], cwd=root)
    me = json.loads(legacy)
    if me.get("version") != "0.1.0" or "offers" in me or "profiles" in me:
        raise RuntimeError("unexpected published Me shape")
    (root / "legacy-me.json").write_bytes(legacy)
    for writer, first in binaries.items():
        memory = root / f"memory-{writer}"
        memory.mkdir()
        subprocess.run([first, "memory"], cwd=memory, check=True)
        for reader, second in binaries.items():
            case = root / f"{writer}-{reader}"
            case.mkdir()
            for prog, phase in [(first, "grant"), (second, "withdraw"), (first, "check-withdrawal")]:
                subprocess.run([prog, phase], cwd=case, check=True)
            for prog, phase in [(first, "seed"), (second, "extend"), (first, "verify")]:
                subprocess.run([prog, phase], cwd=case, check=True)
            print(f"PASS {writer} -> {reader} -> {writer}", flush=True)

            # The same verifier must fail when the retained task receipt changes.
            receipt = case / "ticket.json"
            original = receipt.read_bytes()
            altered = json.loads(original)
            altered["root"] = 0
            receipt.write_text(json.dumps(altered))
            rejected = subprocess.run([first, "verify"], cwd=case, capture_output=True)
            receipt.write_bytes(original)
            if not rejected.returncode or b"assertion" not in rejected.stderr:
                raise RuntimeError("modified task locator did not trip the assertion")
            subprocess.run([first, "verify"], cwd=case, check=True)

            # Unrecognized schema must be rejected before any logical database change.
            db = case / "log.db"
            conn = sqlite3.connect(db)
            try:
                conn.execute("PRAGMA user_version = 2147483647")
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                conn.close()
            before = db.read_bytes()
            for binary in dict.fromkeys((first, second)):
                subprocess.run([binary, "future"], cwd=case, check=True)
                if db.read_bytes() != before or Path(str(db) + "-wal").exists():
                    raise RuntimeError("future database was modified")
            print(f"PASS {writer} -> {reader} locator and future-schema controls", flush=True)


def run(root: Path):
    exercise(root, {"published": build(root, False), "candidate": build(root, True)})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="new directory to retain fixtures and binaries")
    output = parser.parse_args().output
    if output:
        output.mkdir()
        run(output)
    else:
        with tempfile.TemporaryDirectory(prefix="sins-compat-") as scratch:
            run(Path(scratch))
