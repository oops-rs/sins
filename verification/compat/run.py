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
RELEASES = {
    "published": ("0.1.0", "4575bb819f1d3f85b36728c8a505f5764f2d2c684d4a0819fce10d78961aa0db"),
    "published-0.2.0": ("0.2.0", "e9d8d02ec8fa696490b3bfcba451cda58431e150c04d0ed7748cd1d2a72bf244"),
    "published-0.3.0": ("0.3.0", "f3b8a55aaf7cd627e23dab149dd66d9ef112a1ab632217927bab12d3a6b373de"),
    "published-0.4.0": ("0.4.0", "5fa1fe87a3fa692bdda542d03032971de2ce6d144dbcba51f68a36914ac4c340"),
    "published-0.5.0": ("0.5.0", "fd906deb1ed686a3a756c5770cddf776ec2bb5748f162b9cfc43f6bee0b061de"),
    "published-0.6.0": ("0.6.0", "9c0beb612f13e7f90d1231a25e3514e2469a937d1074256e32fa21478298edf8"),
    "published-0.6.1": ("0.6.1", "98cc7594a416b4ef0f6a89a2f3b4b825925dd7b56290b3a9cc9902b9c6387891"),
    "published-0.6.2": ("0.6.2", "1d8c358e5b0b02c781e70d2e4b1b14a986cc4ae74cbd78a63f88b3853b2631d7"),
    "published-0.7.0": ("0.7.0", "a16b71ecc20640f902454b32d11f2e343712df312751dab759587907a408bd17"),
    "published-0.7.1": ("0.7.1", "c912a3f31469055a7d95e45cb7a611675d677a581312631f8111ed09eae9d246"),
    "published-0.8.0": ("0.8.0", "4ae66138277e5fb8fcca1ca586180d26d6b68faccf99e846b217449a5d5cecc1"),
    "published-0.8.1": ("0.8.1", "6ab5033750b2b0a6b4f9cd3b834509e39d151d533b123f2531c5e655d127f077"),
    "published-0.9.0": ("0.9.0", "6232bf998071a75a7a90b7e3c5edb8eeaf98308f4f83021753de1e94698ebec4"),
    "published-0.9.1": ("0.9.1", "e5329ca89abe006c82814e3b6db80ab8437506120bf80a7fb3ef2cc4622c7602"),
}


def since(version: str | None, first: str) -> bool:
    """Whether this is release `first` or later. `None` is the checkout."""
    return version is None or [int(n) for n in version.split(".")] >= [int(n) for n in first.split(".")]


def candidate_version() -> str:
    return tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]


def prepare(out: Path, name: str):
    out.mkdir()
    manifest = (HERE / "Cargo.toml.in").read_text()
    lock = (HERE / "baseline.lock").read_text()
    if name == "candidate":
        manifest = manifest.replace('version = "=0.1.0"', f'path = {json.dumps(str(ROOT))}')
    else:
        # These releases use the same embedded dependency graph.
        version, checksum = RELEASES[name]
        manifest = manifest.replace('version = "=0.1.0"', f'version = "={version}"')
        lock = lock.replace('name = "sins"\nversion = "0.1.0"',
                            f'name = "sins"\nversion = "{version}"')
        lock = lock.replace(RELEASES["published"][1], checksum)
    (out / "Cargo.toml").write_text(manifest)
    (out / "Cargo.lock").write_text(lock)
    shutil.copyfile(HERE / "probe.rs", out / "probe.rs")


def build(parent: Path, name: str, fetch: bool) -> Path:
    """Build one independent consumer, returning its absolute binary path."""
    out = parent.resolve() / name
    prepare(out, name)
    env = dict(os.environ, CARGO_TARGET_DIR=str(out / "target"), CARGO_NET_OFFLINE="true")
    if name == "candidate":
        # Only the scratch copy may update when the local manifest changes.
        subprocess.run(["cargo", "tree", "--offline", "--depth", "1"],
                       env=env, cwd=out, check=True)
    lock = tomllib.loads((out / "Cargo.lock").read_text())
    package, = [p for p in lock["package"] if p["name"] == "sins"]
    if name == "candidate":
        if "source" in package or package["version"] != candidate_version():
            raise RuntimeError("expected the local checkout")
    else:
        version, checksum = RELEASES[name]
        if (package.get("checksum") != checksum or package["version"] != version
                or package.get("source") != "registry+https://github.com/rust-lang/crates.io-index"):
            raise RuntimeError(f"published baseline mismatch for {version}")
        if fetch:
            subprocess.run(["cargo", "+stable", "fetch", "--locked"], cwd=out, check=True)
    subprocess.run(["cargo", "build", "--locked", "--offline", "--quiet"],
                   cwd=out, env=env, check=True)
    return out / "target" / "debug" / ("probe.exe" if os.name == "nt" else "probe")


def exercise(root: Path, binaries):
    for name, binary in binaries.items():
        raw = subprocess.check_output([binary, "legacy"], cwd=root)
        me = json.loads(raw)
        if name == "candidate":
            if me.get("version") != candidate_version():
                raise RuntimeError("candidate binary does not report the local package version")
            continue
        version, _ = RELEASES[name]
        if me.get("version") != version or "offers" in me or "profiles" in me:
            raise RuntimeError(f"unexpected {version} Me shape")
        suffix = "" if name == "published" else f"-{version}"
        (root / f"legacy-me{suffix}.json").write_bytes(raw)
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
            for locale in ("en", "zh"):
                triage = json.loads((case / f"seat-{locale}.json").read_bytes())
                if ("seat_grants" in triage) != (writer not in {"published", "published-0.2.0"}):
                    raise RuntimeError(f"unexpected triage shape from {writer}")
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


def run(root: Path, fetch: bool = False):
    exercise(root, {name: build(root, name, fetch) for name in (*RELEASES, "candidate")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="new directory to retain fixtures and binaries")
    parser.add_argument("--fetch", action="store_true", help="fetch locked published dependencies before building")
    args = parser.parse_args()
    output = args.output
    if output:
        output.mkdir()
        run(output, args.fetch)
    else:
        with tempfile.TemporaryDirectory(prefix="sins-compat-") as scratch:
            run(Path(scratch), args.fetch)
