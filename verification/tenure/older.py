"""What published releases do with the older authorizations 0.5.0 wrote to a log,
what this checkout makes of them afterwards, and what 0.5.0 finds after this
checkout had the log (Python 3.11+, offline)."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent / "compat"))
from run import RELEASES, since  # noqa: E402

VERSIONS = dict(RELEASES.values())
ISSUER = "0.5.0"  # The last release that issued them.


def build(out: Path, version: str | None, fetch: bool) -> Path:
    """Build the probe against one release, or against this checkout."""
    out.mkdir()
    source = f'version = "={version}"' if version else f"path = {json.dumps(str(ROOT))}"
    (out / "Cargo.toml").write_text(
        '[package]\nname = "older"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n'
        '[workspace]\n[features]\nold = []\nissue = []\n[[bin]]\nname = "older"\npath = "older.rs"\n'
        f'[dependencies]\nsins = {{ {source}, features = ["host"] }}\nserde_json = "1"\n'
        'tokio = { version = "1", features = ["macros", "rt"] }\n')
    shutil.copyfile(HERE / "older.rs", out / "older.rs")
    # The checkout's lock pins every dependency. Only SINS itself is replaced.
    shutil.copyfile(ROOT / "Cargo.lock", out / "Cargo.lock")
    if fetch:
        subprocess.run(["cargo", "fetch", "--quiet"], cwd=out, check=True)
    features = [] if since(version, "0.6.0") else [
        "--features", "old,issue" if version == ISSUER else "old"]
    subprocess.run(["cargo", "build", "--offline", "--quiet", "--target-dir", out / "target",
                    *features], cwd=out, check=True)
    lock = tomllib.loads((out / "Cargo.lock").read_text())
    sins, = [p for p in lock["package"] if p["name"] == "sins"]
    if sins.get("checksum") != VERSIONS.get(version):
        raise RuntimeError(f"expected SINS {version or 'from this checkout'}, got {sins}")
    return out / "target" / "debug" / ("older.exe" if os.name == "nt" else "older")


def probe(binary: Path, act: str, store: Path) -> dict:
    return json.loads(subprocess.check_output([binary, act, store]))


def expected(version: str | None, store: str, act: str) -> tuple[dict, dict]:
    """What the release answers, and what this checkout answers afterwards."""
    personal = since(version, "0.4.0")  # Earlier releases have no personal grants.
    live = store == "same"
    bound = 500 if version == "0.4.0" else live and personal
    there = {"permit root": bound, "permit child": bound, "permit plain_root": live and personal}
    if act == "read":
        there["delegate root"] = 403 if bound is False else 500 if bound == 500 else "ok"
        # After the Chair returned, 0.4.0 refuses before it reads the reservation.
        if not live:
            there["delegate root"] = 403
        there["delegate plain_root"] = "ok" if live and personal else 403
        there["note"] = "ok"
    # Only releases with personal grants retire them when a session is dismissed.
    retired = act == "dismiss" or act == "reappoint" and personal
    ended = not live or act == "rechair"
    current = not retired and not ended
    # Releases without personal grants take a root nobody has started for an
    # undecided request, and the Speaker's triage suspends it.
    idle = current and personal
    after = {
        "listed bound": not retired, "listed plain": not retired, "listed revoked": False,
        "permit root": current, "permit child": current, "permit plain_root": idle,
        "permit revoked_root": False, "permit approved_child": not ended,
        "delegate plain_root": "ok" if idle else 403,
        "delegate approved": 403 if ended else "ok",
    }
    return there, after


def check(version: str | None, store: str, act: str, there: dict, after: dict):
    for seen, want in zip((there, after), expected(version, store, act)):
        got = {key: seen.get(key) for key in want}
        # `False` and 0 compare equal, so compare the JSON.
        if json.dumps(got) != json.dumps(want) or not seen["complete"]:
            raise RuntimeError(f"{version or 'checkout'} {store} {act}: {seen}, expected {want}")
    if after["events"] < there["events"]:
        raise RuntimeError("history was lost")


def main(out: Path, fetch: bool):
    seed = out / "stores"
    seed.mkdir()
    with ThreadPoolExecutor(3) as pool:
        jobs = {v: pool.submit(build, out / f"build-{v or 'checkout'}", v, fetch)
                for v in (*VERSIONS, None)}
        binaries = {v: job.result() for v, job in jobs.items()}
    record = {s: probe(binaries[ISSUER], "seed", seed / f"{s}.db") for s in ("same", "returned")}
    (seed / "grants.json").write_text(json.dumps(record, indent=1) + "\n")
    seen = {}
    for version, binary in binaries.items():
        name = version or "checkout"
        for store, act in [("same", "read"), ("returned", "read"), ("same", "dismiss"),
                           ("same", "reappoint"), ("same", "rechair")]:
            case = out / f"{name}-{store}-{act}"
            shutil.copytree(seed, case)
            db = case / f"{store}.db"
            then = probe(binary, act, db)
            after = probe(binaries[None], "after", db)
            seen[case.name] = {"there": then, "after": after}
            (out / "observed.json").write_text(json.dumps(seen, indent=1) + "\n")
            check(version, store, act, then, after)
            print(f"PASS {name}: {act} {store}.db", flush=True)
    # Back to 0.5.0 after this checkout has read and written the log, the switch off.
    case = out / "rollback"
    shutil.copytree(seed, case)
    probe(binaries[None], "read", case / "same.db")
    back = probe(binaries[ISSUER], "resume", case / "same.db")
    want = {"permit root": True, "permit child": True, "permit plain_root": True,
            "permit revoked_root": False, "permit approved_child": True, "dispatch bound": "ok",
            "dispatch plain": "ok", "delegate approved": "ok", "proxy approves": "ok"}
    if {key: back.get(key) for key in want} != want:
        raise RuntimeError(f"rollback: {back}, expected {want}")
    print(f"PASS checkout: back to {ISSUER}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for the builds and logs")
    parser.add_argument("--fetch", action="store_true", help="fetch published dependencies before building")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir()
    main(output, args.fetch)
