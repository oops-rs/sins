"""What published releases do with a log that holds an appointed chair, the work
it assigned and the requests its secretary handed it, and what this checkout
makes of it afterwards. The checkout writes one log, and each release that knows
appointments writes its own (Python 3.11+, offline)."""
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
FIRST = "0.6.0"  # The first release with appointments.


def build(out: Path, version: str | None, fetch: bool) -> Path:
    """Build the probe against one release, or against this checkout."""
    out.mkdir()
    source = f'version = "={version}"' if version else f"path = {json.dumps(str(ROOT))}"
    (out / "Cargo.toml").write_text(
        '[package]\nname = "probe"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n'
        '[workspace]\n[features]\nold = []\n[[bin]]\nname = "probe"\npath = "probe.rs"\n'
        f'[dependencies]\nsins = {{ {source}, features = ["assembly"] }}\nserde_json = "1"\n'
        'tokio = { version = "1", features = ["macros", "rt"] }\n')
    shutil.copyfile(HERE / "probe.rs", out / "probe.rs")
    # The checkout's lock pins every dependency. Only SINS itself is replaced.
    shutil.copyfile(ROOT / "Cargo.lock", out / "Cargo.lock")
    if fetch:
        subprocess.run(["cargo", "fetch", "--quiet"], cwd=out, check=True)
    features = [] if since(version, FIRST) else ["--features", "old"]
    subprocess.run(["cargo", "build", "--offline", "--quiet", "--target-dir", out / "target",
                    *features], cwd=out, check=True)
    lock = tomllib.loads((out / "Cargo.lock").read_text())
    sins, = [p for p in lock["package"] if p["name"] == "sins"]
    if sins.get("checksum") != VERSIONS.get(version):
        raise RuntimeError(f"expected SINS {version or 'from this checkout'}, got {sins}")
    return out / "target" / "debug" / ("probe.exe" if os.name == "nt" else "probe")


def probe(binary: Path, act: str, case: Path) -> dict:
    return json.loads(subprocess.check_output([binary, act, case]))


def expected(version: str | None, act: str) -> tuple[dict, dict]:
    """What the release sees, and what this checkout sees afterwards."""
    new = since(version, FIRST)
    there = {"kept": True, "authorized": new, "permit": new, "decodes view": new,
             "permit accepted": new, "permit waiting": False,
             "permit crossing": False}
    if act == "use":
        # A retry must return the first receipt or be refused, never file twice.
        there |= {"retry": True if new else 409, "handed retry": True if new else 409, "new work stamped": new, "child": 403}
    if act == "rechair":
        # Appointments protect a chair. A release that does not
        # know of appointments ends the term by naming someone else.
        there |= {"name worker": 400 if new else "ok", "name lead": "ok"}
    ended = act == "rechair" and not new
    return there, {"kept": True, "authorized": True, "permit": not ended, "decodes view": True,
                   "permit accepted": not ended, "permit waiting": False, "secretary": True,
                   "permit crossing": False, "accept": 400 if ended else "ok",
                   "accept crossing": 400 if ended else "ok"}


def check(name: str, act: str, seen: tuple[dict, dict], want: tuple[dict, dict]):
    for got, need in zip(seen, want):
        # `True` and 1 compare equal, so compare the JSON.
        picked = {key: got.get(key) for key in need}
        if json.dumps(picked) != json.dumps(need):
            raise RuntimeError(f"{name} {act}: {got}, expected {need}")
    if seen[1]["events"] < seen[0]["events"]:
        raise RuntimeError("history was lost")


def main(out: Path, fetch: bool):
    with ThreadPoolExecutor(3) as pool:
        jobs = {v: pool.submit(build, out / f"build-{v or 'checkout'}", v, fetch)
                for v in (*VERSIONS, None)}
        binaries = {v: job.result() for v, job in jobs.items()}
    seeds = {v: out / f"seed-{v or 'checkout'}" for v in binaries if since(v, FIRST)}
    for version, seed in seeds.items():
        seed.mkdir()
        probe(binaries[version], "seed", seed)
    # Every version opens the checkout's log, and a release also its own.
    pairs = [(v, None) for v in binaries] + [(v, v) for v in seeds if v]
    observed, failed = {}, []
    for version, writer in pairs:
        binary, seed = binaries[version], seeds[writer]
        name = f"{version or 'checkout'}{'-own' if writer else ''}"
        for act in ("read", "use", "rechair"):
            case = out / f"{name}-{act}"
            shutil.copytree(seed, case)
            seen = probe(binary, act, case), probe(binaries[None], "accept", case)
            observed[case.name] = {"there": seen[0], "after": seen[1]}
            (out / "observed.json").write_text(json.dumps(observed, indent=1) + "\n")
            try:
                check(name, act, seen, expected(version, act))
                print(f"PASS {name}: {act}", flush=True)
            except RuntimeError as error:
                failed.append(str(error))
                print(f"FAIL {error}", flush=True)
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for the builds and logs")
    parser.add_argument("--fetch", action="store_true", help="fetch published dependencies before building")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir()
    main(output, args.fetch)
