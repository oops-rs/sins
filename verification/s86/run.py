"""Compare SINS variants through the packaged crate. Python 3.11+, stdlib only.

    python3 -I verification/s86/run.py --out DIR --steps prepare test replay package
    python3 -I verification/s86/run.py --out DIR --steps bench report

Run `bench` alone: it is the only timed step. DIR keeps every source export,
build, log and raw sample. Nothing is written to the checkout.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
import tarfile
import time

HERE = Path(__file__).resolve().parent
VARIANTS = {
    "O": "a823f36cda5f03aa4a8cdc9c58c0ad8c4970c3d7",
    "A": "feat/s86-query",
    "B": "feat/s86-tenure",
    "AB": "feat/s86-candidate",
}
# A feature is enabled only when the exported source has the matching API.
FEATURES = {"query": ("src/engine/hub/personal_api.rs", "pub async fn list_grants("),
            "tenure": ("src/engine/hub/personal_api.rs", "pub async fn issue_tenure_grant(")}
# Tests per feature, and the benchmark modes that need one.
FEATURE_TESTS = {"query": 2, "tenure": 16}
MODES = {"ordinary": None, "personal": None, "tenure": "tenure", "list": "query"}
# Variants that must rebuild the writer after an uncertain chair change.
# The others must fail that test, which shows that the test can detect it.
CHAIR_FIX = {"B", "AB"}
MATRIX_TESTS = 12
LIBRARY = ["src", "Cargo.toml", "Cargo.lock"]
JOBS = 6
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("CARGO_", "RUST"))}
ENV["CARGO_NET_OFFLINE"] = "true"


class Failed(Exception):
    pass


def sh(*args, log=None, **kw):
    kw.setdefault("env", ENV)
    done = subprocess.run([str(a) for a in args], capture_output=True, text=True,
                          stdin=subprocess.DEVNULL, **kw)
    if log:
        log.write_text(done.stdout + done.stderr)
    if done.returncode:
        raise Failed(f"{' '.join(map(str, args))}: exit {done.returncode}\n{done.stderr[-3000:]}")
    return done.stdout


def git(repo, *args):
    return sh("git", "-C", repo, *args).strip()


def save(out, name, value):
    (out / "raw").mkdir(exist_ok=True)
    (out / "raw" / f"{name}.json").write_text(json.dumps(value, indent=1, sort_keys=True))


def load(out, name, default=None):
    path = out / "raw" / f"{name}.json"
    return json.loads(path.read_text()) if path.exists() else default


def each(items, work, limit):
    """Run work for every item, `limit` at a time, and keep the order."""
    with ThreadPoolExecutor(limit) as pool:
        return dict(zip(items, pool.map(work, items)))


def store_methods(text, start):
    body = text[text.index(start):]
    return set(re.findall(r"^    (?:async )?fn (\w+)", body[:body.index("\n}\n")], re.M))


def prepare(out, repo, names):
    base = git(repo, "rev-parse", VARIANTS["O"] + "^{commit}")
    info = load(out, "variants", {})

    def one(name):
        try:
            sha = git(repo, "rev-parse", "--verify", VARIANTS[name] + "^{commit}")
        except Failed:
            return {"status": "no branch yet"}
        if name != "O" and not git(repo, "diff", "--name-only", base, sha, "--", *LIBRARY):
            return {"status": "no change yet", "sha": sha}
        root = out / name
        if root.exists():
            if info.get(name, {}).get("sha") == sha and info[name].get("status") == "ready":
                shutil.rmtree(root / "kernel/verification", ignore_errors=True)
            else:
                shutil.rmtree(root)
        root.mkdir(exist_ok=True)
        source, kernel, target = root / "source", root / "kernel", root / "target"
        if not source.exists():
            source.mkdir()
            archive = root / "source.tar"
            git(repo, "archive", "-o", archive, sha)
            with tarfile.open(archive) as tar:
                tar.extractall(source, filter="data")
            sh("cargo", "package", "--locked", "--no-verify", "--target-dir", target, cwd=source)
            crate, = (target / "package").glob("*.crate")
            with tarfile.open(crate) as tar:
                tar.extractall(root / "unpacked", filter="data")
            unpacked, = (root / "unpacked").iterdir()
            unpacked.rename(kernel)
        # Build outside the checkout so a missing file cannot fall back to it.
        app = kernel / "verification/s86"
        shutil.copytree(HERE, app, ignore=shutil.ignore_patterns("target", "*.md", "run.py"))
        store = (kernel / "src/storage/store.rs").read_text()
        missing = (store_methods(store, "pub trait LogStore") - {"receipt_support"}
                   - store_methods((app / "src/probe.rs").read_text(), "impl LogStore for Probe"))
        if missing:
            raise Failed(f"{name}: the probe does not forward {sorted(missing)}")
        features = [f for f, (path, text) in FEATURES.items() if text in (kernel / path).read_text()]
        # The lockfile names the library version of O. Only that line may differ.
        version = re.search(r'^version = "(.+)"$', (kernel / "Cargo.toml").read_text(), re.M)[1]
        lock = app / "Cargo.lock"
        text, changed = re.subn(r'(name = "sins"\nversion = )".+"', rf'\1"{version}"', lock.read_text())
        if changed != 1:
            raise Failed(f"{name}: expected one sins entry in the lockfile, found {changed}")
        lock.write_text(text)
        manifest = app / "Cargo.toml"
        found = sh("cargo", "pkgid", "--locked", "--manifest-path", manifest, "-p", "sins")
        if str(kernel.resolve()) not in found:
            raise Failed(f"{name} resolved {found}")
        jobs = max(1, JOBS // len(names))
        common = ["--locked", "-j", jobs, "--manifest-path", manifest, "--target-dir", target,
                  "--message-format", "json-render-diagnostics"]
        if features:
            common += ["--features", ",".join(features)]
        tests = sh("nice", "-n", "10", "cargo", "test", "--no-run", *common, log=root / "test-build.log")
        bins = sh("nice", "-n", "10", "cargo", "build", "--release", "--bins", *common,
                  log=root / "release-build.log")
        exe = {}
        for kind, text in (("test", tests), ("bin", bins)):
            for line in text.splitlines():
                item = json.loads(line)
                if item.get("executable") and item["target"]["kind"] == [kind]:
                    exe[item["target"]["name"]] = item["executable"]
        return {"status": "ready", "sha": sha, "features": features, "exe": exe}

    info.update(each(names, one, len(names)))
    save(out, "variants", info)
    save(out, "host", {
        "platform": platform.platform(), "machine": platform.machine(), "cpus": os.cpu_count(),
        "cpu": sh("sysctl", "-n", "machdep.cpu.brand_string").strip() if platform.system() == "Darwin" else "",
        "rustc": sh("rustc", "-vV"), "cargo": sh("cargo", "-V").strip(), "python": platform.python_version()})
    for name in names:
        print(name, info[name]["status"], info[name].get("sha", "")[:7], info[name].get("features", ""))


def ready(out, names):
    info = load(out, "variants", {})
    return {n: info[n] for n in names if info.get(n, {}).get("status") == "ready"}


def test(out, names):
    jobs = []
    for name, v in ready(out, names).items():
        jobs += [(name, "matrix memory", [v["exe"]["matrix"], "memory::"], MATRIX_TESTS, True),
                 (name, "matrix sqlite", [v["exe"]["matrix"], "sqlite::"], MATRIX_TESTS, True),
                 (name, "service", [v["exe"]["service"]], 2, True),
                 (name, "chair recovery", [v["exe"]["chair_recovery"]], 2, name in CHAIR_FIX)]
        jobs += [(name, f, [v["exe"][f]], FEATURE_TESTS[f], True) for f in v["features"]]

    def one(index):
        name, group, command, count, passes = jobs[index]
        log = out / name / f"test-{group.replace(' ', '-')}.log"
        with log.open("w") as sink:
            try:
                code = subprocess.run(command, stdout=sink, stderr=subprocess.STDOUT, timeout=60,
                                      stdin=subprocess.DEVNULL, env=ENV).returncode
            except subprocess.TimeoutExpired:
                code = "timeout"
        text = log.read_text()
        ok, bad = (len(re.findall(rf"^test \S+ \.\.\. {r}$", text, re.M)) for r in ("ok", "FAILED"))
        want = (count, 0) if passes else (0, count)
        good = (ok, bad) == want and (code == 0) == passes and code != "timeout"
        if not passes:
            good = good and text.count("stale chair") >= count
        return {"variant": name, "group": group, "passed": ok, "failed": bad, "exit": code,
                "expected": "pass" if passes else "fail", "as_expected": good, "log": str(log)}

    results = list(each(range(len(jobs)), one, 6).values())
    save(out, "tests", results)
    for r in results:
        print("ok " if r["as_expected"] else "BAD", r["variant"], r["group"],
              f"{r['passed']} passed, {r['failed']} failed, expected {r['expected']}")
    return all(r["as_expected"] for r in results)


def replay(out, names):
    variants = ready(out, ["O", *names])
    chains = [("O", "O", "O")]
    for n in variants:
        if n != "O":
            chains += [("O", n, "O", n), (n, "O", n)]
            if "tenure" in variants[n]["features"]:
                chains.append(("bound", n, "O", n))

    def one(chain):
        folder = out / "replay" / "-".join(chain)
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)
        steps = ["write"] + ["check"] * (len(chain) - 1)
        if chain[0] == "bound":
            chain, steps = chain[1:], ["bind", "downgrade", "upgrade"]
        for i, (name, step) in enumerate(zip(chain, steps)):
            try:
                sh(variants[name]["exe"]["replay"], step, folder, timeout=60)
            except (Failed, subprocess.TimeoutExpired) as e:
                return f"{step} by {name} (step {i + 1}): {e}"
        return "ok"

    results = each(chains, one, 6)
    save(out, "replay", {" > ".join(c): r for c, r in results.items()})
    for chain, r in results.items():
        print(" > ".join(chain), r)
    return all(r == "ok" for r in results.values())


def timed(command):
    before = os.getloadavg()[0]
    child = subprocess.Popen(command, stdout=subprocess.PIPE, stdin=subprocess.DEVNULL, env=ENV)
    text = child.stdout.read()
    _, code, usage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(code)
    if child.returncode:
        raise Failed(f"{command}: exit {child.returncode}")
    unit = 1 if platform.system() == "Darwin" else 1024
    return dict(json.loads(text), load1_before=before, peak_rss_bytes=usage.ru_maxrss * unit)


def bench(out, names, samples, runs):
    variants = ready(out, names)
    # O2 is the same binary as O. Its distance from O is the noise floor.
    exe = {n: v["exe"]["bench"] for n, v in variants.items()}
    if "O" in exe:
        exe["O2"] = exe["O"]
    order = list(exe)
    cases = [(m, s) for m in MODES for s in ("memory", "sqlite")]
    timings, counts, began = [], [], time.time()

    def has(name, mode):
        return MODES[mode] is None or MODES[mode] in variants[name.replace("2", "")]["features"]

    load_before = os.getloadavg()
    for run in range(runs):
        turn = order[run % len(order):] + order[:run % len(order)]
        if run % 2:
            turn.reverse()
        for mode, store in cases:
            for name in turn:
                if has(name, mode):
                    row = timed([exe[name], mode, store, str(samples), "time"])
                    timings.append(dict(row, variant=name, run=run))
    load_after = os.getloadavg()
    for name in order:
        for mode, store in cases:
            if name != "O2" and has(name, mode):
                counts.append(dict(timed([exe[name], mode, store, "50", "count"]), variant=name))
    save(out, "bench", {"timings": timings, "counts": counts, "runs": runs, "samples": samples,
                        "loadavg_before": load_before, "loadavg_after": load_after,
                        "started": began, "seconds": time.time() - began})
    print(f"{len(timings)} timed processes in {time.time() - began:.0f} s, "
          f"load {load_before[0]:.1f} before, {load_after[0]:.1f} after")
    return True


def package(out, names):
    variants = ready(out, ["O", *names])

    def tree(name, *args):
        source = out / name / "source"
        text = sh("cargo", "tree", "--locked", "--prefix", "none", "-e", "normal,build",
                  "--format", "{p} [{f}]", *args, cwd=source)
        # A new version of the library itself is not a dependency change.
        lines = {re.sub(r"^sins v\S+", "sins", line).replace(" (*)", "").replace(str(source.resolve()), "SOURCE")
                 for line in text.splitlines() if line}
        return sorted(lines)

    def one(name):
        source = out / name / "source"
        graphs = {"standalone": tree(name, "--manifest-path", "verification/standalone/Cargo.toml"),
                  "memory_only": tree(name, "--no-default-features", "--features", "memory")}
        env = dict(ENV, CARGO_BUILD_JOBS=str(max(1, JOBS // len(variants))))
        began = time.time()
        try:
            sh("nice", "-n", "10", "bash", ".github/scripts/check-package.sh", cwd=source, env=env,
               log=out / name / "check-package.log")
            result = "ok"
        except Failed as e:
            result = str(e)
        text = (out / name / "check-package.log").read_text()
        return {"check_package": result, "seconds": round(time.time() - began),
                "tests_passed": sum(map(int, re.findall(r"test result: ok\. (\d+) passed", text))), **graphs}

    results = each(list(variants), one, len(variants))
    for name, r in results.items():
        for graph in ("standalone", "memory_only"):
            r[f"{graph}_same_as_O"] = r[graph] == results["O"][graph]
        r["memory_only_has_sqlite"] = any("rusqlite" in line for line in r["memory_only"])
        print(name, r["check_package"], f"{r['tests_passed']} tests", f"{r['seconds']} s",
              "graphs unchanged" if r["standalone_same_as_O"] and r["memory_only_same_as_O"] else "GRAPH CHANGED")
    save(out, "package", results)
    return all(r["check_package"] == "ok" and r["standalone_same_as_O"] and r["memory_only_same_as_O"]
               and not r["memory_only_has_sqlite"] for r in results.values())


def quantile(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))]


def spread(values, digits=0):
    mid, low, high = statistics.median(values), min(values), max(values)
    return f"{mid:.{digits}f} [{low:.{digits}f}–{high:.{digits}f}]"


def report(out):
    host, variants = load(out, "host"), load(out, "variants")
    lines = ["# S8.6.4 results", "", f"Host: {host['cpu']}, {host['cpus']} CPUs, {host['platform']}. "
             f"{host['rustc'].splitlines()[0]}. Consumer built against each packaged crate.", "",
             "## Variants", "", "|Variant|Commit|Status|Variant checks|", "|---|---|---|---|"]
    for n, v in variants.items():
        lines.append(f"|{n}|{v.get('sha', '')[:7]}|{v['status']}|{', '.join(v.get('features', [])) or 'none'}|")
    if tests := load(out, "tests"):
        lines += ["", "## Behavior", "", "|Variant|Group|Passed|Failed|Expected|As expected|", "|---|---|---|---|---|---|"]
        lines += [f"|{t['variant']}|{t['group']}|{t['passed']}|{t['failed']}|{t['expected']}|"
                  f"{'yes' if t['as_expected'] else '**NO**'}|" for t in tests]
    if chains := load(out, "replay"):
        lines += ["", "## One SQLite log across versions", "", "The first version writes. Each later one reopens and checks.",
                  "", "|Chain|Result|", "|---|---|"]
        lines += [f"|{c}|{r.splitlines()[0]}|" for c, r in chains.items()]
    if pack := load(out, "package"):
        lines += ["", "## Packaging", "", "|Variant|check-package.sh|Tests passed|standalone graph|memory-only graph|", "|---|---|---|---|---|"]
        for n, r in pack.items():
            same = ["same as O" if r[f"{g}_same_as_O"] else "**changed**" for g in ("standalone", "memory_only")]
            lines.append(f"|{n}|{r['check_package'].splitlines()[0]}|{r['tests_passed']}|{same[0]}|{same[1]}|")
    if b := load(out, "bench"):
        loads = [t["load1_before"] for t in b["timings"]]
        lines += ["", "## Benchmark", "", f"{b['runs']} processes per cell, {b['samples']} iterations each after warm-up. "
                  "Cells show the median of the per-process values and [min–max]. O2 is the O binary again, so O against O2 is noise. "
                  f"1-minute load before each process: {min(loads):.1f}–{max(loads):.1f}.", ""]
        cells = {}
        for t in b["timings"]:
            cells.setdefault((t["mode"], t["store"]), {}).setdefault(t["variant"], []).append(t)
        for (mode, store), by in cells.items():
            ops = list(by[next(iter(by))][0]["ns"])
            lines += [f"### {mode}, {store}", "", "|Variant|" + "".join(f"{o} p50 µs|{o} p95 µs|" for o in ops)
                      + "CPU µs/iteration|Peak RSS MiB|", "|---|" + "---|" * (2 * len(ops) + 2)]
            for n, rows in by.items():
                row = [spread([quantile(r["ns"][o], q) / 1000 for r in rows]) for o in ops for q in (0.5, 0.95)]
                row.append(spread([(r["loop_user_us"] + r["loop_sys_us"]) / r["samples"] for r in rows]))
                row.append(spread([r["peak_rss_bytes"] / 2**20 for r in rows], 1))
                lines.append(f"|{n}|" + "|".join(row) + "|")
            lines.append("")
        lines += ["### Paired against O", "", "Each round runs every variant once, in rotating order. Cells show the median "
                  "ratio to O in the same round and the middle half of rounds. Latency is the sum of the per-operation p50s.", "",
                  "|Mode|Store|Variant|Latency ratio|CPU ratio|", "|---|---|---|---|---|"]
        for (mode, store), by in cells.items():
            for n in (n for n in by if n != "O" and "O" in by):
                def ratios(value):
                    base = {r["run"]: value(r) for r in by["O"]}
                    q = statistics.quantiles([value(r) / base[r["run"]] for r in by[n]], n=4)
                    return f"{q[1]:.2f} [{q[0]:.2f}–{q[2]:.2f}]"
                lines.append(f"|{mode}|{store}|{n}|{ratios(lambda r: sum(quantile(v, 0.5) for v in r['ns'].values()))}|"
                             f"{ratios(lambda r: r['loop_user_us'] + r['loop_sys_us'])}|")
        lines += ["", "### Storage calls per operation", "", "|Mode|Store|Operation|Variants|Calls|Total|", "|---|---|---|---|---|---|"]
        seen = {}
        for c in b["counts"]:
            for op, calls in c["calls"].items():
                shown = "; ".join(sorted({", ".join(f"{k} {v}" for k, v in sorted(x.items())) for x in calls}))
                totals = sorted({sum(x.values()) for x in calls})
                seen.setdefault((c["mode"], c["store"], op, shown, str(totals)[1:-1]), []).append(c["variant"])
        lines += [f"|{m}|{s}|{op}|{', '.join(ns)}|{shown}|{total}|" for (m, s, op, shown, total), ns in seen.items()]
    path = out / "results.md"
    path.write_text("\n".join(lines) + "\n")
    print(path, out / "raw", sep="\n")
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="directory for exports, builds and results")
    parser.add_argument("--repo", type=Path, default=HERE.parents[1])
    parser.add_argument("--variants", nargs="+", choices=VARIANTS, default=list(VARIANTS))
    parser.add_argument("--ref", nargs="+", default=[], metavar="NAME=COMMIT", help="pin a variant to one commit")
    parser.add_argument("--samples", type=int, default=300)
    parser.add_argument("--runs", type=int, default=12)
    parser.add_argument("--steps", nargs="+", required=True,
                        choices=["prepare", "test", "replay", "package", "bench", "report"])
    args = parser.parse_args()
    for pin in args.ref:
        name, _, commit = pin.partition("=")
        if name not in VARIANTS or name == "O" or not commit:
            parser.error(f"--ref takes A, B or AB and a commit, not {pin}")
        VARIANTS[name] = commit
    out = args.out.resolve()
    if out.is_relative_to(args.repo.resolve()):
        parser.error("--out must be outside the checkout")
    out.mkdir(parents=True, exist_ok=True)
    steps = {"prepare": lambda: prepare(out, args.repo, args.variants), "test": lambda: test(out, args.variants),
             "replay": lambda: replay(out, args.variants), "package": lambda: package(out, args.variants),
             "bench": lambda: bench(out, args.variants, args.samples, args.runs), "report": lambda: report(out)}
    failed = [s for s in args.steps if steps[s]() is False]
    if failed:
        raise SystemExit(f"unexpected results in: {', '.join(failed)}")


if __name__ == "__main__":
    main()
