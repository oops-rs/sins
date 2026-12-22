"""Compare the personal SQLite paths over 40 paired rounds in random order.

Run after `run.py --steps prepare`: python3 -I paired.py DIR
"""
import json
import os
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path
out = Path(sys.argv[1]); v = json.load(open(out/"raw/variants.json"))
cells = [("O","personal"),("O2","personal"),("B","personal"),("AB","personal"),("B","tenure"),("AB","tenure")]
cells = [c for c in cells if c[0].replace("2", "") in v]
exe = {n: v[n.replace("2","")]["exe"]["bench"] for n,_ in cells}
rng = random.Random(86); rows = []; start = time.time()
for r in range(40):
    order = cells[:]; rng.shuffle(order)
    for n, m in order:
        load = os.getloadavg()[0]
        p = subprocess.run([exe[n], m, "sqlite", "300", "time"], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60, check=True)
        d = json.loads(p.stdout)
        rows.append({"round": r, "variant": n, "mode": m, "load": load, "p50_sum": sum(statistics.median(x) for x in d["ns"].values())/1000, "cpu": (d["loop_user_us"]+d["loop_sys_us"])/300})
json.dump(rows, open(out/"raw/paired.json","w"), indent=1)
at = {(x["round"], x["variant"], x["mode"]): x for x in rows}
def ratio(a, b, key):
    q = [at[(r,*a)][key]/at[(r,*b)][key] for r in range(40)]
    boot = sorted(statistics.median(rng.choices(q, k=40)) for _ in range(4000))
    return f"{statistics.median(q):.3f} (95% bootstrap {boot[100]:.3f}-{boot[3899]:.3f})"
pairs = [(c, cells[0]) for c in cells[1:] if c[1] == "personal"]
pairs += [(c, (c[0], "personal")) for c in cells if c[1] == "tenure"]
for a, b in pairs: print(*a, "/", *b, "| latency", ratio(a,b,"p50_sum"), "| cpu", ratio(a,b,"cpu"))
print(f"{len(rows)} processes, {time.time()-start:.0f} s, load {min(x['load'] for x in rows):.1f}-{max(x['load'] for x in rows):.1f}")
