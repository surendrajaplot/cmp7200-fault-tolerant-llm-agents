"""Full experiments on the REAL multi-process system. Writes rows to ../results/real_*.csv as it goes."""
import csv, os, random, sys, json
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, HERE)
from run_real import run

OUT = os.path.join(ROOT, "results"); os.makedirs(OUT, exist_ok=True)
KEEP = ["system", "W", "N", "answered", "lost", "accuracy", "accuracy_answered", "lat_mean", "lat_p50", "lat_p95", "makespan",
        "throughput", "balance", "handover_mean", "handover_p95", "detect_time", "recover_time", "takeover_time", "late_dropped", "tasks", "run"]

def writer(name, extra):
    f = open(os.path.join(OUT, name), "w", newline=""); w = csv.DictWriter(f, fieldnames=extra + KEEP); w.writeheader(); return f, w

which = sys.argv[1] if len(sys.argv) > 1 else "all"
if which in ("all", "load"):
    f, w = writer("real_e1_load.csv", ["seed"])
    for seed in (1, 2):
        for N in (10, 50, 100):
            r = run("single", 1, N, seed); w.writerow({"seed": seed, **{k: r[k] for k in KEEP}}); f.flush(); print("single", N, seed, flush=True)
            for W in (2, 4, 8):
                for s in ("static", "balanced"):
                    r = run(s, W, N, seed); w.writerow({"seed": seed, **{k: r[k] for k in KEEP}}); f.flush(); print(s, W, N, seed, flush=True)
    f.close()
if which in ("all", "fail"):
    f, w = writer("real_e2_failures.csv", ["scenario", "seed"])
    for seed in (1, 2, 3):
        base = run("balanced", 4, 100, seed); mid = base["makespan"] / 2
        w.writerow({"scenario": "none", "seed": seed, **{k: base[k] for k in KEEP}})
        r = run("static", 4, 100, seed); w.writerow({"scenario": "none", "seed": seed, **{k: r[k] for k in KEEP}}); f.flush()
        for name, kw in (("crash early", {"crash": (1, 3.0)}), ("crash mid-run", {"crash": (1, mid)}), ("slow agent (4x)", {"slow": (0, 4.0)}),
                         ("orchestrator crash", {"kill_orch": mid})):
            for s in ("static", "balanced"):
                if name == "orchestrator crash" and s == "static": continue
                r = run(s, 4, 100, seed, **kw); w.writerow({"scenario": name, "seed": seed, **{k: r[k] for k in KEEP}}); f.flush()
                print(name, s, seed, flush=True)
    f.close()
