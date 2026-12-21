"""E10 overload on the real Redis system: 10 to 1,000 questions sent at the same moment, 8 agents (and 4 at 500).
Questions beyond 195 are repeats of the same 195 with their own ids (same SQL and exact answers)."""
import csv, os, sys
ROOT = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(ROOT, "redisys"))
from run_redis_next import run
QB = os.path.join(ROOT, "questions_big.json")
COLS = ["W", "N", "seed", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "throughput", "balance", "handover_mean", "handover_p95", "wasted_calls"]
f = open(os.path.join(ROOT, "results", "e10_overload.csv"), "w", newline=""); w = csv.DictWriter(f, fieldnames=COLS); w.writeheader()
for W, N, seeds in ((8, 10, (1, 2)), (8, 50, (1, 2)), (8, 100, (1, 2)), (8, 200, (1,)), (8, 500, (1,)), (8, 1000, (1,)), (4, 500, (1,))):
    for s in seeds:
        m = run("balanced", W, N, s, qfile=QB, timeout=1800, stall=60)
        w.writerow({"seed": s, **{k: m.get(k) for k in COLS if k != "seed"}}); f.flush(); print(W, N, s, round(m["throughput"]), round(m["accuracy"], 3), flush=True)
f.close()
