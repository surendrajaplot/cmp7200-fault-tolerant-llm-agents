"""E17 - the final v4 architecture working as one system (after the 30 Nov meeting).

Async agent hosts (4 processes x 5 slots = pool of 20) + autoscaler (supervisor's step rule, 4 awake at the start)
+ FIFO + priority in the real Redis system + crash recovery, on the same call-centre traffic as E13b
(1 -> 4 -> 8 -> 1 questions per second, 393 questions, Poisson, seed 11).
Runs: (a) FIFO, (b) FIFO + priority, (c) FIFO + priority with one host (5 agents) killed in the rush hour (t = 70 s).
Also a burst of 500 at once on 20 agents, FIFO vs FIFO + priority, and FIFO + priority with a host killed.
  python experiments_final.py  -> results/e17_final_v4.csv
"""
import csv, json, os, random, sys
ROOT = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(ROOT, "redisys")); sys.path.insert(0, ROOT)
from run_redis_next import run
QB = os.path.join(ROOT, "questions_big.json")
AUTO = dict(min=4, max=20, target=2, cooldown=2.0, policy="step", target_time=2.0)
rng = random.Random(11); arr, t = [], 0.0
for rate, until in ((1, 30), (4, 60), (8, 90), (1, 110)):
    while True:
        t += rng.expovariate(rate)
        if t >= until: t = until; break
        arr.append(t)
out = open(os.path.join(ROOT, "results", "e17_final_v4.csv"), "w", newline=""); w = csv.writer(out)
cols = ["N", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "awake_agent_s", "awake_mean", "agent_mem_mb", "detect_time", "wasted_calls"]
w.writerow(["test", "setup"] + cols + [f"{c}_{k}" for c in ("emergency", "standard", "low") for k in ("mean", "p95", "max")] + ["max_awake"])
def save(test, setup, m):
    bc = m.get("by_class", {})
    row = [test, setup] + [round(m[c], 3) if isinstance(m.get(c), float) else m.get(c) for c in cols]
    row += [round(bc.get(c, {}).get(k, float("nan")), 2) for c in ("emergency", "standard", "low") for k in ("mean", "p95", "max")]
    row += [max((a for _, _, a in m.get("scale_log", [])), default=None)]
    w.writerow(row); out.flush(); print(test, setup, dict(zip(["test", "setup"] + cols, row)), flush=True)
N = len(arr)
save("call-centre", "v4: async 4x5 + autoscale, FIFO", run("balanced", 20, N, 1, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=AUTO, timeout=1800, stall=60))
save("call-centre", "v4: async 4x5 + autoscale, FIFO + priority", run("balanced", 20, N, 1, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=AUTO, priority=True, timeout=1800, stall=60))
save("call-centre", "v4 full + one host killed at 70 s", run("balanced", 20, N, 1, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=AUTO, priority=True, crash=(0, 70.0), timeout=1800, stall=60))
save("burst 500", "async 2x10, FIFO", run("balanced", 20, 500, 1, qfile=QB, procs=2, slots=10, timeout=1800, stall=60))
save("burst 500", "async 2x10, FIFO + priority", run("balanced", 20, 500, 1, qfile=QB, procs=2, slots=10, priority=True, timeout=1800, stall=60))
save("burst 500", "async 2x10, FIFO + priority, host killed at 4 s", run("balanced", 20, 500, 1, qfile=QB, procs=2, slots=10, priority=True, crash=(1, 4.0), timeout=1800, stall=60))
out.close()
