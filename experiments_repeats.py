"""Repeat runs (seeds 2 and 3) for every experiment that was run only once (seed 1), so results can be reported as
mean ± standard deviation over 3 seeds. The arrival pattern of the call-centre traffic is kept the same (seed 11); the seed
changes which questions are drawn, the model's timings and its planted mistakes.
  python experiments_repeats.py  -> results/repeats.csv  (same columns as part2.csv / e16 / e17, plus 'exp' and 'seed')"""
import csv, json, os, random, sys
ROOT = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(ROOT, "redisys")); sys.path.insert(0, os.path.join(ROOT, "realsys")); sys.path.insert(0, ROOT)
from run_redis_next import run
import run_real
QB = os.path.join(ROOT, "questions_big.json"); OUT = os.path.join(ROOT, "results", "repeats.csv")
AUTO = lambda pol: dict(min=4, max=20, policy=pol, target_time=2.0, cooldown=2)
COLS = ["N", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "throughput", "awake_agent_s", "awake_mean",
        "agent_mem_mb", "detect_time", "wasted_calls"]
new = not os.path.exists(OUT); f = open(OUT, "a", newline=""); w = csv.writer(f)
if new: w.writerow(["exp", "setup", "seed"] + COLS + [f"{c}_{k}" for c in ("emergency", "standard", "low") for k in ("mean", "max")] + ["max_awake"])
done = set()
if not new:
    for r in csv.DictReader(open(OUT)): done.add((r["exp"], r["setup"], r["N"], r["seed"]))
def go(exp, setup, N, seed, fn):
    if (exp, setup, str(N), str(seed)) in done: return
    m = fn(); bc = m.get("by_class") or {}
    row = [exp, setup, seed] + [round(m[c], 4) if isinstance(m.get(c), float) else m.get(c) for c in COLS]
    row += [round(bc[c][k], 2) if c in bc else "" for c in ("emergency", "standard", "low") for k in ("mean", "max")]
    row += [max((a for _, _, a in m.get("scale_log") or []), default="")]
    w.writerow(row); f.flush(); print(exp, setup, N, seed, m.get("answered"), m.get("lost"), round(m.get("lat_mean") or 0, 2), flush=True)
rng = random.Random(11); arr, t = [], 0.0
for rate, until in ((1, 30), (4, 60), (8, 90), (1, 110)):
    while True:
        t += rng.expovariate(rate)
        if t >= until: t = until; break
        arr.append(t)
A5 = dict(min=4, max=20, target=2, cooldown=2.0, policy="step", target_time=2.0)
for s in (2, 3):
    # E11 at 1,000 (and 500 seed 3): SQLite vs Redis, 8 agents
    go("E11", "SQLite queue, 8 agents", 1000, s, lambda: run_real.run("balanced", 8, 1000, s, qfile=QB))
    go("E11", "Redis, 8 agents", 1000, s, lambda: run("balanced", 8, 1000, s, qfile=QB, timeout=1800, stall=60))
    if s == 3:
        go("E11", "SQLite queue, 8 agents", 500, s, lambda: run_real.run("balanced", 8, 500, s, qfile=QB))
        go("E11", "Redis, 8 agents", 500, s, lambda: run("balanced", 8, 500, s, qfile=QB, timeout=1800, stall=60))
    # E12 fixed pools at 1,000
    for W in (15, 20):
        go("E12", f"Redis, {W} agents", 1000, s, lambda: run("balanced", W, 1000, s, qfile=QB, timeout=1800, stall=60))
    # E13b call-centre traffic
    for name, W, auto in (("Fixed 4 agents", 4, None), ("Fixed 8 agents", 8, None), ("Fixed 20 agents", 20, None),
                          ("Autoscale 4-20, step rule", 20, AUTO("step")), ("Autoscale 4-20, queueing rule", 20, AUTO("formula"))):
        go("E13b", name, len(arr), s, lambda: run("balanced", W, len(arr), s, qfile=QB, arrivals=arr, timeout=1800, stall=60, autoscale=auto))
    # E14 complex tasks
    os.environ["LLM_SCALE"] = "3"
    for name, W, auto in (("Complex, fixed 8", 8, None), ("Complex, fixed 20", 20, None), ("Complex, autoscale 4-20 (queueing rule)", 20, AUTO("formula"))):
        go("E14", name, 100, s, lambda: run("balanced", W, 100, s, qfile=QB, timeout=1800, stall=60, autoscale=auto))
    os.environ["LLM_SCALE"] = "1"
    # E16 async hosts at 1,000 and crash tests at 500
    go("E16", "20 separate processes", 1000, s, lambda: run("balanced", 20, 1000, s, qfile=QB, stall=60, timeout=1800))
    for p, sl in ((2, 10), (4, 25), (4, 50)):
        go("E16", f"Async {p}x{sl}", 1000, s, lambda: run("balanced", 0, 1000, s, qfile=QB, stall=60, timeout=1800, procs=p, slots=sl))
    go("E16", "Crash: 1 of 20 processes killed", 500, s, lambda: run("balanced", 20, 500, s, qfile=QB, stall=60, crash=(1, 5.0)))
    go("E16", "Crash: 1 of 4 async hosts (25 slots) killed", 500, s, lambda: run("balanced", 0, 500, s, qfile=QB, stall=60, procs=4, slots=25, crash=(1, 5.0)))
    # E17 final system
    go("E17", "v4: async 4x5 + autoscale, FIFO", len(arr), s, lambda: run("balanced", 20, len(arr), s, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=A5, timeout=1800, stall=60))
    go("E17", "v4: async 4x5 + autoscale, FIFO + priority", len(arr), s, lambda: run("balanced", 20, len(arr), s, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=A5, priority=True, timeout=1800, stall=60))
    go("E17", "v4 full + one host killed at 70 s", len(arr), s, lambda: run("balanced", 20, len(arr), s, qfile=QB, arrivals=arr, procs=4, slots=5, autoscale=A5, priority=True, crash=(0, 70.0), timeout=1800, stall=60))
    go("E17", "async 2x10, FIFO", 500, s, lambda: run("balanced", 20, 500, s, qfile=QB, procs=2, slots=10, timeout=1800, stall=60))
    go("E17", "async 2x10, FIFO + priority", 500, s, lambda: run("balanced", 20, 500, s, qfile=QB, procs=2, slots=10, priority=True, timeout=1800, stall=60))
    go("E17", "async 2x10, FIFO + priority, host killed at 4 s", 500, s, lambda: run("balanced", 20, 500, s, qfile=QB, procs=2, slots=10, priority=True, crash=(1, 4.0), timeout=1800, stall=60))
f.close(); print("ALL DONE", flush=True)
