"""Part 2 (supervisor meeting 23 Nov): performance, scaling and cost.

E11 queue/broker:   SQLite queue (v1) vs Redis Streams (v2), 8 agents, 10/100/500/1,000 questions at once
E12 fixed pools:    Redis with 4, 8, 15, 20 agents always on
E13 autoscaling:    pool of 20, 4 always awake; supervisor's step rule vs queueing (Little's law) rule
                    a) bursts of 10/100/500/1,000      b) call-centre traffic: 1 -> 4 -> 8 -> 1 questions per second
E14 complex tasks:  every AI call 3x longer (bigger prompts / more reasoning), 100 questions
"""
import csv, json, os, random, sys, time
ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ROOT, "redisys")); sys.path.insert(0, os.path.join(ROOT, "realsys"))
from run_redis_next import run as run_redis
import run_real
QB = os.path.join(ROOT, "questions_big.json")
COLS = ["exp", "setup", "N", "seed", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "sec_per_question",
        "throughput", "awake_agent_s", "awake_mean", "max_awake"]
OUT = os.path.join(ROOT, "results", "part2.csv")
f = open(OUT, "a", newline=""); w = csv.DictWriter(f, fieldnames=COLS)
if os.path.getsize(OUT) == 0: w.writeheader()
LOGS = os.path.join(ROOT, "results", "part2_logs.jsonl")

def save(exp, setup, N, seed, m):
    row = {"exp": exp, "setup": setup, "N": N, "seed": seed, **{k: m.get(k) for k in COLS[4:]}}
    row["sec_per_question"] = m["makespan"] / max(1, m["answered"])
    row["max_awake"] = max((a for _, _, a in m.get("scale_log", [])), default=m.get("W"))
    if "awake_agent_s" not in m: row["awake_agent_s"] = m["W"] * m["makespan"]; row["awake_mean"] = m["W"]
    w.writerow(row); f.flush()
    with open(LOGS, "a") as g:
        g.write(json.dumps({"exp": exp, "setup": setup, "N": N, "seed": seed, "lat_list": m.get("lat_list"),
                            "scale_log": m.get("scale_log")}) + "\n")
    print(exp, setup, N, seed, round(row["lat_mean"] or 0, 2), round(row["throughput"], 1), flush=True)

which = sys.argv[1] if len(sys.argv) > 1 else "all"
SEEDS = {10: (1, 2, 3), 100: (1, 2, 3), 500: (1, 2), 1000: (1,)}
AUTO = lambda pol: dict(min=4, max=20, policy=pol, target_time=2.0, cooldown=2)

if which in ("all", "e11"):
    for N, seeds in SEEDS.items():
        for s in seeds:
            save("E11", "SQLite queue, 8 agents", N, s, run_real.run("balanced", 8, N, s, qfile=QB))
            save("E11", "Redis, 8 agents", N, s, run_redis("balanced", 8, N, s, qfile=QB, timeout=1800, stall=60))
if which in ("all", "e12"):
    for W, Ns in ((4, (10, 100, 500)), (15, (10, 100, 500, 1000)), (20, (10, 100, 500, 1000))):
        for N in Ns:
            save("E12", f"Redis, {W} agents", N, 1, run_redis("balanced", W, N, 1, qfile=QB, timeout=1800, stall=60))
if which in ("all", "e13"):
    for pol, name in (("step", "Autoscale 4-20, step rule"), ("formula", "Autoscale 4-20, queueing rule")):
        for N in (10, 100, 500, 1000):
            save("E13a", name, N, 1, run_redis("balanced", 20, N, 1, qfile=QB, timeout=1800, stall=60, autoscale=AUTO(pol)))
    rng = random.Random(11); arr, t = [], 0.0
    for rate, until in ((1, 30), (4, 60), (8, 90), (1, 110)):            # questions per second, phase end (s)
        while True:
            t += rng.expovariate(rate)
            if t >= until: t = until; break
            arr.append(t)
    N = len(arr)
    for name, W, auto in (("Fixed 4 agents", 4, None), ("Fixed 8 agents", 8, None), ("Fixed 20 agents", 20, None),
                          ("Autoscale 4-20, step rule", 20, AUTO("step")), ("Autoscale 4-20, queueing rule", 20, AUTO("formula"))):
        save("E13b", name, N, 1, run_redis("balanced", W, N, 1, qfile=QB, arrivals=arr, timeout=1800, stall=60, autoscale=auto))
if which in ("all", "e14"):
    os.environ["LLM_SCALE"] = "3"
    for name, W, auto in (("Complex, fixed 8", 8, None), ("Complex, fixed 20", 20, None), ("Complex, autoscale 4-20 (queueing rule)", 20, AUTO("formula"))):
        save("E14", name, 100, 1, run_redis("balanced", W, 100, 1, qfile=QB, timeout=1800, stall=60, autoscale=auto))
    os.environ["LLM_SCALE"] = "1"
f.close()
