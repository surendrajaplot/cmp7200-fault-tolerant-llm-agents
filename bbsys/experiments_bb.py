"""E7 specialists + blackboard on the spiky workload (same arrivals and seeds as E6).
Team size 8 for a fair comparison with the generalist runs in redis_e6_autoscale.csv:
planners 2, workers 4, checkers 2. Autoscaled limits: planner 1-2, worker 0-4, checker 0-2."""
import csv, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, HERE)
from run_bb import run, spiky
POOLS = {"planner": 2, "worker": 4, "checker": 2}; LIM = {"planner": (1, 2), "worker": (0, 4), "checker": (0, 2)}
COLS = ["setup", "seed", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "awake_agent_s", "awake_planner_s",
        "awake_worker_s", "awake_checker_s", "wake_events", "llm_calls", "duplicate_calls", "late_dropped", "detect_time", "recover_time", "takeover_time"]
f = open(os.path.join(ROOT, "results", "bb_e7_specialists.csv"), "w", newline=""); w = csv.DictWriter(f, fieldnames=COLS); w.writeheader()
logs = None
for seed in (1, 2):
    for name, kw in (("specialists always-on", dict(always_on=True)), ("specialists autoscaled", {}),
                     ("autoscaled + worker killed", dict(kill=("worker", 1, 12.0))), ("autoscaled + supervisor killed", dict(kill_sup=12.0))):
        m = run(POOLS, LIM, 100, seed, arrivals=spiky(seed), **kw)
        if name == "specialists autoscaled" and seed == 1: logs = m["scale_log"]
        w.writerow({"setup": name, "seed": seed, **{k: m.get(k) for k in COLS if k not in ("setup", "seed")}}); f.flush(); print(name, seed, flush=True)
f.close(); json.dump(logs, open(os.path.join(ROOT, "results", "bb_e7_scale_log.json"), "w"))
