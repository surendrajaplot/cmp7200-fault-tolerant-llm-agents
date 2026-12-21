"""E6 autoscaling: spiky workload (a trickle of 20 questions over 60 s plus two spikes of 40 at 10 s and 40 s).
Always-on teams of 2, 4 and 8 agents vs an autoscaled team (1 to 8 agents, woken over pub/sub by queue depth)."""
import csv, json, os, random, sys
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, HERE)
from run_redis_next import run

def spiky(seed):
    rng = random.Random(seed)
    return [i * 3.0 for i in range(20)] + [10 + rng.random() for _ in range(40)] + [40 + rng.random() for _ in range(40)]

COLS = ["setup", "seed", "W", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "awake_agent_s", "awake_mean",
        "llm_calls", "duplicate_calls", "handover_mean"]
f = open(os.path.join(ROOT, "results", "redis_e6_autoscale.csv"), "w", newline=""); w = csv.DictWriter(f, fieldnames=COLS); w.writeheader()
logs = {}
for seed in (1, 2):
    arr = spiky(seed)
    for name, W, auto in (("always-on 2", 2, None), ("always-on 4", 4, None), ("always-on 8", 8, None),
                          ("autoscaled 1-8", 8, dict(min=1, max=8, target=2, cooldown=2))):
        r = run("balanced", W, 100, seed, arrivals=arr, autoscale=auto)
        w.writerow({"setup": name, "seed": seed, **{k: r.get(k) for k in COLS if k not in ("setup", "seed")}}); f.flush()
        if auto: logs[seed] = r["scale_log"]
        print(name, seed, flush=True)
f.close()
json.dump({"arrivals": spiky(1), "scale_log": logs[1]}, open(os.path.join(ROOT, "results", "redis_e6_scale_log.json"), "w"))
