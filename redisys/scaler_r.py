"""Queue-depth autoscaler (the idea behind KEDA, without needing Kubernetes).

Every 0.25 s:
  depth   = tasks waiting (consumer-group lag on tasks:new + tasks:next) + tasks in progress (pending)
  desired = ceil(depth / target_per_agent), kept between --min and --max
  more agents needed -> publish 'wake' to sleeping agents at once (spikes are served quickly)
  fewer needed       -> publish 'sleep' to one agent, at most once per --cooldown seconds (avoids flapping)
The decisions are logged on the 'scale' stream so the timeline can be plotted.
"""
import argparse, math, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
from common_r import GROUP, PRI_STREAMS, connect, now, event

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int); ap.add_argument("--agents"); ap.add_argument("--min", type=int, default=1)
ap.add_argument("--max", type=int, default=8); ap.add_argument("--target", type=float, default=2.0)
ap.add_argument("--cooldown", type=float, default=2.0)
ap.add_argument("--policy", default="queue", choices=["queue", "step", "formula"])
ap.add_argument("--target_time", type=float, default=2.0)   # formula: clear the waiting jobs within this many seconds
a = ap.parse_args()
r = connect(a.port); names = a.agents.split(","); last_down = 0.0

def depth():
    d = 0
    for s in ["tasks:new", "tasks:next"] + PRI_STREAMS:
        if not r.exists(s): continue
        for g in r.xinfo_groups(s):
            if g["name"] == GROUP: d += (g.get("lag") or 0) + g["pending"]
    return d

while not r.exists("control:stop"):
    dq = depth(); awake = [n for n in names if r.sismember("agents:awake", n) and r.exists(f"hb:{n}")]   # dead agents do not count
    asleep = [n for n in names if n not in awake and r.exists(f"hb:{n}")]
    if a.policy == "step":
        # supervisor's rule: load = jobs waiting as a share of a 'full' queue (2 jobs per agent in the pool)
        load = dq / (2.0 * a.max)
        # thresholds as shares of the pool: a pool of 20 gives exactly 4 / 6 / 10 / 14 / 20 (the supervisor's numbers)
        share = lambda f: max(a.min, round(f * a.max))
        want = (a.min if load < .2 else share(.3) if load < .4 else share(.5) if load < .6 else share(.7) if load < .8 else a.max)
    elif a.policy == "formula":
        # Little's law: to clear L waiting jobs within T seconds you need L * E[S] / T agents
        ES = 0.36 * float(os.environ.get("LLM_SCALE", "1"))        # mean step time of the stand-in model (s)
        want = math.ceil(dq * ES / a.target_time)
    else:
        want = math.ceil(dq / a.target)
    desired = max(a.min, min(a.max, want))
    if desired > len(awake):
        for n in asleep[: desired - len(awake)]: r.publish(f"ctl:{n}", "wake")
    elif desired < len(awake) and now() - last_down >= a.cooldown:
        r.publish(f"ctl:{awake[-1]}", "sleep"); last_down = now()
    r.xadd("scale", {"t": now(), "depth": dq, "awake": len(awake), "desired": desired})
    time.sleep(0.25)
