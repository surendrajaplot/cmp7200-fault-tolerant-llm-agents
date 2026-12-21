"""E15 queue disciplines (supervisor, 23 Nov: FIFO, LIFO, priority, FIFO + priority; the A&E example).

Simulation (SimPy) of 8 agents taking steps from one queue, with the stand-in model's step times (as in the
real system; the simulator matched the real system within about 8%). Each question has a class:
    emergency 10%  (weight 10)   standard 60%  (weight 5)   low 30%  (weight 2)
Disciplines (which waiting step an idle agent takes next)
    FIFO              oldest step first
    LIFO              newest step first
    Strict priority   highest weight first; FIFO inside a class
    FIFO + priority   'head start': a step counts as if it arrived  boost * weight  seconds earlier, so
                      emergencies jump ahead but a low-priority step that has waited long enough still goes first
Scenarios: steady heavy load (90% busy, 5 minutes) and a burst of 500 questions at once.
"""
import csv, json, math, random, statistics as st
import simpy

STEPS = {"single": 3, "chain": 5, "branch": 6}          # plan + work steps + check (branch parts counted in turn)
MULT = {"plan": 1.0, "work": 1.2, "check": 0.8}
CLASSES = (("emergency", 0.10, 10), ("standard", 0.60, 5), ("low", 0.30, 2))
W, MED, SIG, BOOST = 8, 0.30, 0.45, 1.0
Q = json.load(open("questions_v2.json"))

def step_kinds(shape):
    n = STEPS[shape]; return ["plan"] + ["work"] * (n - 2) + ["check"]

def mean_step():
    e = math.exp(math.log(MED) + SIG ** 2 / 2); ks = [k for q in Q for k in step_kinds(q["shape"])]
    return e * st.mean(MULT[k] for k in ks), st.mean(len(step_kinds(q["shape"])) for q in Q)

def simulate(disc, arrivals, seed):
    env = simpy.Environment(); res = simpy.PriorityResource(env, capacity=W); rng = random.Random(seed); out = []
    def question(t0, shape, cls, wt):
        yield env.timeout(t0); arr = env.now
        for k in step_kinds(shape):
            ready = env.now
            key = {"FIFO": ready, "LIFO": -ready, "Strict priority": (-wt, ready),
                   "FIFO + priority": arr - BOOST * wt}[disc]
            with res.request(priority=key) as req:
                yield req
                yield env.timeout(rng.lognormvariate(math.log(MED), SIG) * MULT[k])
        out.append((cls, env.now - arr))
    crng = random.Random(seed * 7)
    for t0 in arrivals:
        q = crng.choice(Q); r = crng.random(); acc = 0
        for cls, p, wt in CLASSES:
            acc += p
            if r <= acc: break
        env.process(question(t0, q["shape"], cls, wt))
    env.run()
    return out

ES, K = mean_step(); cap = W / (K * ES)                    # questions per second at 100% busy
rows = []
for scen in ("steady 90% load", "burst of 500"):
    for disc in ("FIFO", "LIFO", "Strict priority", "FIFO + priority"):
        for seed in range(1, 11):
            rng = random.Random(seed)
            if scen.startswith("steady"):
                t, arr = 0.0, []
                while t < 300: t += rng.expovariate(0.9 * cap); arr.append(t)
            else:
                arr = [0.0] * 500
            out = simulate(disc, arr, seed)
            for cls in ("emergency", "standard", "low", "all"):
                lat = sorted(l for c, l in out if cls == "all" or c == cls)
                rows.append(dict(scenario=scen, discipline=disc, seed=seed, cls=cls, n=len(lat), mean=st.mean(lat),
                                 p95=lat[int(.95 * (len(lat) - 1))], worst=lat[-1]))
with open("results/e15_priority.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
import pandas as pd
d = pd.DataFrame(rows)
print(f"capacity {cap:.2f} questions/s, {K:.2f} steps per question, mean step {ES:.3f} s")
print(d.groupby(["scenario", "discipline", "cls"])[["mean", "p95", "worst"]].mean().round(1).to_string())
