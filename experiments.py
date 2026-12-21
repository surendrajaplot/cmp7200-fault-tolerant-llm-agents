"""Run all experiments and save results/*.csv.

E1  load:      N questions at once (1, 10, 50, 100, 195) x agents (2, 4, 8) x systems, 5 seeds.
E1b model:     questions arrive at random (Poisson) at rising load; measured latency vs queueing model.
E2  failures:  100 questions, 4 agents: no failure, worker crash early, worker crash mid-run,
               slow agent (4x), orchestrator crash; static vs balanced, 5 seeds.
"""
import csv, json, math, os, random, statistics as st
from sim import load, simulate, PARAMS

Q, T = load(); os.makedirs("results", exist_ok=True)
SEEDS = [1, 2, 3, 4, 5]
KEEP = ("system", "W", "N", "answered", "lost", "accuracy", "accuracy_slo", "accuracy_answered", "lat_mean", "lat_p50",
        "lat_p95", "makespan", "throughput", "balance", "handover_mean", "handover_p95")

def pick(n, seed):
    rng = random.Random(seed)
    return rng.sample(Q, n) if n <= len(Q) else [rng.choice(Q) for _ in range(n)]

def save(name, rows):
    with open(f"results/{name}.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
    print(name, len(rows), "rows")

# ---------------------------------------------------------------- E1 load
rows = []
for N in (1, 10, 50, 100, 195):
    for seed in (range(1, 41) if N == 1 else SEEDS):          # one question is noisy: use 40 seeds
        qs = pick(N, seed)
        r = simulate(qs, T, system="single", W=1, seed=seed)
        rows.append({**{k: r[k] for k in KEEP}, "seed": seed})
        for W in (2, 4, 8):
            for sysname in ("static", "balanced"):
                r = simulate(qs, T, system=sysname, W=W, seed=seed)
                rows.append({**{k: r[k] for k in KEEP}, "seed": seed})
save("e1_load", rows)

# ---------------------------------------------------------------- E1b queueing model check
def erlang_c(c, a):            # probability of waiting, M/M/c, offered load a = lambda * E[S]
    s = sum(a ** k / math.factorial(k) for k in range(c))
    top = a ** c / math.factorial(c) * c / (c - a)
    return top / (s + top)

def step_stats(qs):
    """Mean steps per question, mean step time, squared coefficient of variation, and the mean
    number of steps on the critical path (steps that must happen one after another)."""
    P, m = PARAMS, PARAMS["mult"]; mu, sg = math.log(P["llm_median"]), P["llm_sigma"]
    e1 = math.exp(mu + sg * sg / 2); e2 = math.exp(2 * mu + 2 * sg * sg)          # lognormal moments
    steps, crit, means, secs = 0, 0, [], []
    for q in qs:
        sh, n = q["shape"], P["subtasks"]
        work = [("work", T[q["id"]] / (1 if sh == "single" else n))] * (1 if sh == "single" else n)
        att = 1 + P["p_err"][sh] * P["p_detect"] + (1 - P["p_err"][sh]) * P["p_false_reject"]   # expected attempts (max 2)
        kinds = [("plan", 0)] + [(k, x) for k, x in work] * 1 + ([("merge", 0)] if sh == "branch" else []) + [("check", 0)]
        rep = [(k, x) for k, x in kinds if k != "plan"]
        allk = [("plan", 0)] + rep * 1
        w_extra = att - 1
        for k, x in allk:
            mult = 1 if k == "plan" else att
            steps += mult; means.append((m[k] * e1 + x, mult)); secs.append((m[k] ** 2 * e2 + 2 * m[k] * e1 * x + x * x, mult))
        cp = 1 + (len(rep) if sh != "branch" else 3)                              # branch work runs in parallel
        crit += 1 + att * (cp - 1)
    tot = sum(w for _, w in means)
    ES = sum(v * w for v, w in means) / tot; ES2 = sum(v * w for v, w in secs) / tot
    cs2 = ES2 / ES ** 2 - 1
    return steps / len(qs), ES, cs2, crit / len(qs)

def model_latency(lam_q, W, qs):
    k, ES, cs2, cp = step_stats(qs)
    a = lam_q * k * ES                                   # offered load in agents
    if a >= W: return None, a / W
    Wq_mmc = erlang_c(W, a) * ES / (W - a)
    Wq = Wq_mmc * (1 + cs2) / 2                          # Allen-Cunneen approximation for M/G/c
    P = PARAMS
    # critical path: each sequential step waits in the queue, pays the handover, then runs
    # (service time on the critical path is estimated from the mean step time)
    return cp * (Wq + ES) + (cp - 1) * P["handover"], a / W

rows = []
W = 4; base = pick(len(Q), 99)
k, ES, cs2, cp = step_stats(base)
cap = W / (k * ES)                                       # questions per second at 100% load
for rho in (0.3, 0.5, 0.6, 0.7, 0.8, 0.85, 0.9):
    lam = rho * cap
    pred, _ = model_latency(lam, W, base)
    for seed in SEEDS:
        rng = random.Random(seed); n = 600; t = 0.0; arr = []
        for _ in range(n): t += rng.expovariate(lam); arr.append(t)
        qs = [rng.choice(Q) for _ in range(n)]
        r = simulate(qs, T, system="balanced", W=W, seed=seed, arrivals=arr, params={"slo": 1e9})
        lat = [o["latency"] for o in r["per_question"][100:] if o["latency"] is not None]   # drop warm-up
        rows.append(dict(rho=rho, lam_per_min=round(lam * 60, 2), seed=seed, measured=st.mean(lat), predicted=pred,
                         steps_per_q=round(k, 2), mean_step=round(ES, 3), cs2=round(cs2, 3), crit_steps=round(cp, 2)))
save("e1b_model", rows)

# ---------------------------------------------------------------- E2 failures
rows = []; N, W = 100, 4
for seed in SEEDS:
    qs = pick(N, seed)
    base = {s: simulate(qs, T, system=s, W=W, seed=seed) for s in ("static", "balanced")}
    mid = base["balanced"]["makespan"] / 2
    scen = {"none": {}, "crash early (10 s)": {"crashes": [(1, 10.0)]}, "crash mid-run": {"crashes": [(1, mid)]},
            "slow agent (4x)": {"straggler": (0, 4.0)}, "orchestrator crash": {"orch_crash": mid}}
    for name, kw in scen.items():
        for s in ("static", "balanced"):
            if name == "orchestrator crash" and s == "static": continue
            r = base[s] if name == "none" else simulate(qs, T, system=s, W=W, seed=seed, **kw)
            rows.append({**{k: r[k] for k in KEEP}, "scenario": name, "seed": seed,
                         "detect_time": r.get("detect_time"), "recover_time": r.get("recover_time"),
                         "takeover_time": r.get("takeover_time")})
save("e2_failures", rows)
json.dump(PARAMS, open("results/params.json", "w"), indent=1)
