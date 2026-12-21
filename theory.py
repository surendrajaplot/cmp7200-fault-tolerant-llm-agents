"""Queueing theory for capacity planning (supervisor's point 4): expected queue length, waiting time and the
number of agents needed at peak load. Uses the M/G/c model already validated in e1b_model.csv.

  rho  = lambda * k * E[S] / c              how busy the agents are (must stay below 1)
  Pw   = ErlangC(c, a), a = lambda*k*E[S]   chance a step has to wait
  Wq   = Pw * E[S] / (c - a) * (1 + Cs^2)/2 mean wait per step (Allen-Cunneen)
  Lq   = lambda * k * Wq                    mean number of steps waiting (Little's law)
  T    = cp * (Wq + E[S]) + (cp - 1) * h    mean response time per question
Burst of N questions with deadline D:  c >= N * k * E[S] / D   (all work must fit in the window)
"""
import json, math, csv
from sim import load, PARAMS
Q, T = load()

# --- the same M/G/c helpers as experiments.py (copied so importing does not re-run the experiments)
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


k, ES_real, cs2, cp = step_stats(Q)                    # with the real-model timing (median 1.2 s per call)
h = PARAMS["handover"]

def model(lam_per_min, c, ES):
    lam = lam_per_min / 60; a = lam * k * ES
    if a >= c: return None
    pw = erlang_c(c, a); wq = pw * ES / (c - a) * (1 + cs2) / 2
    return dict(rho=a / c, p_wait=pw, wq=wq, lq=lam * k * wq, T=cp * (wq + ES) + (cp - 1) * h)

def agents_needed(lam_per_min, ES, target_T):
    for c in range(1, 200):
        m = model(lam_per_min, c, ES)
        if m and m["T"] <= target_T: return c, m
    return None, None

rows = []
print(f"k={k:.2f} steps/question, E[S]={ES_real:.2f} s per step, Cs^2={cs2:.2f}, critical path={cp:.2f} steps")
for lam in (10, 30, 60, 120, 240, 480):
    for target in (10, 15, 30):
        c, m = agents_needed(lam, ES_real, target)
        rows.append(dict(kind="steady", load_per_min=lam, target_s=target, agents=c, rho=round(m["rho"], 2), p_wait=round(m["p_wait"], 3),
                         queue_len=round(m["lq"], 2), mean_wait_step_s=round(m["wq"], 2), response_s=round(m["T"], 2)))
for N in (50, 100, 200, 1000):
    for D in (30, 60, 120):
        rows.append(dict(kind="burst", load_per_min=N, target_s=D, agents=math.ceil(N * k * ES_real / D)))
with open("results/capacity_plan.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
for x in rows: print(x)
