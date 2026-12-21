"""Run the blackboard / specialist-agent version.

  python run_bb.py --pools planner:2,worker:5,checker:2 --limits planner:1:2,worker:0:5,checker:0:2 --N 40
  --always-on            all specialists awake, no scaling (reference)
  --kill ROLE:i:t        SIGKILL specialist i of ROLE at t seconds
  --kill-sup t           SIGKILL the leader supervisor at t seconds
  --spiky                trickle + two spikes (same workload as the autoscaling experiment)
"""
import argparse, json, os, random, signal, statistics as st, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, os.path.join(ROOT, "redisys"))
from common_r import connect, now, event, step_key
from run_redis import start_redis

def spiky(seed):
    rng = random.Random(seed)
    return [i * 3.0 for i in range(20)] + [10 + rng.random() for _ in range(40)] + [40 + rng.random() for _ in range(40)]

def run(pools, limits, N, seed, always_on=False, arrivals=None, kill=None, kill_sup=None, workdir="/tmp/bbruns", timeout=600):
    os.makedirs(workdir, exist_ok=True)
    qpath = os.path.join(ROOT, "questions_v2.json"); qs = random.Random(seed).sample(json.load(open(qpath)), N)
    rp, r, port = start_redis(workdir)
    for role in pools: r.xgroup_create(f"role:{role}", "role", id="0", mkstream=True)
    py = sys.executable; procs, names = {}, []
    for role, n in pools.items():
        for i in range(n):
            nm = f"{role[0]}{i+1}"; names.append(nm)
            procs[(role, i)] = subprocess.Popen([py, os.path.join(HERE, "specialist.py"), "--role", role, "--name", nm, "--port", str(port),
                "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(seed * 1000 + len(names)),
                "--sleepy", "0" if always_on else "1"], stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{nm}.err"), "a"))
    lim = ",".join(f"{k}:{v[0]}:{v[1]}" for k, v in limits.items())
    sups = {}
    for s in ("s1", "s2"):
        sups[s] = subprocess.Popen([py, os.path.join(HERE, "supervisor.py"), "--name", s, "--port", str(port), "--limits", lim,
                                    "--scale", "0" if always_on else "1"], stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{s}.err"), "a"))
        if s == "s1": time.sleep(0.4)
    t0 = time.time()
    while r.scard("agents:alive") < len(names):
        if time.time() - t0 > 60: raise RuntimeError("specialists did not start")
        time.sleep(0.05)
    time.sleep(0.6)                                    # let the supervisor wake the minimum specialists
    start = now(); arr = arrivals or [0.0] * N; admitted = set()
    def admit(i):
        q = qs[i]; key = step_key(q["id"], "plan", 0, 1); t = start + arr[i]
        r.hset(f"q:{q['id']}", mapping={"arrive": t, "state": "new"})
        r.set(f"posted:{key}", 1)
        r.hset(f"job:{key}", mapping={"qid": q["id"], "kind": "plan", "part": 0, "attempt": 1, "role": "planner", "ready_at": t, "prev_end": ""})
        r.xadd("role:planner", {"job": key}); admitted.add(i)
    kill_t = ks_t = None
    while True:
        el = now() - start
        for i in range(N):
            if i not in admitted and el >= arr[i]: admit(i)
        if kill and kill_t is None and el >= kill[2]:
            os.kill(procs[(kill[0], kill[1])].pid, signal.SIGKILL); kill_t = now(); event(r, "kill_agent", f"{kill[0]}{kill[1]}")
        if kill_sup is not None and ks_t is None and el >= kill_sup:
            os.kill(sups["s1"].pid, signal.SIGKILL); ks_t = now(); event(r, "kill_sup", "s1")
        if int(r.get("q_done") or 0) >= N or el > timeout: break
        time.sleep(0.05)
    end_t = now(); r.set("control:stop", 1)
    for p in list(procs.values()) + list(sups.values()):
        try: p.wait(timeout=5)
        except Exception: p.kill()
    m = metrics(r, qs, start, kill_t, ks_t, names)
    rp.terminate(); rp.wait(); return m

def metrics(r, qs, start, kill_t, ks_t, names):
    N = len(qs); qh = [r.hgetall(f"q:{q['id']}") for q in qs]; done = [h for h in qh if h.get("finish")]
    lats = sorted(float(h["finish"]) - float(h["arrive"]) for h in done)
    end = max((float(h["finish"]) for h in done), default=start)
    roles = r.hgetall("agents:role"); on = {n: None for n in names}; awake_s = {n: 0.0 for n in names}; wakes = 0
    for _, f in r.xrange("events"):
        t, ev, n = float(f["t"]), f["ev"], f["who"]
        if n not in on: continue
        if ev == "wake" and on[n] is None: on[n] = t; wakes += 1
        if ev in ("sleep",) and on[n] is not None:
            awake_s[n] += max(0, min(t, end) - max(on[n], start)); on[n] = None
        if ev == "detect" and on[n] is not None:
            awake_s[n] += max(0, min(t, end) - max(on[n], start)); on[n] = None
    for n in names:
        if on[n] is not None: awake_s[n] += max(0, end - max(on[n], start))
    by_role = {}
    for n, v in awake_s.items(): by_role[roles.get(n, "?")] = by_role.get(roles.get(n, "?"), 0) + v
    per = r.hgetall("stat:llm_per_step"); ev = {}
    for _, f in r.xrange("events"): ev.setdefault(f["ev"], float(f["t"]))
    req = [float(x) for x in (r.hget(k, "requeued_at") for k in r.scan_iter("job:*")) if x]
    pct = lambda xs, p: xs[min(len(xs) - 1, int(p * len(xs)))] if xs else None
    return dict(N=N, answered=len(done), lost=N - len(done), accuracy=sum(int(h.get("correct", 0)) for h in qh) / N,
                lat_mean=st.mean(lats) if lats else None, lat_p95=pct(lats, .95), makespan=end - start,
                awake_agent_s=sum(awake_s.values()), awake_planner_s=by_role.get("planner", 0), awake_worker_s=by_role.get("worker", 0),
                awake_checker_s=by_role.get("checker", 0), wake_events=wakes,
                llm_calls=int(r.get("stat:llm_calls") or 0), duplicate_calls=sum(int(v) - 1 for v in per.values()),
                calls_by_role=json.dumps(r.hgetall("stat:llm_by_role")), late_dropped=int(r.get("stat:late_dropped") or 0),
                detect_time=(ev["detect"] - kill_t) if kill_t and "detect" in ev else None,
                recover_time=(min(req) - kill_t) if kill_t and req else None,
                takeover_time=(ev["takeover"] - ks_t) if ks_t and "takeover" in ev else None,
                scale_log={role: [(float(f["t"]) - start, int(f["depth"]), int(f["awake"])) for _, f in r.xrange(f"scale:{role}")]
                           for role in ("planner", "worker", "checker")})

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pools", default="planner:2,worker:5,checker:2"); ap.add_argument("--limits", default="planner:1:2,worker:0:5,checker:0:2")
    ap.add_argument("--N", type=int, default=40); ap.add_argument("--seed", type=int, default=1); ap.add_argument("--always-on", action="store_true")
    ap.add_argument("--spiky", action="store_true"); ap.add_argument("--kill"); ap.add_argument("--kill-sup", type=float)
    x = ap.parse_args()
    pools = {k: int(v) for k, v in (p.split(":") for p in x.pools.split(","))}
    limits = {p.split(":")[0]: (int(p.split(":")[1]), int(p.split(":")[2])) for p in x.limits.split(",")}
    kill = (x.kill.split(":")[0], int(x.kill.split(":")[1]), float(x.kill.split(":")[2])) if x.kill else None
    m = run(pools, limits, x.N if not x.spiky else 100, x.seed, always_on=x.always_on, arrivals=spiky(x.seed) if x.spiky else None,
            kill=kill, kill_sup=x.kill_sup)
    m.pop("scale_log"); print(json.dumps({k: (round(v, 3) if isinstance(v, float) else v) for k, v in m.items()}, indent=1))
