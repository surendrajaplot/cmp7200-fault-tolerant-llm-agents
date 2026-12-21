"""Run the Redis version: start a fresh redis-server, orchestrator(s) and agent processes, send a burst of
questions, inject failures, and compute the metrics.

Failures
  --crash i:t          SIGKILL agent i at t seconds (not restarted)
  --freeze i:t:d       SIGSTOP agent i at t for d seconds, then SIGCONT (a 'zombie' that comes back)
  --kill-orch t        SIGKILL the leader orchestrator at t
  --slow i:x           agent i is x times slower
  --crash-after-call p every agent dies with probability p right after paying for an LLM call; a supervisor
                       restarts it under the same name (like Kubernetes would)
  --dedupe 0|1         duplicate-call safeguard off/on
"""
import argparse, json, os, random, signal, statistics as st, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common_r import CFG, GROUP, ORCH_GROUP, connect, now, event, streams, step_key

PORT = [6390]

def free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]

def start_redis(workdir):
    port = free_port()
    p = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--appendonly", "no", "--dir", workdir,
                          "--daemonize", "no", "--loglevel", "warning"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    r = connect(port)
    for _ in range(100):
        try:
            r.ping(); return p, r, port
        except Exception: time.sleep(0.05)
    raise RuntimeError("redis did not start")

def run(system, W, N, seed, crash=None, freeze=None, kill_orch=None, slow=None, crash_after_call=0.0, dedupe=1,
        respawn=False, workdir="/tmp/redisruns", timeout=900):
    os.makedirs(workdir, exist_ok=True)
    qpath = os.path.join(ROOT, "questions_v2.json"); qs = random.Random(seed).sample(json.load(open(qpath)), N)
    W = 1 if system == "single" else W; names = [f"a{i+1}" for i in range(W)]
    rp, r, port = start_redis(workdir)
    for nm in (names if system != "balanced" else [None]):
        for s in streams(system, nm): r.xgroup_create(s, GROUP, id="0", mkstream=True)
    r.xgroup_create("done", ORCH_GROUP, id="0", mkstream=True)
    py = sys.executable

    def spawn_agent(i):
        n = names[i]; sl = slow[1] if slow and slow[0] == i else 1.0
        return subprocess.Popen([py, os.path.join(HERE, "agent_r.py"), "--name", n, "--port", str(port), "--mode", system,
                                 "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(seed * 1000 + i),
                                 "--slow", str(sl), "--dedupe", str(dedupe), "--crash-after-call", str(crash_after_call)],
                                stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{n}.err"), "a"))
    agents = {i: spawn_agent(i) for i in range(W)}
    orchs = {}
    for o in (["o1", "o2"] if system == "balanced" else ["o1"]):
        orchs[o] = subprocess.Popen([py, os.path.join(HERE, "orch_r.py"), "--name", o, "--port", str(port), "--mode", system,
                                     "--questions", qpath], stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{o}.err"), "a"))
        if o == "o1": time.sleep(0.4)
    t0 = time.time()
    while r.scard("agents:alive") < W:
        if time.time() - t0 > 60: raise RuntimeError("agents did not start")
        time.sleep(0.05)

    start = now()
    pipe = r.pipeline()
    for i, q in enumerate(qs):
        assigned = names[i % W] if system != "balanced" else ""
        kind = "solo" if system == "single" else "plan"; tid = step_key(q["id"], kind, 0, 1)
        pipe.hset(f"q:{q['id']}", mapping={"arrive": start, "idx": i, "assigned": assigned, "state": "new"})
        pipe.hset(f"task:{tid}", mapping={"qid": q["id"], "kind": kind, "part": 0, "attempt": 1, "ready_at": start, "prev_end": "", "redo": 0})
        pipe.xadd(streams(system, assigned or None)[1], {"tid": tid})
    pipe.execute(); event(r, "burst", "runner", {"N": N})

    killed, kill_t, okill_t, frozen = set(), None, None, None
    while True:
        el = now() - start
        if crash and kill_t is None and el >= crash[1]:
            os.kill(agents[crash[0]].pid, signal.SIGKILL); killed.add(names[crash[0]]); kill_t = now(); event(r, "kill_agent", names[crash[0]])
        if freeze and frozen is None and el >= freeze[1]:
            os.kill(agents[freeze[0]].pid, signal.SIGSTOP); frozen = now(); event(r, "freeze", names[freeze[0]])
        if freeze and frozen and frozen > 0 and now() - frozen >= freeze[2]:
            os.kill(agents[freeze[0]].pid, signal.SIGCONT); event(r, "unfreeze", names[freeze[0]]); frozen = -1
        if kill_orch is not None and okill_t is None and el >= kill_orch:
            os.kill(orchs["o1"].pid, signal.SIGKILL); okill_t = now(); event(r, "kill_orch", "o1")
        if respawn:
            for i, p in agents.items():
                if p.poll() is not None and names[i] not in killed:
                    time.sleep(0.2); agents[i] = spawn_agent(i); r.incr("stat:restarts")
        done = int(r.get("q_done") or 0)
        if done >= N: break
        if killed and system != "balanced":
            left = [q["id"] for q in qs if r.hget(f"q:{q['id']}", "state") != "done"]
            if all(r.hget(f"q:{x}", "assigned") in killed for x in left): break
        if el > timeout: break
        time.sleep(0.05)
    r.set("control:stop", 1)
    for p in list(agents.values()) + list(orchs.values()):
        try:
            if p.poll() is None: os.kill(p.pid, signal.SIGCONT)
            p.wait(timeout=5)
        except Exception: p.kill()
    m = metrics(r, system, W, qs, start, kill_t, okill_t, dedupe)
    rp.terminate(); rp.wait()
    return m

def metrics(r, system, W, qs, start, kill_t, okill_t, dedupe):
    N = len(qs); qh = [r.hgetall(f"q:{q['id']}") for q in qs]
    done = [h for h in qh if h.get("finish")]
    lats = sorted(float(h["finish"]) - float(h["arrive"]) for h in done)
    end = max((float(h["finish"]) for h in done), default=start)
    busy, ho, steps = {}, [], 0
    for key in r.scan_iter("task:*", count=1000):
        t = r.hgetall(key); steps += 1
        if t.get("finished_at") and t.get("started_at"):
            o = t.get("finished_by"); busy[o] = busy.get(o, 0) + float(t["finished_at"]) - float(t["started_at"])
        if t.get("prev_end") and t.get("first_start") and int(t.get("redo", 0)) == 0:
            ho.append(float(t["first_start"]) - float(t["prev_end"]))
    ho.sort(); bv = list(busy.values()) or [0]
    per = r.hgetall("stat:llm_per_step"); calls = int(r.get("stat:llm_calls") or 0)
    ev = {}
    for _, f in r.xrange("events"): ev.setdefault(f["ev"], float(f["t"]))
    restarts = [float(r.hget(k, "first_restart") or 0) for k in []]
    requeued = [float(t) for t in (r.hget(k, "requeued_at") for k in r.scan_iter("task:*")) if t]
    pct = lambda xs, p: xs[min(len(xs) - 1, int(p * len(xs)))] if xs else None
    return dict(system=system, W=W, N=N, dedupe=dedupe, answered=len(done), lost=N - len(done),
                accuracy=sum(int(h.get("correct", 0)) for h in qh) / N,
                lat_mean=st.mean(lats) if lats else None, lat_p95=pct(lats, .95), makespan=end - start,
                throughput=60 * len(done) / (end - start) if end > start else 0,
                balance=max(bv) / st.mean(bv) if st.mean(bv) > 0 else None,
                handover_mean=st.mean(ho) if ho else 0, handover_p95=pct(ho, .95) or 0,
                llm_calls=calls, unique_steps=len(per), duplicate_calls=sum(int(v) - 1 for v in per.values()),
                llm_reused=int(r.get("stat:llm_reused") or 0), skipped_done=int(r.get("stat:skipped_done") or 0),
                late_dropped=int(r.get("stat:late_dropped") or 0), restarts=int(r.get("stat:restarts") or 0),
                crashes_after_call=sum(1 for _, f in r.xrange("events") if f["ev"] == "crash_after_call"),
                detect_time=(ev["detect"] - kill_t) if kill_t and "detect" in ev else None,
                recover_time=(min(requeued) - kill_t) if kill_t and requeued else None,
                takeover_time=(ev["takeover"] - okill_t) if okill_t and "takeover" in ev else None)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--system", default="balanced"); ap.add_argument("--W", type=int, default=4); ap.add_argument("--N", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1); ap.add_argument("--crash"); ap.add_argument("--freeze"); ap.add_argument("--slow")
    ap.add_argument("--kill-orch", type=float); ap.add_argument("--crash-after-call", type=float, default=0.0)
    ap.add_argument("--dedupe", type=int, default=1); ap.add_argument("--respawn", action="store_true")
    x = ap.parse_args()
    sp = lambda s, f: tuple(f(v) if j else int(v) for j, v in enumerate(s.split(":"))) if s else None
    r = run(x.system, x.W, x.N, x.seed, crash=sp(x.crash, float), freeze=sp(x.freeze, float), slow=sp(x.slow, float),
            kill_orch=x.kill_orch, crash_after_call=x.crash_after_call, dedupe=x.dedupe, respawn=x.respawn)
    print(json.dumps({k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()}, indent=1))
