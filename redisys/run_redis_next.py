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
from common_r import CFG, GROUP, ORCH_GROUP, PRI_STREAMS, connect, now, event, streams, step_key, pri_stream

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
        respawn=False, workdir="/tmp/redisruns", timeout=900, arrivals=None, autoscale=None,
        monitor=1, checker=1, standby=1, respawn_killed=False, restart_delay=0.75, stall=15.0, qfile=None,
        procs=None, slots=None, priority=False, static_standby=False):
    """procs/slots: run async hosts instead (procs processes x slots agents each); W is then procs*slots."""
    """arrivals: list of arrival offsets (seconds) per question; None = all at once.
    autoscale: dict(min=, max=, target=, cooldown=) -> agents start asleep and a scaler wakes them."""
    os.makedirs(workdir, exist_ok=True)
    qpath = qfile or os.path.join(ROOT, "questions_v2.json"); allq = json.load(open(qpath))
    qs = random.Random(seed).sample(allq, N) if N <= len(allq) else allq[:N]
    W = 1 if system == "single" else W; names = [f"a{i+1}" for i in range(W)]
    assert not priority or procs, "priority scheduling is implemented in the async agent hosts (procs=...)"
    crng = random.Random(seed + 7)                                  # priority class per question: 10% / 60% / 30%
    cls = {q["id"]: next(c for c, cum in (("emergency", .10), ("standard", .70), ("low", 1.01)) if crng.random() < cum) for q in qs}
    rp, r, port = start_redis(workdir)
    for nm in (names if system != "balanced" else [None]):
        for s in streams(system, nm): r.xgroup_create(s, GROUP, id="0", mkstream=True)
    if priority:
        for ps_ in PRI_STREAMS: r.xgroup_create(ps_, GROUP, id="0", mkstream=True)
    r.xgroup_create("done", ORCH_GROUP, id="0", mkstream=True)
    py = sys.executable

    def spawn_agent(i):
        n = names[i]; sl = slow[1] if slow and slow[0] == i else 1.0
        return subprocess.Popen([py, os.path.join(HERE, "agent_r_next.py"), "--name", n, "--port", str(port), "--mode", system,
                                 "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(seed * 1000 + i),
                                 "--slow", str(sl), "--dedupe", str(dedupe), "--crash-after-call", str(crash_after_call),
                                 "--sleepy", "1" if autoscale and i >= autoscale["min"] else "0"],
                                stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{n}.err"), "a"))
    if procs:
        W = procs * slots; names = [f"p{j+1}s{i}" for j in range(procs) for i in range(slots)]
        def spawn_agent(j):
            awake = slots if not autoscale else max(0, min(slots, autoscale["min"] - j * slots))   # first `min` slots start awake
            return subprocess.Popen([py, os.path.join(HERE, "agent_async.py"), "--name", f"p{j+1}", "--slots", str(slots), "--port", str(port),
                                     "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(seed * 1000 + j),
                                     "--dedupe", str(dedupe), "--awake", str(awake), "--priority", "1" if priority else "0"],
                                    stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"p{j+1}.err"), "a"))
        agents = {j: spawn_agent(j) for j in range(procs)}
    else:
        agents = {i: spawn_agent(i) for i in range(W)}
    orchs = {}
    for o in (["o1", "o2"] if (system == "balanced" or static_standby) and standby else ["o1"]):
        orchs[o] = subprocess.Popen([py, os.path.join(HERE, "orch_r.py"), "--name", o, "--port", str(port), "--mode", system,
                                     "--questions", qpath, "--monitor", str(monitor), "--checker", str(checker),
                                     "--priority", "1" if priority else "0"], stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"{o}.err"), "a"))
        if o == "o1": time.sleep(0.4)
    scaler = None
    if autoscale:
        scaler = subprocess.Popen([py, os.path.join(HERE, "scaler_r.py"), "--port", str(port), "--agents", ",".join(names),
                                   "--min", str(autoscale["min"]), "--max", str(autoscale.get("max", W)),
                                   "--target", str(autoscale.get("target", 2)), "--cooldown", str(autoscale.get("cooldown", 2)),
                                   "--policy", autoscale.get("policy", "queue"), "--target_time", str(autoscale.get("target_time", 2.0))],
                                  stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, "scaler.err"), "a"))
        orchs["scaler"] = scaler
    t0 = time.time()
    while r.scard("agents:alive") < W:
        if time.time() - t0 > 60: raise RuntimeError("agents did not start")
        time.sleep(0.05)

    start = now()
    arr = arrivals or [0.0] * len(qs)
    def admit(i, q, t):
        assigned = names[i % W] if system != "balanced" else ""
        kind = "solo" if system == "single" else "plan"; tid = step_key(q["id"], kind, 0, 1)
        p = r.pipeline()
        p.hset(f"q:{q['id']}", mapping={"arrive": t, "idx": i, "assigned": assigned, "state": "new", "cls": cls[q["id"]]})
        p.hset(f"task:{tid}", mapping={"qid": q["id"], "kind": kind, "part": 0, "attempt": 1, "ready_at": t, "prev_end": "", "redo": 0})
        p.xadd(pri_stream(cls[q["id"]]) if priority else streams(system, assigned or None)[1], {"tid": tid, "t": t}); p.execute()
    admitted = set()
    pipe = r.pipeline()
    for i, q in enumerate(qs):
        if arr[i] > 0: continue
        admitted.add(i)
        assigned = names[i % W] if system != "balanced" else ""
        kind = "solo" if system == "single" else "plan"; tid = step_key(q["id"], kind, 0, 1)
        pipe.hset(f"q:{q['id']}", mapping={"arrive": start, "idx": i, "assigned": assigned, "state": "new", "cls": cls[q["id"]]})
        pipe.hset(f"task:{tid}", mapping={"qid": q["id"], "kind": kind, "part": 0, "attempt": 1, "ready_at": start, "prev_end": "", "redo": 0})
        pipe.xadd(pri_stream(cls[q["id"]]) if priority else streams(system, assigned or None)[1], {"tid": tid, "t": start})
    pipe.execute(); event(r, "burst", "runner", {"N": N})

    killed, kill_t, okill_t, frozen = set(), None, None, None
    last_done, last_change = 0, now()
    while True:
        el = now() - start
        for i, q in enumerate(qs):
            if i not in admitted and el >= arr[i]: admit(i, q, start + arr[i]); admitted.add(i)
        if crash and kill_t is None and el >= crash[1]:
            os.kill(agents[crash[0]].pid, signal.SIGKILL); killed.add(names[crash[0]]); kill_t = now(); event(r, "kill_agent", names[crash[0]])
        if freeze and frozen is None and el >= freeze[1]:
            os.kill(agents[freeze[0]].pid, signal.SIGSTOP); frozen = now(); event(r, "freeze", names[freeze[0]])
        if freeze and frozen and frozen > 0 and now() - frozen >= freeze[2]:
            os.kill(agents[freeze[0]].pid, signal.SIGCONT); event(r, "unfreeze", names[freeze[0]]); frozen = -1
        if kill_orch is not None and okill_t is None and el >= kill_orch:
            lead = r.get("leader") or "o1"; lead = lead if lead in orchs else "o1"   # kill the CURRENT leader
            os.kill(orchs[lead].pid, signal.SIGKILL); okill_t = now(); event(r, "kill_orch", lead)
        if respawn:
            for i, p in agents.items():
                if p.poll() is not None and (names[i] not in killed or respawn_killed):
                    time.sleep(restart_delay if names[i] in killed else 0.2); agents[i] = spawn_agent(i); r.incr("stat:restarts")
                    killed.discard(names[i])
        done = int(r.get("q_done") or 0)
        if done >= N: break
        if done != last_done: last_done, last_change = done, now()
        elif now() - last_change > stall and len(admitted) == N: event(r, "stalled", "runner"); break   # no progress: the rest is lost
        if killed and system != "balanced":
            left = [q["id"] for q in qs if r.hget(f"q:{q['id']}", "state") != "done"]
            if all(r.hget(f"q:{x}", "assigned") in killed for x in left): break
        if el > timeout: break
        time.sleep(0.05)
    try:
        import psutil
        ps_ = [psutil.Process(p.pid) for p in agents.values() if p.poll() is None]
        mem_mb = sum(x.memory_info().rss for x in ps_) / 2**20
        cpu_s = sum(sum(x.cpu_times()[:2]) for x in ps_)
    except Exception:
        mem_mb = cpu_s = None
    r.set("control:stop", 1)
    for p in list(agents.values()) + list(orchs.values()):
        try:
            if p.poll() is None: os.kill(p.pid, signal.SIGCONT)
            p.wait(timeout=5)
        except Exception: p.kill()
    m = metrics(r, system, W, qs, start, kill_t, okill_t, dedupe)
    m.update(agent_mem_mb=mem_mb, agent_cpu_s=cpu_s, processes=len(agents))
    m.update(awake_cost(r, names, start, now() if not m["answered"] else start + m["makespan"], autoscale))
    m["scale_log"] = [(float(f["t"]) - start, int(f["depth"]), int(f["awake"])) for _, f in r.xrange("scale")] if autoscale else []
    rp.terminate(); rp.wait()
    return m

def awake_cost(r, names, start, end, autoscale):
    """Compute cost: agent-seconds spent awake between the first arrival and the last answer."""
    if not autoscale: return {"awake_agent_s": len(names) * (end - start), "awake_mean": len(names)}
    first = set(names[: autoscale["min"]]); intervals = {n: [] for n in names}; on = {n: (start if n in first else None) for n in names}
    for _, f in r.xrange("events"):
        t, ev, n = float(f["t"]), f["ev"], f["who"]
        if n not in on: continue
        if ev == "wake" and on[n] is None: on[n] = max(t, start)
        if ev == "sleep" and on[n] is not None: intervals[n].append((on[n], t)); on[n] = None
    for n in names:
        if on[n] is not None: intervals[n].append((on[n], end))
    tot = sum(max(0, min(b, end) - max(a, start)) for iv in intervals.values() for a, b in iv)
    return {"awake_agent_s": tot, "awake_mean": tot / (end - start) if end > start else 0}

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
    lat_list = sorted((float(h["arrive"]) - start, float(h["finish"]) - float(h["arrive"])) for h in done)
    by_cls = {}
    for h in done: by_cls.setdefault(h.get("cls", "standard"), []).append(float(h["finish"]) - float(h["arrive"]))
    by_cls = {c: dict(n=len(v), mean=st.mean(v), p95=sorted(v)[min(len(v) - 1, int(.95 * len(v)))], max=max(v)) for c, v in by_cls.items()}
    return dict(lat_list=lat_list, by_class=by_cls, system=system, W=W, N=N, dedupe=dedupe, answered=len(done), lost=N - len(done),
                accuracy=sum(int(h.get("correct", 0)) for h in qh) / N,
                lat_mean=st.mean(lats) if lats else None, lat_p95=pct(lats, .95), makespan=end - start,
                throughput=60 * len(done) / (end - start) if end > start else 0,
                balance=max(bv) / st.mean(bv) if st.mean(bv) > 0 else None,
                handover_mean=st.mean(ho) if ho else 0, handover_p95=pct(ho, .95) or 0,
                llm_calls=calls, unique_steps=len(per), duplicate_calls=sum(int(v) - 1 for v in per.values()),
                calls_started=sum(int(v) for v in r.hgetall("stat:llm_started").values()),
                wasted_calls=sum(int(v) for v in r.hgetall("stat:llm_started").values()) - len(per),
                llm_reused=int(r.get("stat:llm_reused") or 0), skipped_done=int(r.get("stat:skipped_done") or 0),
                late_dropped=int(r.get("stat:late_dropped") or 0), restarts=int(r.get("stat:restarts") or 0),
                crashes_after_call=sum(1 for _, f in r.xrange("events") if f["ev"] == "crash_after_call"),
                detect_time=(ev["detect"] - kill_t) if kill_t and "detect" in ev else None,
                recover_time=(min(requeued) - kill_t) if kill_t and requeued else None,
                takeover_time=next((float(f["t"]) - okill_t for _, f in r.xrange("events")                 # first take-over AFTER the kill
                                    if okill_t and f["ev"] == "takeover" and float(f["t"]) >= okill_t), None))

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
