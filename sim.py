"""Discrete-event simulation of three ways to run LLM agents over the question set.

Systems
  single   : ONE agent, one question at a time (baseline). One LLM call writes the SQL; no checker.
  static   : a team of W agents. Questions are dealt out round-robin at the start and each agent
             does all steps of its own questions (plan, work, check). No sharing, no recovery.
  balanced : the proposed design. Every step goes into one shared queue; any free agent takes the
             next step (pull-based load balancing), branch sub-tasks run in parallel on different
             agents, a monitor watches heartbeats and hands a dead agent's step to the next free
             agent (work stealing), and a standby orchestrator takes over if the orchestrator fails.

What is real and what is modelled
  * Questions, exact answers, "plausible wrong" answers and SQL run times are REAL
    (questions_v2.json, sql_times.json, measured on retail.db).
  * LLM call time and the chance an agent makes a mistake are MODELLED with the parameters below.
    They are assumptions until the real-LLM pilot measures them; change them in PARAMS.

Usage: from sim import simulate; simulate(questions, system="balanced", W=4, N=50, seed=1, ...)
"""
import json, math, random, statistics as st
import simpy
from agents import correct

PARAMS = dict(
    llm_median=1.2, llm_sigma=0.45,                    # LLM call time ~ lognormal (seconds)
    mult=dict(plan=1.0, work=1.2, merge=0.6, check=0.8, solo=1.5),
    p_err=dict(single=0.08, chain=0.15, branch=0.12),  # chance the worker's answer is wrong
    p_detect=0.70, p_false_reject=0.03, max_attempts=2,
    handover=0.05,                                     # pass a result from one agent to the next (s)
    hb=1.0, miss=3,                                    # heartbeat every 1 s; dead after 3 missed
    orch_takeover=3.0,                                 # standby orchestrator lease timeout (s)
    slo=120.0, subtasks=3,
)

class Step:
    __slots__ = ("qid", "kind", "sql", "done", "prio", "ready", "prev_end", "start", "agent", "redo")
    def __init__(s, env, qid, kind, sql, prio, prev_end):
        s.qid, s.kind, s.sql, s.prio, s.prev_end = qid, kind, sql, prio, prev_end
        s.done, s.ready, s.start, s.agent, s.redo = env.event(), None, None, None, 0

class Sim:
    def __init__(s, questions, sqlt, system, W, seed, crashes=(), straggler=None, orch_crash=None,
                 arrivals=None, params=None):
        s.P = dict(PARAMS, **(params or {}))
        s.env, s.rng = simpy.Environment(), random.Random(seed)
        s.Q, s.sqlt, s.system = questions, sqlt, system
        s.W = 1 if system == "single" else W
        s.crashes = dict(crashes)                       # agent -> crash time
        s.slow = {straggler[0]: straggler[1]} if straggler else {}
        s.orch_crash = orch_crash
        s.arrivals = arrivals or [0.0] * len(questions)
        s.alive = [True] * s.W; s.busy = [0.0] * s.W; s.current = [None] * s.W
        s.rec, s.events, s.handovers, s.seq = {}, [], [], 0
        s.orch_up = s.env.event(); s.orch_up.succeed()

    # ------------------------------------------------------------ helpers
    def llm(s, kind):
        return s.rng.lognormvariate(math.log(s.P["llm_median"]), s.P["llm_sigma"]) * s.P["mult"][kind]

    def wait_orch(s):
        if not s.orch_up.triggered: yield s.orch_up

    # ------------------------------------------------------------ balanced: shared queue
    def submit(s, qid, kind, sql, prio, prev_end):
        yield s.env.timeout(s.P["handover"] if prev_end is not None else 0)
        yield from s.wait_orch()
        st_ = Step(s.env, qid, kind, sql, prio, prev_end); st_.ready = s.env.now
        s.seq += 1; s.store.put((prio, s.seq, st_))
        yield st_.done
        yield from s.wait_orch()                        # results also pass through the orchestrator
        return s.env.now

    def b_question(s, i, q):
        yield s.env.timeout(s.arrivals[i])
        r = s.rec[q["id"]] = dict(arrive=s.env.now, attempts=0)
        prio = (s.arrivals[i], i)                       # older questions first
        sq, sh, n = s.sqlt[q["id"]], q["shape"], s.P["subtasks"]
        t = yield s.env.process(s.submit(q["id"], "plan", 0, prio, None))
        wrong = False
        while True:
            r["attempts"] += 1
            if sh == "single":
                t = yield s.env.process(s.submit(q["id"], "work", sq, prio, t))
            elif sh == "chain":
                for _ in range(n): t = yield s.env.process(s.submit(q["id"], "work", sq / n, prio, t))
            else:
                ps = [s.env.process(s.submit(q["id"], "work", sq / n, prio, t)) for _ in range(n)]
                res = yield simpy.AllOf(s.env, ps); t = max(res.values())
                t = yield s.env.process(s.submit(q["id"], "merge", 0, prio, t))
            wrong = s.rng.random() < s.P["p_err"][sh]
            t = yield s.env.process(s.submit(q["id"], "check", 0, prio, t))
            reject = (s.rng.random() < s.P["p_detect"]) if wrong else (s.rng.random() < s.P["p_false_reject"])
            if reject and r["attempts"] < s.P["max_attempts"]: continue
            break
        r.update(finish=s.env.now, wrong=wrong)

    def b_agent(s, a):
        while True:
            _, _, step = yield s.store.get()
            if not s.alive[a]: s.store.put((step.prio, -1, step)); return
            step.start, step.agent = s.env.now, a; s.current[a] = step
            if step.prev_end is not None and step.redo == 0:
                s.handovers.append(step.start - step.prev_end)
            if step.redo: s.events.append(dict(ev="restart", t=s.env.now, agent=a, qid=step.qid))
            d = (s.llm(step.kind) + step.sql) * s.slow.get(a, 1.0)
            try:
                yield s.env.timeout(d)
            except simpy.Interrupt:
                s.busy[a] += s.env.now - step.start; return      # crashed mid-step; monitor will re-queue
            s.busy[a] += d; s.current[a] = None
            step.done.succeed(s.env.now)

    def monitor(s, procs):
        last = [0.0] * s.W
        while True:
            yield s.env.timeout(s.P["hb"])
            for a in range(s.W):
                if s.alive[a]: last[a] = s.env.now
                elif last[a] is not None and s.env.now - last[a] >= s.P["hb"] * s.P["miss"]:
                    last[a] = None
                    s.events.append(dict(ev="detect", t=s.env.now, agent=a))
                    step = s.current[a]; s.current[a] = None
                    if step is not None and not step.done.triggered:
                        step.redo += 1; s.store.put((step.prio, -1, step))      # front of its priority
                        s.events.append(dict(ev="requeue", t=s.env.now, agent=a, qid=step.qid))
            if all(not x for x in s.alive): return

    # ------------------------------------------------------------ static / single: own queues
    def s_agent(s, a, mine):
        try:
            yield from s._s_agent(a, mine)
        except simpy.Interrupt:
            return                                      # crashed: this agent's questions are lost

    def _s_agent(s, a, mine):
        for i, q in mine:
            if s.env.now < s.arrivals[i]: yield s.env.timeout(s.arrivals[i] - s.env.now)
            r = s.rec[q["id"]] = dict(arrive=s.arrivals[i], attempts=0, agent=a)
            sq, sh, n = s.sqlt[q["id"]], q["shape"], s.P["subtasks"]
            def work(kind, sql=0.0):
                d = (s.llm(kind) + sql) * s.slow.get(a, 1.0); t0 = s.env.now
                try:
                    yield s.env.timeout(d)
                finally:
                    s.busy[a] += s.env.now - t0
            if s.system == "single":
                yield from work("solo", sq); r["attempts"] = 1
                r.update(finish=s.env.now, wrong=s.rng.random() < s.P["p_err"][sh]); continue
            yield from work("plan")
            while True:
                r["attempts"] += 1
                k = 1 if sh == "single" else n
                for _ in range(k): yield from work("work", sq / k)
                if sh == "branch": yield from work("merge")
                wrong = s.rng.random() < s.P["p_err"][sh]
                yield from work("check")
                reject = (s.rng.random() < s.P["p_detect"]) if wrong else (s.rng.random() < s.P["p_false_reject"])
                if reject and r["attempts"] < s.P["max_attempts"]: continue
                break
            r.update(finish=s.env.now, wrong=wrong)

    # ------------------------------------------------------------ failures
    def crasher(s, a, t, proc):
        yield s.env.timeout(t)
        s.alive[a] = False; s.events.append(dict(ev="crash", t=s.env.now, agent=a))
        if proc.is_alive: proc.interrupt()

    def orch_fail(s, t):
        yield s.env.timeout(t)
        s.orch_up = s.env.event(); s.events.append(dict(ev="orch_crash", t=s.env.now))
        yield s.env.timeout(s.P["orch_takeover"])
        s.orch_up.succeed(); s.events.append(dict(ev="orch_takeover", t=s.env.now))

    # ------------------------------------------------------------ run
    def run(s):
        env = s.env
        if s.system == "balanced":
            s.store = simpy.PriorityStore(env)
            procs = [env.process(s.b_agent(a)) for a in range(s.W)]
            for i, q in enumerate(s.Q): env.process(s.b_question(i, q))
            if s.crashes: env.process(s.monitor(procs))
            if s.orch_crash is not None: env.process(s.orch_fail(s.orch_crash))
        else:
            mine = [[] for _ in range(s.W)]
            for i, q in enumerate(s.Q): mine[i % s.W].append((i, q))
            procs = [env.process(s.s_agent(a, mine[a])) for a in range(s.W)]
        for a, t in s.crashes.items(): env.process(s.crasher(a, t, procs[a]))
        env.run(until=10_000)
        return s.summary()

    def summary(s):
        P, out = s.P, []
        for q in s.Q:
            r = s.rec.get(q["id"])
            if not r or "finish" not in r:
                out.append(dict(id=q["id"], shape=q["shape"], lost=True, correct=False, ok_slo=False, latency=None)); continue
            ans = q["wrong_answer"] if r["wrong"] else q["answer"]
            ok = correct(ans, q["answer"]); lat = r["finish"] - r["arrive"]
            out.append(dict(id=q["id"], shape=q["shape"], lost=False, correct=ok, ok_slo=ok and lat <= P["slo"],
                            latency=lat, attempts=r["attempts"]))
        lats = sorted(o["latency"] for o in out if o["latency"] is not None)
        done = [o for o in out if not o["lost"]]
        end = max((s.rec[o["id"]]["finish"] for o in done), default=0.0)
        start = min(s.arrivals)
        busy = s.busy
        pct = lambda p: lats[min(len(lats) - 1, int(p * len(lats)))] if lats else None
        res = dict(system=s.system, W=s.W, N=len(s.Q), answered=len(done), lost=len(s.Q) - len(done),
                   accuracy=sum(o["correct"] for o in out) / len(out),
                   accuracy_slo=sum(o["ok_slo"] for o in out) / len(out),
                   accuracy_answered=(sum(o["correct"] for o in done) / len(done)) if done else 0,
                   lat_mean=st.mean(lats) if lats else None, lat_p50=pct(.5), lat_p95=pct(.95),
                   makespan=end - start, throughput=60 * len(done) / (end - start) if end > start else 0,
                   util=[b / (end - start) if end > start else 0 for b in busy],
                   balance=(max(busy) / st.mean(busy)) if st.mean(busy) > 0 else None,
                   handover_mean=st.mean(s.handovers) if s.handovers else 0.0,
                   handover_p95=sorted(s.handovers)[int(.95 * len(s.handovers))] if s.handovers else 0.0,
                   events=s.events, per_question=out)
        ev = {e["ev"]: e["t"] for e in s.events}
        if "crash" in ev:
            res["detect_time"] = ev.get("detect", float("nan")) - ev["crash"] if "detect" in ev else None
            res["recover_time"] = ev.get("restart", float("nan")) - ev["crash"] if "restart" in ev else None
        if "orch_crash" in ev: res["takeover_time"] = ev["orch_takeover"] - ev["orch_crash"]
        return res

def load():
    return json.load(open("questions_v2.json")), json.load(open("sql_times.json"))

def simulate(questions, sqlt, **kw):
    return Sim(questions, sqlt, **kw).run()

if __name__ == "__main__":
    Q, T = load(); rng = random.Random(0); qs = rng.sample(Q, 50)
    for sysname in ("single", "static", "balanced"):
        r = simulate(qs, T, system=sysname, W=4, seed=1)
        print(f"{sysname:9s} acc={r['accuracy']:.2f} mean={r['lat_mean']:.1f}s p95={r['lat_p95']:.1f}s "
              f"makespan={r['makespan']:.1f}s thr={r['throughput']:.1f}/min balance={r['balance']:.2f} "
              f"handover={r['handover_mean']:.3f}s lost={r['lost']}")
    r = simulate(qs, T, system="balanced", W=4, seed=1, crashes=[(1, 20.0)])
    print("balanced+crash", {k: r[k] for k in ("accuracy", "lost", "detect_time", "recover_time", "makespan")})
    r = simulate(qs, T, system="static", W=4, seed=1, crashes=[(1, 20.0)])
    print("static+crash  ", {k: r[k] for k in ("accuracy", "lost", "makespan")})
    r = simulate(qs, T, system="balanced", W=4, seed=1, orch_crash=20.0)
    print("balanced+orch ", {k: r[k] for k in ("accuracy", "lost", "takeover_time", "makespan")})
