"""Start the real system (orchestrators + agent processes), send a burst of questions, inject
failures with real SIGKILLs, wait for the result and compute the metrics from queue.db.

  python run_real.py --system balanced --W 4 --N 50 --seed 1 [--crash 1:5.0] [--slow 0:4] [--kill-orch 8.0]
"""
import argparse, json, os, random, signal, statistics as st, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common import SCHEMA, CFG, connect, now, event

def run(system, W, N, seed, crash=None, slow=None, kill_orch=None, workdir="/tmp/realruns", timeout=900, questions=None,
        provider="standin", model="claude-haiku-5-5", qfile=None):
    os.makedirs(workdir, exist_ok=True)
    qpath = qfile or os.path.join(ROOT, "questions_v2.json"); allq = json.load(open(qpath))
    qs = questions or (random.Random(seed).sample(allq, N) if N <= len(allq) else allq[:N])
    W = 1 if system == "single" else W
    tag = f"{system}_W{W}_N{N}_s{seed}_{int(time.time()*1000)%100000}"
    qdb = os.path.join(workdir, tag + ".db")
    for ext in ("", "-wal", "-shm"):
        if os.path.exists(qdb + ext): os.remove(qdb + ext)
    con = connect(qdb); con.executescript(SCHEMA)
    names = [f"a{i+1}" for i in range(W)]
    py = sys.executable
    agents = {}
    for i, n in enumerate(names):
        sl = slow[1] if slow and slow[0] == i else 1.0
        agents[n] = subprocess.Popen([py, os.path.join(HERE, "agent.py"), "--name", n, "--queue", qdb, "--questions", qpath,
                                      "--db", os.path.join(ROOT, "retail.db"), "--slow", str(sl), "--seed", str(seed * 1000 + i),
                                      "--provider", provider, "--model", model],
                                     stdout=subprocess.DEVNULL, stderr=open(qdb + f".{n}.err", "w"))
    orchs = {}
    for o in (["o1", "o2"] if system == "balanced" else ["o1"]):
        orchs[o] = subprocess.Popen([py, os.path.join(HERE, "orchestrator.py"), "--name", o, "--queue", qdb, "--questions", qpath,
                                     "--mode", system], stdout=subprocess.DEVNULL, stderr=open(qdb + f".{o}.err", "w"))
        if o == "o1": time.sleep(0.4)                    # o1 becomes leader, o2 is the standby
    t_wait = time.time()
    while con.execute("SELECT COUNT(*) FROM heartbeats").fetchone()[0] < W:
        if time.time() - t_wait > 60: raise RuntimeError("agents did not start")
        time.sleep(0.05)

    # ---- the burst: all N questions arrive now
    start = now(); con.execute("BEGIN")
    for i, q in enumerate(qs):
        assigned = names[i % W] if system in ("static", "single") else None
        con.execute("INSERT INTO questions(qid,idx,shape,arrive,assigned,state) VALUES(?,?,?,?,?,'new')", (q["id"], i, q["shape"], start, assigned))
        con.execute("INSERT INTO tasks(qid,kind,part,attempt,prio,status,assigned,ready_at) VALUES(?,?,0,1,?,'ready',?,?)",
                    (q["id"], "solo" if system == "single" else "plan", start + i * 1e-6, assigned, start))
    con.execute("COMMIT"); event(con, "burst", "runner", {"N": len(qs)})

    killed, kill_t, orch_kill_t = set(), None, None
    while True:
        el = now() - start
        if crash and kill_t is None and el >= crash[1]:
            n = names[crash[0]]; os.kill(agents[n].pid, signal.SIGKILL); killed.add(n); kill_t = now()
            event(con, "kill_agent", n)
        if kill_orch is not None and orch_kill_t is None and el >= kill_orch:
            os.kill(orchs["o1"].pid, signal.SIGKILL); orch_kill_t = now(); event(con, "kill_orch", "o1")
        left = con.execute("SELECT COUNT(*) FROM questions WHERE state<>'done'").fetchone()[0]
        if left == 0: break
        if killed and system != "balanced":
            # baselines: stop when every unfinished question belongs to a dead agent
            alive_left = con.execute(f"SELECT COUNT(*) FROM questions WHERE state<>'done' AND assigned NOT IN ({','.join('?'*len(killed))})",
                                     tuple(killed)).fetchone()[0]
            if alive_left == 0: break
        if el > timeout: break
        time.sleep(0.05)
    end_wall = now()
    con.execute("INSERT OR REPLACE INTO control VALUES('stop','1')")
    for p in list(agents.values()) + list(orchs.values()):
        try: p.wait(timeout=5)
        except subprocess.TimeoutExpired: p.kill()
    return metrics(con, system, W, len(qs), start, kill_t, orch_kill_t, tag)

def metrics(con, system, W, N, start, kill_t, orch_kill_t, tag):
    rows = con.execute("SELECT qid, arrive, finish, correct FROM questions").fetchall()
    done = [r for r in rows if r[2] is not None]
    lats = sorted(r[2] - r[1] for r in done)
    end = max((r[2] for r in done), default=start)
    busy = {}
    for owner, d in con.execute("SELECT owner, finished_at-started_at FROM tasks WHERE status='done'"):
        busy[owner] = busy.get(owner, 0) + d
    bv = list(busy.values()) or [0]
    ho = sorted(r[0] for r in con.execute("SELECT started_at-prev_end FROM tasks WHERE prev_end IS NOT NULL AND started_at IS NOT NULL AND redo=0"))
    pct = lambda xs, p: xs[min(len(xs) - 1, int(p * len(xs)))] if xs else None
    ev = {}
    for t, e in con.execute("SELECT t, ev FROM events ORDER BY t"): ev.setdefault(e, t)
    restart = con.execute("SELECT MIN(started_at) FROM tasks WHERE redo>0 AND started_at>?", (kill_t or 0,)).fetchone()[0]
    out = dict(system=system, W=W, N=N, answered=len(done), lost=N - len(done),
               accuracy=sum(r[3] or 0 for r in rows) / N, accuracy_answered=(sum(r[3] for r in done) / len(done)) if done else 0,
               lat_mean=st.mean(lats) if lats else None, lat_p50=pct(lats, .5), lat_p95=pct(lats, .95),
               makespan=end - start, throughput=60 * len(done) / (end - start) if end > start else 0,
               balance=max(bv) / st.mean(bv) if st.mean(bv) > 0 else None,
               handover_mean=st.mean(ho) if ho else 0, handover_p95=pct(ho, .95) or 0,
               detect_time=(ev["detect"] - kill_t) if kill_t and "detect" in ev else None,
               recover_time=(restart - kill_t) if kill_t and restart else None,
               takeover_time=(ev["takeover"] - orch_kill_t) if orch_kill_t and "takeover" in ev else None,
               late_dropped=con.execute("SELECT COUNT(*) FROM events WHERE ev='late_result_dropped'").fetchone()[0],
               tasks=con.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], run=tag)
    return out

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--system", default="balanced"); ap.add_argument("--W", type=int, default=4); ap.add_argument("--N", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1); ap.add_argument("--crash"); ap.add_argument("--slow"); ap.add_argument("--kill-orch", type=float)
    ap.add_argument("--provider", default="standin"); ap.add_argument("--model", default="claude-haiku-5-5")
    x = ap.parse_args()
    crash = (int(x.crash.split(":")[0]), float(x.crash.split(":")[1])) if x.crash else None
    slow = (int(x.slow.split(":")[0]), float(x.slow.split(":")[1])) if x.slow else None
    r = run(x.system, x.W, x.N, x.seed, crash=crash, slow=slow, kill_orch=x.kill_orch, provider=x.provider, model=x.model)
    print(json.dumps({k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()}, indent=1))
