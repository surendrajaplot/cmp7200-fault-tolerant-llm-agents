"""Run the LangGraph baseline, optionally SIGKILL it at given times and restart it (like a container
platform would) after the same 0.75 s detection delay our heartbeats use. Returns the same metrics."""
import json, os, random, signal, sqlite3, statistics as st, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)

def run(W, N, seed, kills=(), detect=0.75, workdir="/tmp/lgruns", timeout=900):
    os.makedirs(workdir, exist_ok=True)
    qs = random.Random(seed).sample(json.load(open(os.path.join(ROOT, "questions_v2.json"))), N)
    tag = f"lg_W{W}_N{N}_s{seed}_{int(time.time()*1000) % 100000}"
    qf, state = os.path.join(workdir, tag + ".json"), os.path.join(workdir, tag + ".db")
    json.dump(qs, open(qf, "w"))
    cmd = [sys.executable, os.path.join(HERE, "lg_worker.py"), "--W", str(W), "--qfile", qf, "--state", state,
           "--db", os.path.join(ROOT, "retail.db"), "--seed", str(seed)]
    spawn = lambda: subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=open(state + ".err", "a"))
    p = spawn()
    while not os.path.exists(state): time.sleep(0.02)
    c = sqlite3.connect(state, timeout=30)
    while not c.execute("SELECT 1 FROM sqlite_master WHERE name='life'").fetchone(): time.sleep(0.02)
    while not c.execute("SELECT 1 FROM life").fetchone(): time.sleep(0.02)
    start = c.execute("SELECT MIN(t) FROM life").fetchone()[0]
    pending = sorted(kills); kill_times = []; restarts = []
    while True:
        el = time.time() - start
        if pending and el >= pending[0]:
            p.send_signal(signal.SIGKILL); p.wait(); kt = time.time(); kill_times.append(kt); pending.pop(0)
            time.sleep(detect); p = spawn(); restarts.append(time.time())
        if p.poll() is not None and not pending: break
        if el > timeout: p.kill(); break
        time.sleep(0.05)
    done = c.execute("SELECT finish, correct FROM done").fetchall()
    calls = c.execute("SELECT key, t FROM calls").fetchall()
    lats = sorted(f - start for f, _ in done); end = max((f for f, _ in done), default=start)
    per = {}
    for k, _ in calls: per[k] = per.get(k, 0) + 1
    gap = []                                            # time from each kill to the next completed LLM call
    for kt in kill_times:
        nxt = [t for _, t in calls if t > kt]; gap.append(min(nxt) - kt if nxt else None)
    pct = lambda xs, q: xs[min(len(xs) - 1, int(q * len(xs)))] if xs else None
    return dict(system="langgraph", W=W, N=N, seed=seed, kills=len(kill_times), answered=len(done), lost=N - len(done),
                accuracy=sum(x for _, x in done) / N, lat_mean=st.mean(lats) if lats else None, lat_p95=pct(lats, .95),
                makespan=end - start, throughput=60 * len(done) / (end - start) if end > start else 0,
                llm_calls=len(calls), duplicate_calls=sum(v - 1 for v in per.values()),
                calls_started=c.execute("SELECT COUNT(*) FROM started").fetchone()[0],
                wasted_calls=c.execute("SELECT COUNT(*) FROM started").fetchone()[0] - len(per),
                pause_after_kill=st.mean([g for g in gap if g is not None]) if any(g is not None for g in gap) else None)

if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(); ap.add_argument("--W", type=int, default=4); ap.add_argument("--N", type=int, default=40)
    ap.add_argument("--seed", type=int, default=1); ap.add_argument("--kill", default="")
    x = ap.parse_args()
    r = run(x.W, x.N, x.seed, kills=[float(k) for k in x.kill.split(",") if k])
    print(json.dumps({k: (round(v, 3) if isinstance(v, float) else v) for k, v in r.items()}, indent=1))
