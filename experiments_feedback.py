"""Extra runs: E8 on v4 hosts, E9 fixed split with a standby, checker sensitivity, overload with different beta,
E16 with more separate processes and CPU use, and E11 with ten seeds. Same two-core machine type, Python 3.13, Redis 7.
  fb_e9b    E9 fixed split WITH a standby orchestrator (isolates the shared queue from the orchestrator failover)
  fb_e8v4   E8 crash tests repeated on v4 async hosts (1 host x 4 slots, 2 hosts x 2 slots), 3 seeds
  fb_beta   sustained overload on the real system (14 questions/s for 60 s on 2x10 async slots), beta = 0..5,
            plus beta = 1 with one host killed at 30 s
  fb_check  checker sensitivity: mistake rate x0.5/x1/x2 and catch rate 0.5/0.7/0.9, with and without the checker
  fb_e16b   1,000 questions at once: 20/40/60/100 separate processes vs async hosts, with machine CPU use sampled
  fb_e11    SQLite vs Redis, 8 agents, 10 seeds at 100 and 500 questions (for confidence intervals and TOST)
  python experiments_feedback.py [part ...]   -> results/fb_*.csv
"""
import csv, os, random, sys, threading, time
import psutil
ROOT = os.path.dirname(os.path.abspath(__file__))
for d in ("redisys", "realsys", ""): sys.path.insert(0, os.path.join(ROOT, d))
QB = os.path.join(ROOT, "questions_big.json")
COLS = ["answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "throughput", "llm_calls", "calls_started",
        "wasted_calls", "duplicate_calls", "agent_mem_mb", "agent_cpu_s", "awake_agent_s", "detect_time", "takeover_time", "restarts"]
CLS = [f"{c}_{k}" for c in ("emergency", "standard", "low") for k in ("mean", "p95", "max")]

class CPU:
    """Samples whole-machine CPU use (all cores, %) every 0.5 s while a run is going."""
    def __enter__(self):
        self.s, self.stop = [], False; psutil.cpu_percent(None)
        def loop():
            while not self.stop: time.sleep(0.5); self.s.append(psutil.cpu_percent(None))
        self.t = threading.Thread(target=loop, daemon=True); self.t.start(); return self
    def __exit__(self, *a):
        self.stop = True; self.t.join()
        busy = [x for x in self.s if x > 5] or [0]          # ignore start-up/shut-down idle samples
        self.mean, self.p95 = sum(busy) / len(busy), sorted(busy)[int(0.95 * (len(busy) - 1))]

def writer(name, extra):
    path = os.path.join(ROOT, "results", f"fb_{name}.csv"); new = not os.path.exists(path)
    f = open(path, "a", newline=""); w = csv.writer(f)
    if new: w.writerow(["setup", "seed", "N"] + extra + COLS + CLS)
    done = set() if new else {(r["setup"], r["seed"], r["N"]) for r in csv.DictReader(open(path))}
    def save(setup, seed, N, m, ext=()):
        bc = m.get("by_class") or {}
        row = [setup, seed, N] + list(ext) + [round(m[c], 4) if isinstance(m.get(c), float) else m.get(c) for c in COLS]
        row += [round(bc[c][k], 2) if c in bc and k in bc[c] else "" for c in ("emergency", "standard", "low") for k in ("mean", "p95", "max")]
        w.writerow(row); f.flush(); print(name, setup, seed, N, m.get("answered"), m.get("lost"), m.get("wasted_calls"), round(m.get("lat_mean") or 0, 2), *ext, flush=True)
    return save, lambda s, seed, N: (s, str(seed), str(N)) in done

def env(**kw):
    for k, v in kw.items(): os.environ[k] = str(v)

parts = sys.argv[1:] or ["e9b", "e8v4", "beta", "check", "e16b", "e11"]
from run_redis_next import run

if "e9b" in parts:
    save, did = writer("e9b", [])
    HARD = dict(crash=(1, 10.0), kill_orch=25.0, crash_after_call=0.02, respawn=True)
    for s in (1, 2, 3):
        if not did("Fixed split + standby orchestrator", s, 100):
            save("Fixed split + standby orchestrator", s, 100, run("static", 4, 100, s, static_standby=True, **HARD))
        if not did("Fixed split, agent killed only", s, 100):
            save("Fixed split, agent killed only", s, 100, run("static", 4, 100, s, crash=(1, 10.0), respawn=True))

if "e8v4" in parts:
    save, did = writer("e8v4", [])
    for s in (1, 2, 3):
        for name, kw in (("v4 1x4: 1 crash", dict(procs=1, slots=4, crash=(0, 10.0))),
                         ("v4 1x4: 2 crashes", dict(procs=1, slots=4, crash=(0, 10.0), kill_orch=25.0)),
                         ("v4 2x2: 1 crash", dict(procs=2, slots=2, crash=(1, 10.0))),
                         ("v4 2x2: 2 crashes", dict(procs=2, slots=2, crash=(1, 10.0), kill_orch=25.0))):
            if not did(name, s, 100):
                save(name, s, 100, run("balanced", 0, 100, s, respawn=True, respawn_killed=True, stall=60, **kw))

if "beta" in parts:
    save, did = writer("beta", ["beta"])
    rng = random.Random(11); arr, t = [], 0.0
    while True:
        t += rng.expovariate(14.0)
        if t >= 60: break
        arr.append(t)
    for beta, crash in ((0, None), (0.5, None), (1, None), (2, None), (5, None), (1, (0, 30.0))):
        name = f"beta={beta}" + (", host killed at 30 s" if crash else ""); env(PRIO_BOOST=beta)
        if not did(name, 1, len(arr)):
            save(name, 1, len(arr), run("balanced", 20, len(arr), 1, qfile=QB, arrivals=arr, procs=2, slots=10, priority=True,
                                        crash=crash, respawn=False, timeout=1800, stall=60), (beta,))
    env(PRIO_BOOST=1.0)

if "check" in parts:
    save, did = writer("check", ["err_scale", "p_detect", "checker"])
    combos = [(e, d, 1) for e in (0.5, 1, 2) for d in (0.5, 0.7, 0.9)] + [(e, 0.7, 0) for e in (0.5, 1, 2)]
    for e, d, chk in combos:
        env(P_ERR_SCALE=e, P_DETECT=d)
        name = f"err x{e}, catch {d}" + ("" if chk else ", no checker")
        for s in (1, 2, 3):
            if not did(name, s, 195):
                save(name, s, 195, run("balanced", 8, 195, s, checker=chk), (e, d, chk))
    env(P_ERR_SCALE=1, P_DETECT=0.7)

if "e16b" in parts:
    save, did = writer("e16b", ["agents", "processes", "cpu_mean", "cpu_p95"])
    for s in (1, 2):
        for name, kw, A, P in [(f"{n} separate processes", dict(W=n), n, n) for n in (20, 40, 60, 100)] + \
                              [(f"Async {p}x{sl}", dict(W=0, procs=p, slots=sl), p * sl, p) for p, sl in ((2, 10), (4, 25), (4, 50), (8, 50))]:
            if did(name, s, 1000): continue
            W = kw.pop("W")
            with CPU() as c: m = run("balanced", W, 1000, s, qfile=QB, stall=60, timeout=1800, **kw)
            save(name, s, 1000, m, (A, P, round(c.mean, 1), round(c.p95, 1)))

if "e11" in parts:
    import run_real
    save, did = writer("e11", [])
    for N in (100, 500):
        for s in range(1, 11):
            if not did("SQLite queue, 8 agents", s, N): save("SQLite queue, 8 agents", s, N, run_real.run("balanced", 8, N, s, qfile=QB))
            if not did("Redis, 8 agents", s, N): save("Redis, 8 agents", s, N, run("balanced", 8, N, s, qfile=QB, timeout=1800, stall=60))
print("ALL DONE", flush=True)
