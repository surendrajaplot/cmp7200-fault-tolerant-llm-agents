"""One-command check that every part of the system runs (about 3 minutes, small sizes).
  python smoke_test.py
Each line prints PASS/FAIL with the key numbers. Needs redis-server on the PATH and retail.db (see README)."""
import json, os, subprocess, sys, time
ROOT = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(ROOT, "redisys")); sys.path.insert(0, ROOT)
QB = os.path.join(ROOT, "questions_big.json"); results = []
def check(name, ok, info):
    results.append(ok); print(("PASS " if ok else "FAIL ") + name + "  " + json.dumps(info), flush=True)
def j(cmd):
    out = subprocess.run([sys.executable] + cmd, cwd=ROOT, capture_output=True, text=True, timeout=600).stdout
    return json.loads(out[out.index("{"):out.rindex("}") + 1])
t0 = time.time()
m = j(["realsys/run_real.py", "--system", "balanced", "--W", "4", "--N", "20", "--crash", "1:3"])
check("v1 SQLite queue, 4 agents, one killed", m["lost"] == 0, {k: m[k] for k in ("answered", "lost", "accuracy")})
from run_redis_next import run
m = run("balanced", 8, 80, 1, crash=(1, 2.0), kill_orch=3.0)
check("v2 Redis, agent + orchestrator killed", m["lost"] == 0 and m["takeover_time"] is not None,
      {k: round(m[k], 3) if isinstance(m[k], float) else m[k] for k in ("answered", "lost", "detect_time", "takeover_time")})
m = run("balanced", 4, 40, 1, crash_after_call=0.05, dedupe=1, respawn=True)
check("v2 duplicate-call safeguard", m["lost"] == 0 and m["duplicate_calls"] == 0, {k: m[k] for k in ("answered", "lost", "duplicate_calls", "llm_reused")})
m = run("balanced", 20, 150, 1, qfile=QB, autoscale=dict(min=4, max=20, target=2, cooldown=2.0, policy="step", target_time=2.0))
mx = max(a for _, _, a in m["scale_log"])
check("v3 autoscaler (step rule), pool 20", m["lost"] == 0 and mx > 4, {"answered": m["answered"], "max_awake": mx})
m = run("balanced", 20, 300, 1, qfile=QB, procs=2, slots=10, priority=True, crash=(1, 4.0))
bc = m["by_class"]
check("v4 async + FIFO+priority, host killed", m["lost"] == 0 and bc["emergency"]["mean"] < bc["low"]["mean"],
      {"answered": m["answered"], "lost": m["lost"], "emergency_mean": round(bc["emergency"]["mean"], 1), "low_mean": round(bc["low"]["mean"], 1)})
m = run("balanced", 20, 200, 1, qfile=QB, procs=4, slots=5, autoscale=dict(min=4, max=20, target=2, cooldown=2.0, policy="step", target_time=2.0))
mx = max(a for _, _, a in m["scale_log"])
check("v4 async hosts + autoscaler (sleep/wake)", m["lost"] == 0 and mx > 4, {"answered": m["answered"], "max_awake": mx})
print(f"\n{sum(results)}/{len(results)} passed in {time.time() - t0:.0f} s")
sys.exit(0 if all(results) else 1)
