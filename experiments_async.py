"""E16 async agents: many agent slots per process (asyncio) vs one agent per process.
1,000 questions at once: 20 separate processes vs async hosts with 20, 100, 200 and 400 slots.
Also 100 and 500 questions with 100 slots, and crash tests (blast radius: one process = many slots)."""
import csv, os, sys
ROOT = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(ROOT, "redisys"))
from run_redis_next import run
QB = os.path.join(ROOT, "questions_big.json")
COLS = ["setup", "N", "agents", "processes", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "sec_per_question",
        "throughput", "agent_mem_mb", "agent_cpu_s", "wasted_calls", "detect_time", "recover_time"]
f = open(os.path.join(ROOT, "results", "e16_async.csv"), "w", newline=""); w = csv.DictWriter(f, fieldnames=COLS); w.writeheader()
def save(setup, N, m):
    w.writerow({"setup": setup, "N": N, "agents": m["W"], "sec_per_question": m["makespan"] / max(1, m["answered"]),
                **{k: m.get(k) for k in COLS if k not in ("setup", "N", "agents", "sec_per_question")}}); f.flush()
    print(setup, N, m["W"], round(m["lat_mean"] or 0, 2), round(m["throughput"]), round(m["agent_mem_mb"] or 0), flush=True)

save("20 separate processes", 1000, run("balanced", 20, 1000, 1, qfile=QB, stall=60, timeout=1800))
for procs, slots in ((2, 10), (4, 25), (4, 50), (8, 50)):
    save(f"Async {procs}x{slots}", 1000, run("balanced", 0, 1000, 1, qfile=QB, stall=60, timeout=1800, procs=procs, slots=slots))
for N in (100, 500):
    save("20 separate processes", N, run("balanced", 20, N, 1, qfile=QB, stall=60))
    save("Async 4x25", N, run("balanced", 0, N, 1, qfile=QB, stall=60, procs=4, slots=25))
save("Crash: 1 of 20 processes killed", 500, run("balanced", 20, 500, 1, qfile=QB, stall=60, crash=(1, 5.0)))
save("Crash: 1 of 4 async hosts (25 slots) killed", 500, run("balanced", 0, 500, 1, qfile=QB, stall=60, procs=4, slots=25, crash=(1, 5.0)))
f.close()
