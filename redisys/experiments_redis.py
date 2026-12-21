"""Experiments on the Redis version.
E4  broker comparison: SQLite queue (earlier results) vs Redis Streams, same questions and seeds.
E5  duplicate LLM calls: (a) agents crash right after paying for a call and are restarted, safeguard off/on;
    (b) an agent freezes (SIGSTOP) for 0.5-4 s and comes back: a 'zombie' that was wrongly declared dead.
"""
import csv, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, HERE)
from run_redis import run
OUT = os.path.join(ROOT, "results")
COLS = ["system", "W", "N", "dedupe", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "throughput", "balance",
        "handover_mean", "handover_p95", "llm_calls", "unique_steps", "duplicate_calls", "llm_reused", "skipped_done",
        "late_dropped", "restarts", "crashes_after_call", "detect_time", "recover_time", "takeover_time"]

def open_csv(name, extra):
    f = open(os.path.join(OUT, name), "w", newline=""); w = csv.DictWriter(f, fieldnames=extra + COLS); w.writeheader(); return f, w

f, w = open_csv("redis_e4_broker.csv", ["scenario", "seed"])
for seed in (1, 2):
    for W in (4, 8):
        r = run("balanced", W, 100, seed); w.writerow({"scenario": "none", "seed": seed, **{k: r[k] for k in COLS}}); f.flush(); print("e4", W, seed, flush=True)
    r = run("balanced", 4, 100, seed, crash=(1, 3.0)); w.writerow({"scenario": "crash early", "seed": seed, **{k: r[k] for k in COLS}}); f.flush()
    r = run("balanced", 4, 100, seed, kill_orch=20.0); w.writerow({"scenario": "orchestrator crash", "seed": seed, **{k: r[k] for k in COLS}}); f.flush()
f.close()

f, w = open_csv("redis_e5_duplicates.csv", ["scenario", "param", "seed"])
for seed in (1, 2, 3):
    for p in (0.02, 0.05):
        for d in (0, 1):
            r = run("balanced", 4, 100, seed, crash_after_call=p, dedupe=d, respawn=True)
            w.writerow({"scenario": "crash after call", "param": p, "seed": seed, **{k: r[k] for k in COLS}}); f.flush(); print("e5a", p, d, seed, flush=True)
    for dur in (0.5, 1.0, 2.0, 4.0):
        r = run("balanced", 4, 100, seed, freeze=(1, 5.0, dur), dedupe=1)
        w.writerow({"scenario": "freeze", "param": dur, "seed": seed, **{k: r[k] for k in COLS}}); f.flush(); print("e5b", dur, seed, flush=True)
f.close()
