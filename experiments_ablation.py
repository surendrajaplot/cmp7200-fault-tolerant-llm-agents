"""E8 LangGraph baseline vs our design, and E9 ablation (supervisor feedback on the proposal).

E8 (100 questions, 4 agents, 3 seeds)
  LangGraph + checkpointing: no crash | process killed at 10 s | killed at 10 s and 25 s (restart after 0.75 s, resume)
  Our design (Redis):        no crash | one agent killed at 10 s (restarted after 0.75 s) | agent at 10 s + orchestrator at 25 s
E9 ablation: one hard scenario for every run - 2% of LLM calls followed by a crash (agent restarted), agent a2 killed
  for good at 10 s, leader orchestrator killed at 25 s. Each variant turns ONE mechanism off.
"""
import csv, os, sys
ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ROOT, "redisys")); sys.path.insert(0, os.path.join(ROOT, "lgbase"))
from run_redis_next import run as run_ours
from run_lg import run as run_lg

COLS = ["experiment", "variant", "seed", "answered", "lost", "accuracy", "lat_mean", "lat_p95", "makespan", "throughput",
        "llm_calls", "calls_started", "wasted_calls", "duplicate_calls", "pause_after_kill", "detect_time", "takeover_time"]
f = open(os.path.join(ROOT, "results", "e8_e9_langgraph_ablation.csv"), "w", newline=""); w = csv.DictWriter(f, fieldnames=COLS); w.writeheader()
def save(exp, var, seed, m):
    w.writerow({"experiment": exp, "variant": var, "seed": seed, **{k: m.get(k) for k in COLS[3:]}}); f.flush(); print(exp, var, seed, flush=True)

for seed in (1, 2, 3):
    save("E8", "LangGraph: no crash", seed, run_lg(4, 100, seed))
    save("E8", "LangGraph: 1 crash", seed, run_lg(4, 100, seed, kills=[10.0]))
    save("E8", "LangGraph: 2 crashes", seed, run_lg(4, 100, seed, kills=[10.0, 25.0]))
    save("E8", "Ours: no crash", seed, run_ours("balanced", 4, 100, seed))
    save("E8", "Ours: 1 crash", seed, run_ours("balanced", 4, 100, seed, crash=(1, 10.0), respawn=True, respawn_killed=True))
    save("E8", "Ours: 2 crashes", seed, run_ours("balanced", 4, 100, seed, crash=(1, 10.0), kill_orch=25.0, respawn=True, respawn_killed=True))

HARD = dict(crash=(1, 10.0), kill_orch=25.0, crash_after_call=0.02, respawn=True)
for seed in (1, 2, 3):
    save("E9", "Full system, no faults", seed, run_ours("balanced", 4, 100, seed))
    save("E9", "Full system", seed, run_ours("balanced", 4, 100, seed, **HARD))
    save("E9", "- heartbeat monitor", seed, run_ours("balanced", 4, 100, seed, monitor=0, **HARD))
    save("E9", "- duplicate safeguard", seed, run_ours("balanced", 4, 100, seed, dedupe=0, **HARD))
    save("E9", "- checker agent", seed, run_ours("balanced", 4, 100, seed, checker=0, **HARD))
    save("E9", "- standby orchestrator", seed, run_ours("balanced", 4, 100, seed, standby=0, **HARD))
    save("E9", "- shared queue (fixed split)", seed, run_ours("static", 4, 100, seed, **HARD))
f.close()
