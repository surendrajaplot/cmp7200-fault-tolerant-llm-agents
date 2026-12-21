# A scalable, fault-tolerant LLM multi-agent architecture

Code for my MSc Big Data Analytics dissertation (CMP7200, Birmingham City University, 2026/27).
Surendra Kumar (25195188). Supervisor: Professor Gerald Feldman.

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/surendrajaplot/cmp7200-fault-tolerant-llm-agents/blob/main/CMP7200_Colab.ipynb)

The system answers business questions about the UCI Online Retail II dataset with a team of LLM agents, and keeps working
when agents, hosts or the orchestrator crash. Work is handed out through Redis Streams; heartbeats and a leased standby
orchestrator handle crashes; idempotent steps and saved model responses stop paid calls being repeated; an autoscaler wakes
and sleeps agents by queue length; urgent questions get a fixed head start; and asynchronous hosts run many agents in one
process. All experiments use a timed stand-in model, so no API key is needed.

![Layered architecture](docs/architecture_layered.png)

## Run it in Google Colab (easiest)
Click the badge above and choose Runtime > Run all. The notebook clones this repository, installs Redis, downloads the
dataset from the UCI repository, builds the database, runs the smoke test (6/6 should pass) and the final demo.

## Run it on your own machine
1. `pip install -r requirements.txt` and install `redis-server` (7.x).
2. `python build_db.py online_retail_II.xlsx` -> retail.db (UCI Online Retail II; the questions file is included).
3. `python smoke_test.py` -> checks every version of the system in about 3 minutes (6/6 should PASS).
4. `python redisys/demo_final.py` -> live demo of the FINAL system (about 20 s): 4 async hosts x 5 agents, only 4 awake;
   a burst of 100 questions wakes all 20 (autoscaler), emergencies jump the queue (FIFO + priority), one host is
   killed, nothing is lost, agents go back to sleep.
5. `python redisys/demo.py` -> the earlier crash-recovery demo: 4 agents, 20 questions, one agent killed.

## Final architecture (v4) in one place
Redis Streams task queue + blackboard + coordination · async agent hosts (many agent slots per process, asyncio) ·
autoscaler with sleep/wake over Redis Pub/Sub (supervisor's step rule or Little's-law rule) · FIFO + priority
(emergency / standard / low, head start 10 / 5 / 2 s) · heartbeats, monitor, standby orchestrator, idempotent steps,
saved LLM responses, first-finisher-wins. Diagram: docs/architecture_layered.pdf.
- `experiments_final.py` -> results/e17_final_v4.csv: the whole v4 system on call-centre traffic (with and without
  priority, and with a host killed in the rush hour) and a burst of 500 (FIFO vs FIFO + priority, and with a host killed).
- Options on `redisys/run_redis_next.run(...)`: `procs=, slots=` (async hosts), `autoscale=dict(...)`, `priority=True`, `crash=(i, t)`.
- The stand-in model is used in all experiments (realistic delay and mistake rates). A real Claude / OpenAI client is
  built in `realsys/agent.py` and `agents.py` (API key from an environment variable, tokens counted per call) and
  wiring-tested; it has not been run with a paid key.

## Data and question set

1. `python build_db.py online_retail_II.xlsx`   -> retail.db (sales 1,003,214 rows; returns 18,285)
2. `python tasks.py retail.db`                  -> tasks_v1.json (first 15 hand-written questions)
3. `python gen_questions.py retail.db`          -> questions_v2.json (195 questions, 12 templates, exact SQL answers)
4. `python verify_pandas.py`                    -> independent pandas check, one question per template (12/12 match)
5. measure SQL times (see sql_times.json), then `python experiments.py` -> results/*.csv
6. `python figures.py`                          -> figs/*.png

sim.py: SimPy model of three systems (single agent, team with fixed split, team with shared queue +
heartbeat monitor + takeover + standby orchestrator). Questions, answers and SQL times are real; LLM
call time and mistake rate are assumptions in PARAMS until the real-LLM run measures them.
agents.py: the real LangGraph planner/worker/checker team (needs an API key).

## Real multi-process system (realsys/)
- `realsys/agent.py`: one agent = one OS process; heartbeats; claims steps atomically from queue.db; runs real SQL.
  `--provider standin` (default, timed stand-in model), `wiring-test` (fixed replies), `anthropic` / `openai` (real model, needs API key).
- `realsys/orchestrator.py`: leader lease + standby takeover; turns finished steps into next steps; heartbeat monitor re-queues a dead agent's step.
- `realsys/run_real.py`: starts everything, sends a burst, kills agents/orchestrator with SIGKILL, computes metrics.
  e.g. `python realsys/run_real.py --system balanced --W 4 --N 100 --crash 1:3`
- `realsys/experiments_real.py` -> results/real_e1_load.csv, results/real_e2_failures.csv
- `validate_sim.py` -> results/sim_vs_real.csv (simulation vs real system); `figures_real.py` -> figs/r*.png
- Real model run (when a key is available):
  `ANTHROPIC_API_KEY=... python realsys/run_real.py --system balanced --W 4 --N 40 --provider anthropic --model claude-haiku-5-5`

## Redis version (redisys/) - supervisor guidance of 16 Nov
- `redisys/agent_r.py` / `agent_r_next.py` (adds sleep/wake over pub/sub): Redis Streams consumer-group agents, blackboard hash per question,
  duplicate-call safeguard (`--dedupe`), crash-after-call injection.
- `redisys/orch_r.py`: leader lease, idempotent step creation (step IDs as idempotency keys), heartbeat monitor re-queues pending steps.
- `redisys/scaler_r.py`: KEDA-style queue-depth autoscaler.
- `redisys/run_redis.py` / `run_redis_next.py` (arrival schedules, autoscaling): start redis-server + processes, inject failures, metrics.
- `redisys/experiments_redis.py` -> results/redis_e4_broker.csv, redis_e5_duplicates.csv; `experiments_scale.py` -> redis_e6_autoscale.csv
- `theory.py` -> results/capacity_plan.csv (agents needed at peak, M/G/c); `figures_redis.py` -> figs/x*.png

## Specialists + blackboard (bbsys/)
- `bbsys/specialist.py`: planner / worker / checker specialists; one Redis stream mailbox per role (actor model); shared board bb:<qid>;
  jobs passed directly between roles (no controller in the work path); idempotent job IDs, write-ahead LLM responses, first finisher wins;
  sleeps until woken over pub/sub.
- `bbsys/supervisor.py`: leader + standby; heartbeat monitor (re-queues a dead specialist's jobs); per-role queue-depth autoscaling.
- `bbsys/run_bb.py`, `bbsys/experiments_bb.py` -> results/bb_e7_specialists.csv, bb_e7_sized.csv, bb_e7_scale_log.json; `figures_bb.py` -> figs/b*.png

## LangGraph baseline and ablation (proposal feedback)
- `lgbase/lg_worker.py`: LangGraph 1.2 StateGraph (plan/work/branch parts via Send/merge/check/retry), SqliteSaver checkpointer,
  RetryPolicy on every node, W concurrent LLM calls; resumes unfinished questions from checkpoints after a restart.
- `lgbase/run_lg.py`: runs it, SIGKILLs the process at given times, restarts after 0.75 s, metrics (incl. wasted calls).
- `experiments_ablation.py` -> results/e8_e9_langgraph_ablation.csv (E8 LangGraph vs ours; E9 one mechanism off at a time)
- `figures_ablation.py` -> figs/a*.png. Orchestrator switches: `--monitor 0`, `--checker 0`; runner: `standby=0`, `respawn_killed`.

## Live demo (for the supervisor)
`python3 redisys/demo.py` : 4 agents, 20 questions, agent a2 killed after 4 s; prints each step, the detection,

## Part 2 (supervisor meeting 23 Nov): performance, scaling, cost, priority
- `experiments_part2.py` -> results/part2.csv, part2_logs.jsonl: E11 SQLite vs Redis; E12 fixed 4/8/15/20 agents;
  E13 autoscaling pool 20 (4 awake) with `--policy step` (supervisor's load thresholds) or `formula` (Little's law),
  bursts and call-centre traffic; E14 complex tasks (LLM_SCALE=3).
- `priority_sim.py` -> results/e15_priority.csv: FIFO / LIFO / strict priority / FIFO + priority (SimPy).
- `figures_part2.py` -> figs/p*.png. Runner option `qfile=questions_big.json` for up to 1,000 distinct questions.
- `redisys/agent_async.py`: async agent host, many agent slots per process (asyncio); each slot has its own consumer
  name, heartbeat and pending list. Runner: `run(..., procs=4, slots=50)`. `experiments_async.py` -> results/e16_async.csv

## Final integration (after the 30 Nov meeting)
- `redisys/agent_async.py`: per-slot sleep/wake (Pub/Sub channel `ctl:<slot>`, `--awake K`), so the autoscaler now
  drives async hosts; `--priority 1`: FIFO + priority read across `pri:<class>:next|new` streams (effective time =
  question arrival - 1 s x weight; follow-up steps before first steps). Crash safety unchanged (consumer groups).
- `redisys/orch_r.py --priority 1`: puts each step on its question's class stream; the monitor re-queues there.
- `redisys/scaler_r.py`: queue length counts the priority streams; step-rule thresholds are shares of the pool
  (a pool of 20 gives exactly 4 / 6 / 10 / 14 / 20, so earlier results are unchanged).
- All new behaviour is off by default: every earlier experiment reproduces as before.
- Fix (11 Dec): an agent detected as dead is also removed from agents:awake, and the autoscaler counts only agents with
  a live heartbeat, so after a crash the pool scales back down correctly (found by the final demo; E17 re-run after it).
- Fix (11 Dec): the runner now kills the CURRENT leader orchestrator (under heavy CPU load the standby can briefly hold the
  lease) and take-over time is measured from the first take-over after the kill.