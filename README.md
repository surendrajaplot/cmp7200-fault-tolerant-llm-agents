# Designing a Scalable Fault-Tolerant LLM Multi-Agent Architecture

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/surendrajaplot/cmp7200-fault-tolerant-llm-agents/blob/main/CMP7200_Colab.ipynb)
![Python 3.13](https://img.shields.io/badge/python-3.13-blue)
![Redis 7](https://img.shields.io/badge/redis-7-red)

An architecture for teams of LLM agents that keeps answering correctly when traffic spikes and when agents, hosts or
the orchestrator crash. Built and evaluated for an MSc Big Data Analytics dissertation at Birmingham City University
(Surendra Kumar, 2026/27).

![Layered architecture](docs/architecture_layered.png)

## How it works

| Layer | Mechanism |
|---|---|
| Work distribution | Questions are split into small steps (plan, work, merge, check) on Redis Streams. A consumer group hands each step to exactly one agent and keeps it on a pending list until acknowledged. |
| Fault tolerance | Agents send heartbeats every 0.25 s; a monitor re-queues a dead agent's steps. One orchestrator leads through a lease, with a standby that takes over. Steps have idempotent keys, model responses are saved before a step is acknowledged, and finishing a step is a single atomic Redis script. |
| Elastic scaling | An autoscaler wakes and sleeps agents over Pub/Sub, driven by queue length (threshold rule or a Little's-law rule). |
| Priority | Emergency, standard and low classes. Urgent questions get a fixed head start in time, so routine work is delayed by a bounded amount and never starves. |
| Agent hosts | Asynchronous hosts (asyncio) run many agent slots in one process, each with its own heartbeat and pending list. |
| Guardrails | Read-only SQL, data restricted to before each question's as-of date, and a checker step on every answer. |

## Main results

All runs use a timed stand-in model (log-normal latency, realistic mistake rates), so they are repeatable and need no
API key. Figures are means over three seeds unless stated.

| Question | Result |
|---|---|
| Does the broker matter for speed? | Barely. With ten seeds, SQLite queue and Redis Streams were within a few per cent: at 500 questions Redis was 1.3 s (2.3%) slower but equivalent within ±5% (TOST p = 0.004); at 100, equivalent within ±10%. Model calls dominate. |
| Do more agents help? | 1,000 questions: 8 agents 111 s mean wait, 20 agents 45 s (269 vs 654 answers per minute). |
| Async hosts vs one process per agent | Same speed for 20 agents with 103 MB instead of 805 MB. The memory saving lets one machine hold 200 agents (8.6 s mean wait for 1,000 questions vs 45.1 s for 20 processes; 3.2× faster on re-runs). Separate processes scale too until the two cores are >80% busy at about 60 agents, but 100 of them need 4.0 GB vs 277 MB. |
| Autoscaling on call-centre traffic | 2.3 s mean wait vs 1.6 s for 20 always-on agents, with 58% less compute. |
| Priority in a burst of 500 | Emergency mean wait 3.6 s instead of 22.9 s; the slowest low-priority question waited 46.4 s instead of 45.6 s. Under sustained overload the head start β must match the waits (β = 1 s: emergencies 3.1 s, or 14.9 s with a host lost; β = 5 s: 1.8 s). |
| Failures | No question lost when killing agents, a whole host or the leading orchestrator. Failures detected in 0.5 to 0.8 s; standby takes over in 0.6 to 0.9 s; a crash wastes the calls in flight in the process that dies: 1 for a single-agent process (LangGraph: 4 to 8), 4 for a 4-slot host. Redis itself was not failed. |

Accuracy stayed close to 95% with the planted error and checker rates used; `results/fb_check.csv` varies both. Full tables are in `results/summary_3seeds.csv`.

## Quick start

**Google Colab:** click the badge above and choose *Runtime → Run all*. The notebook installs Redis, builds the
database from the included dataset, runs the test suite and the final demonstration (about 10 minutes).

**Locally** (Python 3.13 and `redis-server` 7.x on the PATH):

```bash
pip install -r requirements.txt
python build_db.py data/online_retail_II.xlsx   # builds retail.db from the included dataset (about 1 minute)
python smoke_test.py                         # checks every version of the system, 6/6 should pass
python redisys/demo_final.py                 # 20-second demo: burst, autoscaling, priority, host crash
```

## Repository layout

| Path | Contents |
|---|---|
| `build_db.py`, `gen_questions.py`, `verify_pandas.py` | Database build, the 195-question set with exact SQL answers, and an independent pandas check |
| `realsys/` | v1: SQLite task queue, agent processes, heartbeats, monitor and standby orchestrator |
| `redisys/` | v2 to v4: Redis Streams agents, orchestrator, autoscaler, async hosts, priority, demos |
| `bbsys/` | Variant with specialist agents sharing a blackboard |
| `lgbase/` | LangGraph baseline with checkpointing and retries |
| `sim.py`, `priority_sim.py`, `theory.py` | SimPy simulator, queue-discipline study and capacity planning |
| `experiments*.py`, `aggregate_seeds.py` | Experiment runners and seed aggregation |
| `results/`, `figs/` | Raw results (CSV/JSON) and all figures |
| `CMP7200_Colab.ipynb` | End-to-end notebook for Google Colab |

## Reproducing the experiments

| Experiments | Script | Output |
|---|---|---|
| E1, E2 load and failures (v1) | `realsys/experiments_real.py` | `results/real_e1_load.csv`, `results/real_e2_failures.csv` |
| E4 to E6 broker, duplicate calls, autoscaling | `redisys/experiments_redis.py`, `redisys/experiments_scale.py` | `results/redis_e4_*.csv` to `redis_e6_*.csv` |
| E7 specialists and blackboard | `bbsys/experiments_bb.py` | `results/bb_e7_*.csv` |
| E8, E9 LangGraph baseline and ablation | `experiments_ablation.py` | `results/e8_e9_langgraph_ablation.csv` |
| E10 overload | `experiments_overload.py` | `results/e10_overload.csv` |
| E11 to E14 broker, pool size, autoscaling, complex tasks | `experiments_part2.py` | `results/part2.csv` |
| E15 queue disciplines (simulation) | `priority_sim.py` | `results/e15_priority.csv` |
| E16 async hosts | `experiments_async.py` | `results/e16_async.csv` |
| E17 final system | `experiments_final.py` | `results/e17_final_v4.csv` |
| Extra runs: E8 on v4 hosts, E9 fixed split with standby, checker sensitivity, overload with different β, E16 with more processes and CPU use, E11 with ten seeds | `experiments_feedback.py` | `results/fb_*.csv` |

Experiment numbers follow the original plan; E3 was dropped before any run, so the sequence skips it.
| Repeats over three seeds | `experiments_repeats.py`, `aggregate_seeds.py` | `results/summary_3seeds.csv` |

## Model

Experiments use a timed stand-in for the LLM so that thousands of calls are free and repeatable. A real client for
Anthropic and OpenAI models is included (`realsys/agent.py --provider anthropic|openai`); it reads the API key from an
environment variable and counts tokens.

A small real-model check (Table C.13) ran the v1 system with `gpt-4o-mini` through OpenRouter: 30 questions on
4 agents, once with no failure, once with an agent killed and once with the orchestrator killed. No question was lost,
but accuracy was about 50%, mostly because the model ended month ranges on a date without a time. One prompt hint
about date ranges raised it to 80% (tested on the same 30 questions). Numbers: `results/real_model_check.csv`.

```bash
pip install openai
OPENROUTER_API_KEY=... python realsys/real_model_check.py              # the three runs
OPENROUTER_API_KEY=... python realsys/real_model_check.py --date-hint  # with the date-range hint
```
In Colab, put the key in the Secrets panel as `OPENROUTER_API_KEY` instead. It costs well under a dollar.

## Data

UCI Online Retail II (Chen, D., 2019), 1,067,371 transactions from a UK online retailer, 2009 to 2011, licensed
CC BY 4.0: https://doi.org/10.24432/C5CG6D. An unmodified copy is included as `data/online_retail_II.xlsx` under that licence,
with attribution to the UCI Machine Learning Repository.
