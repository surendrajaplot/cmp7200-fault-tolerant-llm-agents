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
| Does the broker matter for speed? | No. SQLite queue vs Redis Streams at 10 to 1,000 questions: no significant difference (Welch t-test, p ≥ 0.085). Model calls dominate. |
| Do more agents help? | 1,000 questions: 8 agents 111 s mean wait, 20 agents 45 s (269 vs 654 answers per minute). |
| Async hosts vs one process per agent | 4 hosts × 50 slots answered 1,000 questions with a 8.6 s mean wait vs 45.1 s for 20 processes; the same 20 agents used 103 MB instead of 805 MB. |
| Autoscaling on call-centre traffic | 2.3 s mean wait vs 1.6 s for 20 always-on agents, with 58% less compute. |
| Priority in a burst of 500 | Emergency mean wait 3.6 s instead of 22.9 s; the slowest low-priority question waited 46.4 s instead of 45.6 s. |
| Failures | No question lost when killing agents, a whole host or the leading orchestrator. Failures detected in 0.5 to 0.8 s; standby takes over in 0.6 to 0.9 s; one wasted model call per crash vs 4 to 8 for a LangGraph checkpoint baseline. |

Accuracy stayed close to 95% throughout. Full tables are in `results/summary_3seeds.csv`.

## Quick start

**Google Colab:** click the badge above and choose *Runtime → Run all*. The notebook installs Redis, downloads the
dataset, builds the database, runs the test suite and the final demonstration (about 10 minutes).

**Locally** (Python 3.13 and `redis-server` 7.x on the PATH):

```bash
pip install -r requirements.txt
# download online_retail_II.xlsx from https://archive.ics.uci.edu/dataset/502/online+retail+ii
python build_db.py online_retail_II.xlsx     # builds retail.db (about 1 minute)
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
| Repeats over three seeds | `experiments_repeats.py`, `aggregate_seeds.py` | `results/summary_3seeds.csv` |

## Model

Experiments use a timed stand-in for the LLM so that thousands of calls are free and repeatable. A real client for
Anthropic and OpenAI models is included (`realsys/agent.py --provider anthropic|openai`); it reads the API key from an
environment variable and counts tokens.

## Data

UCI Online Retail II (Chen, D., 2019), 1,067,371 transactions from a UK online retailer, 2009 to 2011, licensed
CC BY 4.0: https://doi.org/10.24432/C5CG6D. The dataset is not stored in this repository.
