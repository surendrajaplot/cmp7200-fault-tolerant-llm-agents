"""Shared settings and helpers for the Redis version of the system.

Redis plays three roles:
  * MESSAGE BROKER  - Redis Streams with a consumer group. Agents take work with XREADGROUP, which hands
                      each message to exactly one agent (atomic, no polling: agents block until work arrives).
                      Delivered-but-unacknowledged messages stay in the Pending Entries List (PEL), so work
                      held by a dead agent is never lost.
  * BLACKBOARD      - one hash per question (bb:<qid>) where agents write and read the plan, notes from
                      other agents and the answer (shared state layer).
  * COORDINATION    - heartbeats are keys that expire (hb:<agent>), the orchestrator leader lease is a key
                      with a time-to-live, and finished steps are announced on a 'done' stream.

Streams
  tasks:new   first step of a question        tasks:next  follow-up steps and retried steps
  (agents read tasks:next first, so questions that have started are finished before new ones begin)
  done        one message per finished step, read by the orchestrator's own consumer group
"""
import json, math, os, random, time
import redis

CFG = dict(llm_median=0.30, llm_sigma=0.45, mult=dict(plan=1.0, work=1.2, merge=0.6, check=0.8, solo=1.5),
           p_err=dict(single=0.08, chain=0.15, branch=0.12), p_detect=0.70, p_false_reject=0.03, max_attempts=2,
           hb=0.25, miss=3, lease=0.75, subtasks=3)
# Sensitivity runs (experiments_feedback.py): scale the planted mistake rate and set the checker's catch rate
_es = float(os.environ.get("P_ERR_SCALE", "1")); CFG["p_err"] = {k: v * _es for k, v in CFG["p_err"].items()}
CFG["p_detect"] = float(os.environ.get("P_DETECT", CFG["p_detect"]))

GROUP, ORCH_GROUP = "agents", "orch"

# Priority classes (A&E-style triage). FIFO + priority = "head start": a waiting step counts as if
# it arrived BOOST * weight seconds earlier, so emergencies jump ahead but nothing waits forever.
PRIORITY = (("emergency", 0.10, 10), ("standard", 0.60, 5), ("low", 0.30, 2))
WEIGHT = {c: w for c, _, w in PRIORITY}; BOOST = float(os.environ.get("PRIO_BOOST", "1.0"))   # beta, seconds per weight unit
def pri_stream(cls, follow_up=False):
    """One pair of streams per class, like tasks:next / tasks:new: follow-up steps of started questions are kept
    apart from first steps, so a question that has started is finished before new ones begin."""
    return f"pri:{cls}:{'next' if follow_up else 'new'}"
PRI_STREAMS = [pri_stream(c, f) for c, _, _ in PRIORITY for f in (True, False)]

def connect(port):
    return redis.Redis(host="127.0.0.1", port=port, decode_responses=True)

def now(): return time.time()

def event(r, ev, who="", info=None):
    r.xadd("events", {"t": now(), "ev": ev, "who": who, "info": json.dumps(info or {})})

def streams(mode, agent=None):
    """Balanced: one shared pair of streams. Static/single: each agent has its own pair (point-to-point)."""
    if mode == "balanced": return "tasks:next", "tasks:new"
    return f"tasks:next:{agent}", f"tasks:new:{agent}"

def step_key(qid, kind, part, attempt):
    """Identity of one logical piece of work: used to spot (and prevent) duplicate LLM calls."""
    return f"{qid}|{kind}|{part}|{attempt}"

class StandInLLM:
    """Stand-in for a real model (same as the SQLite version): realistic waiting time and a configured
    mistake rate. Every call is counted, so duplicate calls show up in the results."""
    def __init__(self, seed): self.rng = random.Random(seed)
    def call(self, kind, slow=1.0):
        d = self.rng.lognormvariate(math.log(CFG["llm_median"]), CFG["llm_sigma"]) * CFG["mult"][kind] * slow * float(os.environ.get("LLM_SCALE", "1"))
        time.sleep(d); return d
    def mistake(self, shape): return self.rng.random() < CFG["p_err"][shape]
    def rejects(self, wrong): return self.rng.random() < (CFG["p_detect"] if wrong else CFG["p_false_reject"])


# Finishing a step must be atomic: claim it, store the result and tell the orchestrator in ONE step.
# Done as three separate calls, a process killed between the claim and the 'done' message left a step that
# looked finished but was never reported, so its question waited forever (found on Colab, 21 Dec 2026).
FINISH_LUA = """
if redis.call('HSETNX', KEYS[1], 'finished_by', ARGV[1]) == 1 then
  redis.call('HSET', KEYS[1], 'finished_at', ARGV[2], 'result', ARGV[3])
  redis.call('XADD', KEYS[2], '*', 'tid', ARGV[4])
  return 1
end
return 0
"""
