"""Shared pieces of the real multi-process system.

All coordination goes through one SQLite database (queue.db, WAL mode): the task queue, agent
heartbeats, the orchestrator leader lease and an event log. Because every piece of state is in the
database, any process can be killed with SIGKILL and another one can carry on from the saved state.
"""
import json, math, os, random, sqlite3, time

SCHEMA = """
CREATE TABLE IF NOT EXISTS questions(qid TEXT PRIMARY KEY, idx INT, shape TEXT, arrive REAL, assigned TEXT,
    finish REAL, attempts INT DEFAULT 0, answer TEXT, correct INT, state TEXT DEFAULT 'new');
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, qid TEXT, kind TEXT, part INT, attempt INT, prio REAL,
    status TEXT, owner TEXT, assigned TEXT, ready_at REAL, started_at REAL, finished_at REAL, prev_end REAL,
    redo INT DEFAULT 0, result TEXT, consumed INT DEFAULT 0);
CREATE INDEX IF NOT EXISTS t_ready ON tasks(status, prio, id);
CREATE INDEX IF NOT EXISTS t_done ON tasks(status, consumed);
CREATE TABLE IF NOT EXISTS heartbeats(agent TEXT PRIMARY KEY, pid INT, ts REAL, alive INT DEFAULT 1);
CREATE TABLE IF NOT EXISTS leader(id INT PRIMARY KEY, holder TEXT, until REAL);
CREATE TABLE IF NOT EXISTS events(t REAL, ev TEXT, who TEXT, info TEXT);
CREATE TABLE IF NOT EXISTS control(k TEXT PRIMARY KEY, v TEXT);
"""

# Timing settings (seconds). The stand-in model is 4x faster than a real small model (median ~1.2 s)
# so a full experiment runs in minutes; the heartbeat and lease are scaled by the same factor.
CFG = dict(llm_median=0.30, llm_sigma=0.45, mult=dict(plan=1.0, work=1.2, merge=0.6, check=0.8, solo=1.5),
           p_err=dict(single=0.08, chain=0.15, branch=0.12), p_detect=0.70, p_false_reject=0.03, max_attempts=2,
           hb=0.25, miss=3, lease=0.75, subtasks=3, poll=0.01)

def connect(path, timeout=30):
    con = sqlite3.connect(path, timeout=timeout, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL"); con.execute("PRAGMA synchronous=NORMAL")
    con.execute(f"PRAGMA busy_timeout={timeout * 1000}")
    return con

def now(): return time.time()

def event(con, ev, who="", info=""):
    con.execute("INSERT INTO events VALUES (?,?,?,?)", (now(), ev, who, json.dumps(info) if not isinstance(info, str) else info))

def load_questions(path):
    return {q["id"]: q for q in json.load(open(path))}

class StandInLLM:
    """Stand-in for a real model: waits a realistic, random time and, for the step that produces the
    answer, chooses the correct SQL or a plausible wrong SQL with the configured error rate. The SQL
    itself is then run for real on retail.db."""
    def __init__(self, seed):
        self.rng = random.Random(seed)
    def call(self, kind, slow=1.0):
        d = self.rng.lognormvariate(math.log(CFG["llm_median"]), CFG["llm_sigma"]) * CFG["mult"][kind] * slow
        time.sleep(d); return d
    def makes_mistake(self, shape):
        return self.rng.random() < CFG["p_err"][shape]
    def checker_rejects(self, wrong):
        return self.rng.random() < (CFG["p_detect"] if wrong else CFG["p_false_reject"])
