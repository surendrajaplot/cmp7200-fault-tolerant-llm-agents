"""LangGraph baseline (supervisor feedback: 'a stronger comparator, such as LangGraph with checkpointing').

One OS process runs the whole team as a LangGraph StateGraph per question:
    plan -> work (single: 1 step; chain: 3 steps in a row; branch: 3 parallel parts via Send, then merge) -> check
    check rejects -> work again (max 2 attempts)
* Checkpointing: SqliteSaver writes a checkpoint after every super-step (thread_id = question id).
* Retries: every node has a LangGraph RetryPolicy (3 attempts) for errors raised inside the node.
* Recovery: if the process dies, it is restarted and every unfinished question is resumed from its last
  checkpoint with graph.invoke(None, config) - LangGraph's built-in fault tolerance.
* Capacity: W 'agents' = at most W LLM calls at the same time (a semaphore), the same budget as our system.

  python lg_worker.py --W 4 --qfile qs.json --state run.db --db ../retail.db
"""
import argparse, json, math, operator, os, random, sqlite3, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, TypedDict
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, os.path.join(ROOT, "redisys"))
from common_r import CFG, step_key
from agents import open_db, run_sql, result_to_answer, correct
from langgraph.graph import StateGraph, START, END
from langgraph.types import Send, RetryPolicy
from langgraph.checkpoint.sqlite import SqliteSaver

ap = argparse.ArgumentParser()
ap.add_argument("--W", type=int, default=4); ap.add_argument("--qfile"); ap.add_argument("--state"); ap.add_argument("--db")
ap.add_argument("--seed", type=int, default=1)
a = ap.parse_args()
QS = json.load(open(a.qfile)); Q = {q["id"]: q for q in QS}; N_SUB = CFG["subtasks"]
SLOTS = threading.Semaphore(a.W); rng_lock = threading.Lock(); rng = random.Random(a.seed + os.getpid())

def stats():
    c = sqlite3.connect(a.state, timeout=30, isolation_level=None); c.execute("PRAGMA busy_timeout=30000"); return c
S = stats()
S.executescript("""CREATE TABLE IF NOT EXISTS calls(key TEXT, t REAL, pid INT);
CREATE TABLE IF NOT EXISTS started(key TEXT, t REAL);
CREATE TABLE IF NOT EXISTS done(qid TEXT PRIMARY KEY, finish REAL, correct INT, attempts INT);
CREATE TABLE IF NOT EXISTS life(pid INT, ev TEXT, t REAL);""")
S.execute("INSERT INTO life VALUES(?,?,?)", (os.getpid(), "start", time.time()))

def llm(key, kind):
    """Stand-in model call (same timing as the other systems), limited to W at once, and logged."""
    with SLOTS:
        c0 = stats(); c0.execute("INSERT INTO started VALUES(?,?)", (key, time.time())); c0.close()   # paid from here
        with rng_lock: d = rng.lognormvariate(math.log(CFG["llm_median"]), CFG["llm_sigma"]) * CFG["mult"][kind]
        time.sleep(d)
    c = stats(); c.execute("INSERT INTO calls VALUES(?,?,?)", (key, time.time(), os.getpid())); c.close()
def chance(p):
    with rng_lock: return rng.random() < p

class St(TypedDict, total=False):
    qid: str; attempt: int; part: int; notes: Annotated[list, operator.add]; wrong: bool; answer: str; reject: bool

def plan(s):
    llm(step_key(s["qid"], "plan", 0, 1), "plan"); return {"attempt": 1, "part": 0}

def work(s):
    q = Q[s["qid"]]; att, part = s["attempt"], s.get("part", 0)
    llm(step_key(q["id"], "work", part, att), "work")
    if q["shape"] == "single" or (q["shape"] == "chain" and part == N_SUB - 1): return final(q, att) | {"part": part + 1}
    return {"part": part + 1, "notes": [f"part {part}"]}

def bpart(s):                                          # one parallel branch part (sent with Send)
    llm(step_key(s["qid"], "work", s["part"], s["attempt"]), "work"); return {"notes": [f"part {s['part']}"]}

def merge(s):
    q = Q[s["qid"]]; llm(step_key(q["id"], "merge", 0, s["attempt"]), "merge"); return final(q, s["attempt"])

def final(q, att):
    wrong = chance(CFG["p_err"][q["shape"]])
    db = open_db(a.db, q["as_of"]); res = run_sql(db, q["wrong_sql"] if wrong else q["sql"]); db.close()
    return {"wrong": wrong, "answer": json.dumps(result_to_answer(res), default=str)}

def check(s):
    llm(step_key(s["qid"], "check", 0, s["attempt"]), "check")
    return {"reject": chance(CFG["p_detect"] if s["wrong"] else CFG["p_false_reject"])}

def retry(s): return {"attempt": s["attempt"] + 1, "part": 0}

def route_work(s):
    q = Q[s["qid"]]
    if q["shape"] == "branch": return [Send("bpart", {"qid": s["qid"], "attempt": s["attempt"], "part": p}) for p in range(N_SUB)]
    limit = N_SUB if q["shape"] == "chain" else 1
    return "work" if s.get("part", 0) < limit else "check"
def after_plan(s): return route_work(s)
def after_check(s): return "retry" if s["reject"] and s["attempt"] < CFG["max_attempts"] else END

rp = RetryPolicy(max_attempts=3)
g = StateGraph(St)
for n, f in (("plan", plan), ("work", work), ("bpart", bpart), ("merge", merge), ("check", check), ("retry", retry)):
    g.add_node(n, f, retry_policy=rp)
g.add_edge(START, "plan")
g.add_conditional_edges("plan", after_plan, ["work", "bpart", "check"])
g.add_conditional_edges("work", route_work, ["work", "bpart", "check"])
g.add_edge("bpart", "merge"); g.add_edge("merge", "check")
g.add_conditional_edges("check", after_check, ["retry", END])
g.add_conditional_edges("retry", route_work, ["work", "bpart", "check"])
saver_conn = sqlite3.connect(a.state + ".ckpt", check_same_thread=False, timeout=30)
saver = SqliteSaver(saver_conn); graph = g.compile(checkpointer=saver)
ck_lock = threading.Lock()

def solve(q):
    cfg = {"configurable": {"thread_id": q["id"]}, "recursion_limit": 50}
    c = stats(); seen = c.execute("SELECT 1 FROM done WHERE qid=?", (q["id"],)).fetchone(); c.close()
    if seen: return
    has = graph.get_state(cfg).values                  # resume from the checkpoint if there is one
    out = graph.invoke(None if has else {"qid": q["id"], "notes": []}, cfg)
    ok = int(correct(json.loads(out["answer"]), q["answer"]))
    c = stats(); c.execute("INSERT OR IGNORE INTO done VALUES(?,?,?,?)", (q["id"], time.time(), ok, out["attempt"])); c.close()

with ThreadPoolExecutor(max_workers=a.W * 4) as ex:        # enough threads; the semaphore enforces W agents
    list(ex.map(solve, QS))
S.execute("INSERT INTO life VALUES(?,?,?)", (os.getpid(), "end", time.time()))
