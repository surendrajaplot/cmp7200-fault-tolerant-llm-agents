"""One worker agent = one operating-system process.

Loop: send a heartbeat every CFG['hb'] seconds (background thread), claim the next ready task from the
shared queue in one atomic transaction, do it, write the result. A step that produces an answer runs
its SQL for real on retail.db (read-only, limited to data before the question's as-of time).

  python agent.py --name a1 --queue queue.db --questions ../questions_v2.json [--slow 4] [--seed 1]
"""
import argparse, json, os, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import CFG, connect, now, event, load_questions, StandInLLM
from agents import open_db, run_sql, result_to_answer

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--queue"); ap.add_argument("--questions"); ap.add_argument("--db", default="retail.db")
ap.add_argument("--slow", type=float, default=1.0); ap.add_argument("--seed", type=int, default=0)
a = ap.parse_args()
Q = load_questions(a.questions); llm = StandInLLM(a.seed)
con = connect(a.queue)

def heartbeat():
    hc = connect(a.queue)
    while True:
        hc.execute("INSERT INTO heartbeats(agent,pid,ts,alive) VALUES(?,?,?,1) ON CONFLICT(agent) DO UPDATE SET ts=excluded.ts, pid=excluded.pid",
                   (a.name, os.getpid(), now()))
        time.sleep(CFG["hb"])
threading.Thread(target=heartbeat, daemon=True).start()
event(con, "agent_start", a.name, {"pid": os.getpid(), "slow": a.slow})

def claim():
    con.execute("BEGIN IMMEDIATE")
    try:
        row = con.execute("SELECT id, qid, kind, part, attempt FROM tasks WHERE status='ready' AND (assigned IS NULL OR assigned=?) "
                          "ORDER BY prio, id LIMIT 1", (a.name,)).fetchone()
        if row: con.execute("UPDATE tasks SET status='leased', owner=?, started_at=? WHERE id=?", (a.name, now(), row[0]))
        con.execute("COMMIT"); return row
    except Exception:
        con.execute("ROLLBACK"); raise

def answer_for(q, wrong):
    """Run the chosen SQL for real against the as-of view of the data."""
    db = open_db(a.db, q["as_of"])
    res = run_sql(db, q["wrong_sql"] if wrong else q["sql"]); db.close()
    return result_to_answer(res)

while True:
    if con.execute("SELECT v FROM control WHERE k='stop'").fetchone(): break
    t = claim()
    if not t: time.sleep(CFG["poll"]); continue
    tid, qid, kind, part, attempt = t; q = Q[qid]
    t0 = time.time(); llm.call(kind, a.slow); result = {}
    final_step = kind == "solo" or (kind == "work" and (q["shape"] == "single" or (q["shape"] == "chain" and part == CFG["subtasks"] - 1))) or kind == "merge"
    if final_step:
        wrong = llm.makes_mistake(q["shape"])
        result = {"answer": answer_for(q, wrong), "wrong": wrong}
    elif kind == "check":
        prev = json.loads(con.execute("SELECT result FROM tasks WHERE qid=? AND attempt=? AND kind IN ('work','merge') AND result LIKE '%answer%' "
                                      "ORDER BY id DESC LIMIT 1", (qid, attempt)).fetchone()[0])
        result = {"reject": llm.checker_rejects(prev["wrong"])}
    # write the result only if this agent still owns the task (it may have been handed to another agent)
    cur = con.execute("UPDATE tasks SET status='done', finished_at=?, result=? WHERE id=? AND owner=? AND status='leased'",
                      (now(), json.dumps(result, default=str), tid, a.name))
    if cur.rowcount == 0: event(con, "late_result_dropped", a.name, {"task": tid})
