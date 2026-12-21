"""One worker agent = one operating-system process.

Loop: send a heartbeat every CFG['hb'] seconds (background thread), claim the next ready task from the
shared queue in one atomic transaction, do it, write the result. A step that produces an answer runs
its SQL for real on retail.db (read-only, limited to data before the question's as-of time).

  python agent.py --name a1 --queue queue.db --questions ../questions_v2.json [--slow 4] [--seed 1]
"""
import argparse, json, os, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import CFG, connect, now, event, load_questions, StandInLLM
from agents import open_db, run_sql, result_to_answer, LLM, extract, SCHEMA, ANSWER_RULES

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--queue"); ap.add_argument("--questions"); ap.add_argument("--db", default="retail.db")
ap.add_argument("--slow", type=float, default=1.0); ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--provider", default="standin", choices=["standin", "wiring-test", "anthropic", "openai"]); ap.add_argument("--model", default="claude-haiku-5-5")
a = ap.parse_args()
Q = load_questions(a.questions); llm = StandInLLM(a.seed)
class WiringTest:
    """Test provider: returns fixed replies in the right format (uses the known SQL) to test the plumbing only."""
    def __call__(self, system, user):
        time.sleep(0.05)
        if "planning agent" in system: return "<plan>1. filter dates 2. aggregate 3. round</plan>"
        if "checking agent" in system: return "<verdict>accept</verdict><reason>looks right</reason>"
        if "SQL worker" in system:
            qtext = user.split("\n")[0][len("Question: "):]
            return "<sql>" + next(x["sql"] for x in Q.values() if x["question"] == qtext) + "</sql>"
        return "Compute the filtered total."
real = (None if a.provider == "standin" else WiringTest() if a.provider == "wiring-test"
        else LLM(a.provider, a.model))      # a real model needs an API key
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

def earlier(qid, attempt, kinds):
    rows = con.execute(f"SELECT kind, part, result FROM tasks WHERE qid=? AND status='done' AND (kind='plan' OR attempt=?) "
                       f"AND kind IN ({','.join('?' * len(kinds))}) ORDER BY id", (qid, attempt, *kinds)).fetchall()
    return [(k, p, json.loads(r or "{}")) for k, p, r in rows]

def real_step(q, kind, part, attempt):
    """The same steps, done by a real model. Notes from earlier steps are passed along (the handover)."""
    plan = next((r.get("plan", "") for k, _, r in earlier(q["id"], attempt, ["plan"])), "")
    notes = "\n".join(f"- step {p + 1}: {r.get('note', '')}" for k, p, r in earlier(q["id"], attempt, ["work"]) if r.get("note"))
    if kind == "plan":
        out = real("You are the planning agent in a data-analysis team. Break the question into exactly 3 short numbered steps "
                   "a SQL analyst can follow. Name tables, filters, date ranges and aggregations. Do not write SQL.\n" + SCHEMA,
                   f"Question: {q['question']}\nReturn the plan inside <plan></plan>.")
        return {"plan": extract("plan", out) or out}
    final = kind in ("merge", "solo") or (kind == "work" and (q["shape"] == "single" or (q["shape"] == "chain" and part == CFG["subtasks"] - 1)))
    if kind == "check":
        last = [r for k, _, r in earlier(q["id"], attempt, ["work", "merge"]) if "answer" in r][-1]
        out = real("You are the checking agent. Check that the SQL answers the question exactly: right tables, filters, date range, "
                   "aggregation, ranking and rounding. Reply <verdict>accept</verdict> or <verdict>reject</verdict> with a one-line "
                   "reason in <reason></reason>.\n" + SCHEMA,
                   f"Question: {q['question']}\nSQL:\n{last.get('sql')}\nResult: {json.dumps(last.get('answer'), default=str)[:1500]}")
        return {"reject": "reject" in (extract("verdict", out) or "accept").lower(), "reason": extract("reason", out)}
    if not final:
        out = real("You are a worker agent. Do ONLY the given step of the plan: say in one or two sentences exactly what to compute "
                   "(table, filter, grouping). Do not answer the whole question.\n" + SCHEMA,
                   f"Question: {q['question']}\nPlan:\n{plan}\nNotes so far:\n{notes or '(none)'}\nYour step: {part + 1}")
        return {"note": out.strip()[:600]}
    out = real("You are the SQL worker agent. Write ONE SQLite query whose result is the final answer "
               "(round money and percentages to 2 decimals; for top-k return key and value, best first).\n" + SCHEMA,
               f"Question: {q['question']}\nPlan:\n{plan}\nNotes from other agents:\n{notes or '(none)'}\nReturn the query inside <sql></sql>.")
    sql = extract("sql", out) or ""
    db = open_db(a.db, q["as_of"]); res = run_sql(db, sql); db.close()
    return {"answer": result_to_answer(res), "sql": sql, "error": res.get("error")}

while True:
    if con.execute("SELECT v FROM control WHERE k='stop'").fetchone(): break
    t = claim()
    if not t: time.sleep(CFG["poll"]); continue
    tid, qid, kind, part, attempt = t; q = Q[qid]
    if real is not None:
        result = real_step(q, kind, part, attempt)
        cur = con.execute("UPDATE tasks SET status='done', finished_at=?, result=? WHERE id=? AND owner=? AND status='leased'",
                          (now(), json.dumps(result, default=str), tid, a.name))
        if cur.rowcount == 0: event(con, "late_result_dropped", a.name, {"task": tid})
        continue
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
