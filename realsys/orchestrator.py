"""Orchestrator process: turns finished steps into the next steps, runs the heartbeat monitor and
finishes questions. Two copies can run; only the holder of the leader lease works. If the leader is
killed, its lease runs out and the standby takes over from the state saved in queue.db.

  python orchestrator.py --name o1 --queue queue.db --questions ../questions_v2.json --mode balanced
"""
import argparse, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import CFG, connect, now, event, load_questions
from agents import correct

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--queue"); ap.add_argument("--questions")
ap.add_argument("--mode", choices=["single", "static", "balanced"])
a = ap.parse_args()
Q = load_questions(a.questions); con = connect(a.queue); N_SUB = CFG["subtasks"]
event(con, "orch_start", a.name, {"pid": os.getpid()})

def lease():
    """Take or renew the leader lease. Returns True if this process is the leader."""
    con.execute("BEGIN IMMEDIATE")
    row = con.execute("SELECT holder, until FROM leader WHERE id=1").fetchone(); t = now()
    if row is None or row[0] == a.name or row[1] < t:
        con.execute("INSERT INTO leader VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET holder=excluded.holder, until=excluded.until",
                    (a.name, t + CFG["lease"]))
        if row is not None and row[0] != a.name: event(con, "takeover", a.name, {"from": row[0]})
        con.execute("COMMIT"); return True
    con.execute("COMMIT"); return False

def add(qid, kind, part, attempt, prev_end):
    qa = con.execute("SELECT arrive, idx, assigned FROM questions WHERE qid=?", (qid,)).fetchone()
    con.execute("INSERT INTO tasks(qid,kind,part,attempt,prio,status,assigned,ready_at,prev_end) VALUES(?,?,?,?,?,'ready',?,?,?)",
                (qid, kind, part, attempt, qa[0] + qa[1] * 1e-6, qa[2], now(), prev_end))

def start_work(q, attempt, prev_end):
    parts = N_SUB if q["shape"] == "branch" else 1
    for p in range(parts): add(q["id"], "work", p, attempt, prev_end)
    con.execute("UPDATE questions SET attempts=?, state='working' WHERE qid=?", (attempt, q["id"]))

def finish(q, attempt, t_end):
    r = con.execute("SELECT result FROM tasks WHERE qid=? AND attempt=? AND kind IN ('work','merge','solo') AND result LIKE '%answer%' "
                    "ORDER BY id DESC LIMIT 1", (q["id"], attempt)).fetchone()
    ans = json.loads(r[0])["answer"]
    con.execute("UPDATE questions SET finish=?, answer=?, correct=?, state='done', attempts=? WHERE qid=?",
                (t_end, json.dumps(ans, default=str), int(correct(ans, q["answer"])), attempt, q["id"]))

def handle(t):
    tid, qid, kind, part, attempt, fin, res = t; q = Q[qid]; res = json.loads(res or "{}")
    if kind == "solo": finish(q, attempt, fin)
    elif kind == "plan": start_work(q, attempt or 1, fin)
    elif kind == "work":
        if q["shape"] == "single": add(qid, "check", 0, attempt, fin)
        elif q["shape"] == "chain": add(qid, "work", part + 1, attempt, fin) if part < N_SUB - 1 else add(qid, "check", 0, attempt, fin)
        else:
            done = con.execute("SELECT COUNT(*), MAX(finished_at) FROM tasks WHERE qid=? AND attempt=? AND kind='work' AND status='done'", (qid, attempt)).fetchone()
            exists = con.execute("SELECT 1 FROM tasks WHERE qid=? AND attempt=? AND kind='merge'", (qid, attempt)).fetchone()
            if done[0] == N_SUB and not exists: add(qid, "merge", 0, attempt, done[1])
    elif kind == "merge": add(qid, "check", 0, attempt, fin)
    elif kind == "check":
        if res.get("reject") and attempt < CFG["max_attempts"]: start_work(q, attempt + 1, fin)
        else: finish(q, attempt, fin)

def monitor():
    if a.mode != "balanced": return                      # the baselines have no failure detection
    limit = now() - CFG["hb"] * CFG["miss"]
    for agent, ts in con.execute("SELECT agent, ts FROM heartbeats WHERE alive=1 AND ts<?", (limit,)).fetchall():
        con.execute("BEGIN IMMEDIATE")
        con.execute("UPDATE heartbeats SET alive=0 WHERE agent=?", (agent,))
        event(con, "detect", agent, {"last_heartbeat": ts})
        for (tid,) in con.execute("SELECT id FROM tasks WHERE status='leased' AND owner=?", (agent,)).fetchall():
            con.execute("UPDATE tasks SET status='ready', owner=NULL, redo=redo+1, ready_at=? WHERE id=?", (now(), tid))
            event(con, "requeue", agent, {"task": tid})
        con.execute("COMMIT")

last_lease, leader = 0, False
while True:
    if con.execute("SELECT v FROM control WHERE k='stop'").fetchone(): break
    if now() - last_lease > CFG["lease"] / 3:
        leader = lease(); last_lease = now()
    if not leader: time.sleep(CFG["hb"] / 2); continue
    batch = con.execute("SELECT id,qid,kind,part,attempt,finished_at,result FROM tasks WHERE status='done' AND consumed=0 ORDER BY id LIMIT 200").fetchall()
    for t in batch:
        con.execute("BEGIN IMMEDIATE")
        if con.execute("SELECT consumed FROM tasks WHERE id=?", (t[0],)).fetchone()[0] == 0:   # idempotent after a takeover
            handle(t); con.execute("UPDATE tasks SET consumed=1 WHERE id=?", (t[0],))
        con.execute("COMMIT")
    monitor()
    if not batch: time.sleep(CFG["poll"])
