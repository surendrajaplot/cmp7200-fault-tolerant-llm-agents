"""A specialist agent (planner, worker or checker) in the blackboard version.

Blackboard architecture
  * bb:<qid> (Redis hash) is the blackboard for one question: plan, notes, answers, verdicts.
  * Specialists are the 'knowledge sources'. Each role has its own mailbox, the stream role:<role>,
    read with XREADGROUP by the agents of that role (actor model: an agent only acts on messages in its
    inbox and only communicates by sending messages).
  * There is NO orchestrator in the work path: after contributing to the board, a specialist posts the
    next job straight into the mailbox of the role that should act next.
      planner  -> posts the plan            -> worker job(s)
      worker   -> posts notes / the answer  -> next worker job, merge job, or checker job
      checker  -> posts the verdict         -> retry worker job(s), or finishes the question
  * Every job has a fixed ID (idempotency key). posted:<id> stops a job being posted twice, finished:<id>
    makes the first finisher win, and the LLM response is saved before anything else (write-ahead).
  * The agent sleeps until the supervisor wakes it over pub/sub (ctl:<name>).

  python specialist.py --role worker --name w1 --port 6400 --questions ../questions_v2.json --db ../retail.db
"""
import argparse, json, os, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, os.path.join(ROOT, "redisys"))
from common_r import CFG, connect, now, event, step_key, StandInLLM
from agents import open_db, run_sql, result_to_answer, correct

ap = argparse.ArgumentParser()
ap.add_argument("--role", choices=["planner", "worker", "checker"]); ap.add_argument("--name"); ap.add_argument("--port", type=int)
ap.add_argument("--questions"); ap.add_argument("--db"); ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--sleepy", type=int, default=1); ap.add_argument("--dedupe", type=int, default=1)
a = ap.parse_args()
Q = {q["id"]: q for q in json.load(open(a.questions))}
r = connect(a.port); llm = StandInLLM(a.seed + os.getpid()); N_SUB = CFG["subtasks"]
INBOX = f"role:{a.role}"; GROUP = "role"

# ---------------------------------------------------------------- liveness
r.set(f"hb:{a.name}", os.getpid(), px=int(CFG["hb"] * CFG["miss"] * 1000))
def heartbeat():
    hr = connect(a.port)
    while True:
        hr.set(f"hb:{a.name}", os.getpid(), px=int(CFG["hb"] * CFG["miss"] * 1000)); time.sleep(CFG["hb"])
threading.Thread(target=heartbeat, daemon=True).start()
r.hset("agents:role", a.name, a.role); r.sadd("agents:alive", a.name); event(r, "agent_start", a.name, {"role": a.role})

# ---------------------------------------------------------------- helpers
def post(role, qid, kind, part, attempt, prev_end):
    """Send a job to a role's mailbox, exactly once (idempotent)."""
    key = step_key(qid, kind, part, attempt)
    if r.set(f"posted:{key}", 1, nx=True):
        r.hset(f"job:{key}", mapping={"qid": qid, "kind": kind, "part": part, "attempt": attempt, "role": role,
                                     "ready_at": now(), "prev_end": prev_end})
        r.xadd(f"role:{role}", {"job": key})

def call_llm(key, kind, q, attempt, final):
    """One LLM call for one job, with the duplicate-call safeguard (saved response reused on a retry)."""
    if a.dedupe:
        saved = r.get(f"llm:{key}")
        if saved is not None: r.incr("stat:llm_reused"); return json.loads(saved)
    llm.call(kind)
    r.incr("stat:llm_calls"); r.hincrby("stat:llm_per_step", key, 1); r.hincrby("stat:llm_by_role", a.role, 1)
    if kind == "check":
        prev = json.loads(r.hget(f"bb:{q['id']}", f"answer:{attempt}") or '{"wrong": false}')
        resp = {"reject": llm.rejects(prev["wrong"])}
    elif final: resp = {"final": True, "wrong": llm.mistake(q["shape"])}
    else: resp = {"text": f"{kind} contribution"}
    if a.dedupe: r.set(f"llm:{key}", json.dumps(resp), ex=3600)
    return resp

def resp_is_final(q, kind, part):
    if kind == "merge": return True
    if kind != "work": return False
    return q["shape"] == "single" or (q["shape"] == "chain" and part == N_SUB - 1)

def sql_answer(q, wrong):
    db = open_db(a.db, q["as_of"]); res = run_sql(db, q["wrong_sql"] if wrong else q["sql"]); db.close()
    return result_to_answer(res)

# ---------------------------------------------------------------- the three specialists
def act(key):
    j = r.hgetall(f"job:{key}"); q = Q[j["qid"]]; qid = q["id"]
    kind, part, attempt = j["kind"], int(j["part"]), int(j["attempt"]); bb = f"bb:{qid}"
    if a.dedupe and r.exists(f"finished:{key}"): r.incr("stat:skipped_done"); return
    r.hsetnx(f"job:{key}", "first_start", now()); r.hset(f"job:{key}", mapping={"started_at": now(), "owner": a.name})
    final = resp_is_final(q, kind, part)
    resp = call_llm(key, kind, q, attempt, final)
    if r.exists(f"finished:{key}"):                            # someone already finished this job: drop my result
        r.incr("stat:late_dropped"); return
    t = now()   # follow-up jobs are posted BEFORE this job is marked finished (posting is idempotent), so a crash
                # in between only means the job is run again, never that its follow-ups are lost
    if kind == "plan":
        r.hset(bb, "plan", resp["text"])
        for p in range(N_SUB if q["shape"] == "branch" else 1): post("worker", qid, "work", p, 1, t)
    elif kind in ("work", "merge"):
        if final:
            ans = sql_answer(q, resp["wrong"])
            r.hset(bb, f"answer:{attempt}", json.dumps({"answer": ans, "wrong": resp["wrong"]}, default=str))
            post("checker", qid, "check", 0, attempt, t)
        elif q["shape"] == "chain":
            r.hset(bb, f"note:{attempt}:{part}", resp["text"]); post("worker", qid, "work", part + 1, attempt, t)
        else:                                                    # branch part: the last part to finish posts the merge
            r.hset(bb, f"note:{attempt}:{part}", resp["text"])
            r.sadd(f"{bb}:parts:{attempt}", part)
            if r.scard(f"{bb}:parts:{attempt}") == N_SUB: post("worker", qid, "merge", 0, attempt, t)
    elif kind == "check":
        r.hset(bb, f"verdict:{attempt}", json.dumps(resp))
        if resp["reject"] and attempt < CFG["max_attempts"]:
            for p in range(N_SUB if q["shape"] == "branch" else 1): post("worker", qid, "work", p, attempt + 1, t)
        else:
            got = json.loads(r.hget(bb, f"answer:{attempt}"))
            if r.hsetnx(f"q:{qid}", "finish", t):
                r.hset(f"q:{qid}", mapping={"correct": int(correct(got["answer"], q["answer"])), "state": "done", "attempts": attempt})
                r.incr("q_done")
    if r.set(f"finished:{key}", a.name, nx=True):              # mark the job finished last
        r.hset(f"job:{key}", mapping={"finished_at": t, "finished_by": a.name})

# ---------------------------------------------------------------- main loop with sleep / wake
ps = r.pubsub(ignore_subscribe_messages=True); ps.subscribe(f"ctl:{a.name}")
awake = not a.sleepy
if awake: r.sadd("agents:awake", a.name); event(r, "wake", a.name)
for _, msgs in r.xreadgroup(GROUP, a.name, {INBOX: "0"}, count=100) or []:   # finish my own jobs from before a restart
    for mid, f in msgs:
        if f: act(f["job"])
        r.xack(INBOX, GROUP, mid)
while not r.exists("control:stop"):
    m = ps.get_message(timeout=0 if awake else 0.5)
    while m:
        v = m["data"] == "wake"
        if v != awake:
            awake = v; (r.sadd if v else r.srem)("agents:awake", a.name); event(r, "wake" if v else "sleep", a.name)
        m = ps.get_message(timeout=0)
    if not awake: continue
    for _, msgs in r.xreadgroup(GROUP, a.name, {INBOX: ">"}, count=1, block=200) or []:
        for mid, f in msgs:
            act(f["job"]); r.xack(INBOX, GROUP, mid)
