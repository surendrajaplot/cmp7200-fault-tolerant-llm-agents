"""One agent process using Redis Streams.

  python agent_r.py --name a1 --port 6390 --mode balanced [--dedupe 1] [--crash-after-call 0.02] [--slow 4]

Loop
  1. On start, first finish any messages this agent was given before it crashed (its own PEL, ID '0').
  2. XREADGROUP from tasks:next (follow-up steps) first, otherwise block on tasks:next + tasks:new.
  3. Read what it needs from the blackboard, do the step (LLM call + real SQL), write the result.
  4. First finisher wins (HSETNX finished_by): a late result from an agent wrongly declared dead is dropped.
  5. XACK the message and announce the step on the 'done' stream.

Duplicate-call safeguard (--dedupe 1): the LLM response is saved in Redis (llm:<step>) immediately after the
call, BEFORE the result is written. If the agent crashes after paying for the call, the retry reuses the saved
response instead of calling the model again.
"""
import argparse, json, os, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common_r import CFG, GROUP, connect, now, event, streams, step_key, StandInLLM
from agents import open_db, run_sql, result_to_answer

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--port", type=int); ap.add_argument("--mode", default="balanced")
ap.add_argument("--questions"); ap.add_argument("--db"); ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--slow", type=float, default=1.0); ap.add_argument("--dedupe", type=int, default=1)
ap.add_argument("--crash-after-call", type=float, default=0.0)
ap.add_argument("--sleepy", type=int, default=0)   # 1 = start asleep; the scaler wakes it over pub/sub
a = ap.parse_args()
Q = {q["id"]: q for q in json.load(open(a.questions))}
r = connect(a.port); llm = StandInLLM(a.seed + os.getpid())
NEXT, NEW = streams(a.mode, a.name)

def heartbeat():
    hr = connect(a.port)
    while True:
        hr.set(f"hb:{a.name}", os.getpid(), px=int(CFG["hb"] * CFG["miss"] * 1000))   # expires if not renewed
        time.sleep(CFG["hb"])
r.set(f"hb:{a.name}", os.getpid(), px=int(CFG["hb"] * CFG["miss"] * 1000))   # first heartbeat BEFORE announcing (avoids a false "dead")
threading.Thread(target=heartbeat, daemon=True).start()
r.sadd("agents:alive", a.name); event(r, "agent_start", a.name, {"pid": os.getpid()})

def sql_answer(q, wrong):
    db = open_db(a.db, q["as_of"]); res = run_sql(db, q["wrong_sql"] if wrong else q["sql"]); db.close()
    return result_to_answer(res)

def llm_step(q, kind, part, attempt):
    """One LLM call for one logical step, with the duplicate-call safeguard."""
    key = step_key(q["id"], kind, part, attempt)
    if a.dedupe:
        saved = r.get(f"llm:{key}")
        if saved is not None:
            r.incr("stat:llm_reused"); return json.loads(saved)
    r.hincrby("stat:llm_started", key, 1)                                 # paid from the moment it starts
    llm.call(kind, a.slow)
    r.incr("stat:llm_calls"); r.hincrby("stat:llm_per_step", key, 1)
    final = kind in ("solo", "merge") or (kind == "work" and (q["shape"] == "single" or (q["shape"] == "chain" and part == CFG["subtasks"] - 1)))
    if final: resp = {"final": True, "wrong": llm.mistake(q["shape"])}
    elif kind == "check":
        prev = json.loads(r.hget(f"bb:{q['id']}", f"answer:{attempt}") or '{"wrong": false}')
        resp = {"reject": llm.rejects(prev["wrong"])}
    elif kind == "plan": resp = {"plan": "1. filter rows by period 2. aggregate 3. round"}
    else: resp = {"note": f"sub-step {part + 1} done"}
    if a.dedupe: r.set(f"llm:{key}", json.dumps(resp), ex=3600)          # write-ahead: save before anything else
    if a.crash_after_call and llm.rng.random() < a.crash_after_call:
        event(r, "crash_after_call", a.name, {"step": key}); os._exit(1)  # paid for the call, then died
    return resp

def do(fields):
    tid = fields["tid"]; t = r.hgetall(f"task:{tid}")
    q = Q[t["qid"]]; kind, part, attempt = t["kind"], int(t["part"]), int(t["attempt"])
    if a.dedupe and "finished_by" in t:                                   # already done by someone: skip, no LLM call
        r.incr("stat:skipped_done"); return
    r.hset(f"task:{tid}", mapping={"started_at": now(), "owner": a.name})
    r.hsetnx(f"task:{tid}", "first_start", now())
    resp = llm_step(q, kind, part, attempt)
    bb = f"bb:{q['id']}"
    if kind == "plan": r.hset(bb, "plan", resp["plan"])                  # blackboard: shared with later agents
    elif "note" in resp: r.hset(bb, f"note:{attempt}:{part}", resp["note"])
    elif resp.get("final"):
        ans = sql_answer(q, resp["wrong"])
        r.hset(bb, f"answer:{attempt}", json.dumps({"answer": ans, "wrong": resp["wrong"]}, default=str))
    elif "reject" in resp: r.hset(bb, f"verdict:{attempt}", json.dumps(resp))
    # first finisher wins; a late duplicate result is dropped
    if r.hsetnx(f"task:{tid}", "finished_by", a.name):
        r.hset(f"task:{tid}", mapping={"finished_at": now(), "result": json.dumps(resp)})
        r.xadd("done", {"tid": tid})
    else:
        r.incr("stat:late_dropped"); event(r, "late_result_dropped", a.name, {"tid": tid})

# 1. recover my own unfinished messages (after a restart with the same name)
for stream in (NEXT, NEW):
    for _, msgs in r.xreadgroup(GROUP, a.name, {stream: "0"}, count=100) or []:
        for mid, fields in msgs:
            if fields:
                event(r, "recover_own_pending", a.name, {"tid": fields["tid"]}); do(fields)
            r.xack(stream, GROUP, mid)

# 2. main loop. Awake time is recorded: it is the compute cost of keeping this agent running.
ps = r.pubsub(ignore_subscribe_messages=True); ps.subscribe(f"ctl:{a.name}")
awake = not a.sleepy; since = now()
def set_awake(v):
    global awake, since
    if v == awake: return
    if awake: r.hincrbyfloat("stat:awake_s", a.name, now() - since)
    awake, since = v, now()
    (r.sadd if v else r.srem)("agents:awake", a.name); event(r, "wake" if v else "sleep", a.name)
if awake: r.sadd("agents:awake", a.name)
while not r.exists("control:stop"):
    m = ps.get_message(timeout=0 if awake else 0.5)                       # wake-up / sleep signals (pub/sub)
    while m:
        set_awake(m["data"] == "wake"); m = ps.get_message(timeout=0)
    if not awake: continue                                                # asleep: no queue reads, no LLM calls
    got = r.xreadgroup(GROUP, a.name, {NEXT: ">"}, count=1) or r.xreadgroup(GROUP, a.name, {NEXT: ">", NEW: ">"}, count=1, block=200)
    for stream, msgs in got or []:
        for mid, fields in msgs:
            do(fields); r.xack(stream, GROUP, mid)
if awake: r.hincrbyfloat("stat:awake_s", a.name, now() - since)
