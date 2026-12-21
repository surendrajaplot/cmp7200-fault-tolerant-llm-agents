"""Orchestrator for the Redis version (leader + standby, like the SQLite version).

* Leader lease: SET leader <name> NX PX <lease>; renewed only by the holder (small Lua script).
* Reads the 'done' stream with its own consumer group. A standby that takes over first re-reads the
  messages the old leader had received but not acknowledged, so no finished step is missed.
* Every finished step is handled once (HSETNX consumed) even if it is read twice.
* Monitor (balanced mode): an agent whose heartbeat key has expired is dead. Its unacknowledged messages
  (XPENDING for that consumer) are put back on tasks:next for the next free agent, and acknowledged.
"""
import argparse, json, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common_r import CFG, GROUP, ORCH_GROUP, PRI_STREAMS, connect, now, event, streams, step_key, pri_stream
from agents import correct

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--port", type=int); ap.add_argument("--mode", default="balanced")
ap.add_argument("--questions"); ap.add_argument("--monitor", type=int, default=1); ap.add_argument("--checker", type=int, default=1)
ap.add_argument("--priority", type=int, default=0)   # 1 = every step goes to its question's priority stream
a = ap.parse_args()
Q = {q["id"]: q for q in json.load(open(a.questions))}
r = connect(a.port); N_SUB = CFG["subtasks"]
RENEW = r.register_script("if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end")
event(r, "orch_start", a.name, {"pid": os.getpid()})

def is_leader():
    ms = int(CFG["lease"] * 1000)
    if RENEW(keys=["leader"], args=[a.name, ms]): return True
    if r.set("leader", a.name, nx=True, px=ms):
        prev = r.getset("leader:last", a.name)
        if prev and prev != a.name: event(r, "takeover", a.name, {"from": prev})
        return True
    return False

def add(qid, kind, part, attempt, prev_end, redo=0):
    """Create a step. Its ID is fixed by (question, kind, part, attempt), so creating it twice
    (e.g. after an orchestrator takeover) does nothing: the ID is an idempotency key."""
    tid = step_key(qid, kind, part, attempt)
    if not r.hsetnx(f"task:{tid}", "qid", qid): return
    qa = r.hgetall(f"q:{qid}")
    r.hset(f"task:{tid}", mapping={"kind": kind, "part": part, "attempt": attempt, "ready_at": now(),
                                   "prev_end": prev_end if prev_end is not None else "", "redo": redo})
    nxt, new = streams(a.mode, qa.get("assigned") or None)
    if a.priority:       # entries carry the question's arrival time: the head-start rule is applied per question
        r.xadd(pri_stream(qa.get("cls", "standard"), kind not in ("plan", "solo")), {"tid": tid, "t": qa.get("arrive", now())}); return
    r.xadd(new if kind in ("plan", "solo") else nxt, {"tid": tid})

def start_work(qid, attempt, prev_end):
    for p in range(N_SUB if Q[qid]["shape"] == "branch" else 1): add(qid, "work", p, attempt, prev_end)
    r.hset(f"q:{qid}", "attempts", attempt)

def finish(qid, attempt, t_end):
    got = json.loads(r.hget(f"bb:{qid}", f"answer:{attempt}"))
    ok = int(correct(got["answer"], Q[qid]["answer"]))
    if r.hsetnx(f"q:{qid}", "finish", t_end):
        r.hset(f"q:{qid}", mapping={"answer": json.dumps(got["answer"], default=str), "correct": ok, "state": "done", "attempts": attempt})
        r.incr("q_done")

def answered(qid, attempt, fin):
    """An answer is ready: send it to the checker, or (ablation: no checker) accept it as it is."""
    if a.checker: add(qid, "check", 0, attempt, fin)
    else: finish(qid, attempt, fin)

def handle(tid):
    t = r.hgetall(f"task:{tid}"); qid, kind = t["qid"], t["kind"]
    part, attempt, fin = int(t["part"]), int(t["attempt"]), float(t["finished_at"]); shape = Q[qid]["shape"]
    res = json.loads(t.get("result") or "{}")
    if kind == "solo": finish(qid, attempt, fin)
    elif kind == "plan": start_work(qid, 1, fin)
    elif kind == "work":
        if shape == "single": answered(qid, attempt, fin)
        elif shape == "chain": add(qid, "work", part + 1, attempt, fin) if part < N_SUB - 1 else answered(qid, attempt, fin)
        elif all(r.hexists(f"task:{step_key(qid, 'work', p, attempt)}", "finished_by") for p in range(N_SUB)):
            add(qid, "merge", 0, attempt, fin)                                   # last parallel part finished
    elif kind == "merge": answered(qid, attempt, fin)
    elif kind == "check":
        if res.get("reject") and attempt < CFG["max_attempts"]: start_work(qid, attempt + 1, fin)
        else: finish(qid, attempt, fin)

def monitor():
    if a.mode != "balanced" or not a.monitor: return
    for agent in r.smembers("agents:alive"):
        if r.exists(f"hb:{agent}"): continue
        r.srem("agents:alive", agent); r.srem("agents:awake", agent); event(r, "detect", agent)
        for stream in ["tasks:next", "tasks:new"] + (PRI_STREAMS if a.priority else []):
            for p in r.xpending_range(stream, GROUP, "-", "+", 1000, consumername=agent):
                msg = r.xrange(stream, p["message_id"], p["message_id"])
                if msg:
                    tid = msg[0][1]["tid"]
                    if not r.hexists(f"task:{tid}", "finished_by"):
                        r.hincrby(f"task:{tid}", "redo", 1); r.hset(f"task:{tid}", "requeued_at", now())
                        if a.priority:
                            qa = r.hgetall(f"q:{r.hget(f'task:{tid}', 'qid')}")
                            r.xadd(pri_stream(qa.get("cls", "standard"), True), {"tid": tid, "t": qa.get("arrive", now())})
                        else: r.xadd("tasks:next", {"tid": tid})
                        event(r, "requeue", agent, {"tid": tid})
                r.xack(stream, GROUP, p["message_id"])

leader, last, fresh = False, 0, True
while not r.exists("control:stop"):
    if now() - last > CFG["lease"] / 3:
        was = leader; leader = is_leader(); last = now()
        if leader and not was: fresh = True
    if not leader: time.sleep(CFG["hb"] / 2); continue
    # after becoming leader, first re-read 'done' messages delivered to any orchestrator but not acknowledged
    if fresh:
        for p in r.xpending_range("done", ORCH_GROUP, "-", "+", 10000):
            r.xclaim("done", ORCH_GROUP, a.name, 0, [p["message_id"]])
        got = r.xreadgroup(ORCH_GROUP, a.name, {"done": "0"}, count=10000); fresh = False
    else:
        got = r.xreadgroup(ORCH_GROUP, a.name, {"done": ">"}, count=200, block=20)
    for _, msgs in got or []:
        for mid, f in msgs:
            if f and not r.hexists(f"task:{f['tid']}", "consumed"):
                handle(f["tid"]); r.hset(f"task:{f['tid']}", "consumed", 1)    # handle first: safe to repeat
            r.xack("done", ORCH_GROUP, mid)
    monitor()
