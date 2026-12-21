"""Async agent host: ONE operating-system process runs MANY agent slots concurrently (asyncio).

An LLM call is mostly waiting for the network. A normal agent process makes one call at a time and is idle
while it waits; here, while one slot waits, the other slots work. Each slot behaves exactly like one agent:
  * its own consumer name in the Redis consumer group (<process>s<i>), so XREADGROUP gives each step to one slot
    and every slot's unfinished steps stay in its own pending list;
  * its own heartbeat key, renewed by the process for all its slots, so the orchestrator's monitor works
    unchanged (if the process dies, all of its slots' heartbeats stop and their steps are re-queued);
  * the same duplicate-call safeguard and 'first finisher wins' rule as agent_r.py.
SQL runs in a worker thread so it does not block the other slots.

Sleep / wake (autoscaling): every slot listens on its own Pub/Sub channel ctl:<slot>. 'sleep' -> the slot finishes
its current step and stops reading the queue (no LLM calls, no cost); 'wake' -> it starts reading again. The set
agents:awake always shows who is working. --awake K starts only the first K slots of this host awake.

Priority (--priority 1, FIFO + priority): steps wait in streams per class (pri:<class>:next for follow-up steps,
pri:<class>:new for first steps). A free slot looks at the oldest waiting step of each stream; its effective time is
its question's arrival time - BOOST * weight. The slot takes the earliest effective time (follow-ups win ties), so
emergencies jump ahead, a started question is finished before new ones begin, and a low-priority question that has
waited long enough still wins: nothing starves. Crash safety is unchanged (consumer groups + pending lists).

  python agent_async.py --name p1 --slots 25 --port 6390 --questions ../questions_v2.json --db ../retail.db
"""
import argparse, asyncio, json, math, os, random, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
import redis.asyncio as aredis
from common_r import CFG, GROUP, PRI_STREAMS, WEIGHT, BOOST, streams, step_key
from agents import open_db, run_sql, result_to_answer

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--slots", type=int, default=10); ap.add_argument("--port", type=int)
ap.add_argument("--questions"); ap.add_argument("--db"); ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--dedupe", type=int, default=1)
ap.add_argument("--awake", type=int, default=-1)       # slots that start awake (-1 = all); the rest wait for 'wake'
ap.add_argument("--priority", type=int, default=0)
a = ap.parse_args()
Q = {q["id"]: q for q in json.load(open(a.questions))}
NEXT, NEW = streams("balanced"); SLOTS = [f"{a.name}s{i}" for i in range(a.slots)]
rng = random.Random(a.seed + os.getpid()); TTL = int(CFG["hb"] * CFG["miss"] * 1000)
now = time.time
K = a.slots if a.awake < 0 else a.awake
AWAKE = {s: asyncio.Event() for s in SLOTS}                       # set = awake
CLS = {s: s.split(":")[1] for s in PRI_STREAMS}

def sql_answer(q, wrong):
    db = open_db(a.db, q["as_of"]); res = run_sql(db, q["wrong_sql"] if wrong else q["sql"]); db.close()
    return result_to_answer(res)

async def llm_step(r, me, q, kind, part, attempt):
    key = step_key(q["id"], kind, part, attempt)
    if a.dedupe:
        saved = await r.get(f"llm:{key}")
        if saved is not None: await r.incr("stat:llm_reused"); return json.loads(saved)
    await r.hincrby("stat:llm_started", key, 1)
    d = rng.lognormvariate(math.log(CFG["llm_median"]), CFG["llm_sigma"]) * CFG["mult"][kind] * float(os.environ.get("LLM_SCALE", "1"))
    await asyncio.sleep(d)                                         # waiting for the model: other slots run meanwhile
    await r.incr("stat:llm_calls"); await r.hincrby("stat:llm_per_step", key, 1)
    final = kind in ("solo", "merge") or (kind == "work" and (q["shape"] == "single" or (q["shape"] == "chain" and part == CFG["subtasks"] - 1)))
    if final: resp = {"final": True, "wrong": rng.random() < CFG["p_err"][q["shape"]]}
    elif kind == "check":
        prev = json.loads(await r.hget(f"bb:{q['id']}", f"answer:{attempt}") or '{"wrong": false}')
        resp = {"reject": rng.random() < (CFG["p_detect"] if prev["wrong"] else CFG["p_false_reject"])}
    elif kind == "plan": resp = {"plan": "1. filter rows by period 2. aggregate 3. round"}
    else: resp = {"note": f"sub-step {part + 1} done"}
    if a.dedupe: await r.set(f"llm:{key}", json.dumps(resp), ex=3600)
    return resp

async def do(r, me, tid):
    t = await r.hgetall(f"task:{tid}")
    q = Q[t["qid"]]; kind, part, attempt = t["kind"], int(t["part"]), int(t["attempt"])
    if a.dedupe and "finished_by" in t: await r.incr("stat:skipped_done"); return
    await r.hset(f"task:{tid}", mapping={"started_at": now(), "owner": me}); await r.hsetnx(f"task:{tid}", "first_start", now())
    resp = await llm_step(r, me, q, kind, part, attempt); bb = f"bb:{q['id']}"
    if kind == "plan": await r.hset(bb, "plan", resp["plan"])
    elif "note" in resp: await r.hset(bb, f"note:{attempt}:{part}", resp["note"])
    elif resp.get("final"):
        ans = await asyncio.to_thread(sql_answer, q, resp["wrong"])
        await r.hset(bb, f"answer:{attempt}", json.dumps({"answer": ans, "wrong": resp["wrong"]}, default=str))
    elif "reject" in resp: await r.hset(bb, f"verdict:{attempt}", json.dumps(resp))
    if await r.hsetnx(f"task:{tid}", "finished_by", me):
        await r.hset(f"task:{tid}", mapping={"finished_at": now(), "result": json.dumps(resp)}); await r.xadd("done", {"tid": tid})
    else:
        await r.incr("stat:late_dropped")

async def read_priority(r, me):
    """FIFO + priority: pick the class whose oldest waiting step has the earliest effective arrival time."""
    p = r.pipeline()
    for s in PRI_STREAMS: p.xinfo_groups(s)
    last = [next((g["last-delivered-id"] for g in gs if g["name"] == GROUP), "0-0") for gs in await p.execute()]
    p = r.pipeline()
    for s, l in zip(PRI_STREAMS, last): p.xrange(s, "(" + l, "+", count=1)
    best, best_t = None, None
    for s, head in zip(PRI_STREAMS, await p.execute()):
        if head:
            mid, f = head[0]
            t = float(f.get("t") or int(mid.split("-")[0]) / 1000) - BOOST * WEIGHT[CLS[s]]
            if best_t is None or t < best_t - 1e-9: best, best_t = s, t      # PRI_STREAMS lists 'next' first: wins ties
    if best:
        got = await r.xreadgroup(GROUP, me, {best: ">"}, count=1)
        if got: return got
    return await r.xreadgroup(GROUP, me, {s: ">" for s in PRI_STREAMS}, count=1, block=200)

async def slot(me, r):
    for stream in [NEXT, NEW] + (PRI_STREAMS if a.priority else []):   # finish this slot's own unfinished steps first
        for _, msgs in await r.xreadgroup(GROUP, me, {stream: "0"}, count=100) or []:
            for mid, f in msgs:
                if f: await do(r, me, f["tid"])
                await r.xack(stream, GROUP, mid)
    while not await r.exists("control:stop"):
        if not AWAKE[me].is_set():                                 # asleep: no queue reads, no LLM calls
            try: await asyncio.wait_for(AWAKE[me].wait(), 0.5)
            except asyncio.TimeoutError: pass
            continue
        if a.priority: got = await read_priority(r, me)
        else: got = await r.xreadgroup(GROUP, me, {NEXT: ">"}, count=1) or await r.xreadgroup(GROUP, me, {NEXT: ">", NEW: ">"}, count=1, block=200)
        for stream, msgs in got or []:
            for mid, f in msgs:
                await do(r, me, f["tid"]); await r.xack(stream, GROUP, mid)

async def control(r):
    """Sleep / wake signals for this host's slots (Pub/Sub, one channel per slot)."""
    ps = r.pubsub(); await ps.psubscribe(f"ctl:{a.name}s*")
    async for m in ps.listen():
        if m["type"] != "pmessage": continue
        s = m["channel"][len("ctl:"):]
        if s not in AWAKE: continue
        if m["data"] == "wake" and not AWAKE[s].is_set():
            AWAKE[s].set(); await r.sadd("agents:awake", s)
            await r.xadd("events", {"t": now(), "ev": "wake", "who": s, "info": "{}"})
        elif m["data"] == "sleep" and AWAKE[s].is_set():
            AWAKE[s].clear(); await r.srem("agents:awake", s)
            await r.xadd("events", {"t": now(), "ev": "sleep", "who": s, "info": "{}"})

async def heartbeat(r):
    while True:
        p = r.pipeline()
        for s in SLOTS: p.set(f"hb:{s}", os.getpid(), px=TTL)
        await p.execute(); await asyncio.sleep(CFG["hb"])

async def main():
    pool = aredis.ConnectionPool(host="127.0.0.1", port=a.port, decode_responses=True, max_connections=a.slots * 2 + 10)
    r = aredis.Redis(connection_pool=pool)
    p = r.pipeline()
    for s in SLOTS: p.set(f"hb:{s}", os.getpid(), px=TTL)      # first heartbeat before announcing
    await p.execute()
    for s in SLOTS[:K]: AWAKE[s].set()
    ctl = asyncio.create_task(control(r)); await asyncio.sleep(0.05)   # listen before announcing
    await r.sadd("agents:alive", *SLOTS)
    if K: await r.sadd("agents:awake", *SLOTS[:K])
    hb = asyncio.create_task(heartbeat(r))
    await asyncio.gather(*(slot(s, r) for s in SLOTS))
    hb.cancel(); ctl.cancel()

asyncio.run(main())
