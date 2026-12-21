"""Pilot of the scalable, fault-tolerant multi-agent architecture.

Real components: Redis server, Redis Streams work queue with consumer groups,
separate OS worker processes, leader orchestrator with a Redis lease and a
standby, versioned shared state with compare-and-set commits (Lua), lineage
(per-version history), rule-based checker, dependency-aware recovery, and
real process crashes (SIGKILL).

Stand-in: the LLM generation step is a deterministic analysis of the agent's
input plus a timed delay drawn from a fixed distribution (no model API is
available in the pilot environment).
"""
import os, sys, json, time, random, signal, statistics, subprocess
import multiprocessing as mp
import redis

PORT = 6390
GEN = (0.30, 0.80)        # stand-in generation delay (s)
LEASE_MS = 3000           # orchestrator lease
RECLAIM_IDLE_MS = 2000    # re-deliver unacknowledged tasks after this idle time
WF_TIMEOUT = 6.0          # baseline whole-task retry timeout (s)

def R():
    return redis.Redis(port=PORT, decode_responses=True)

# ---------------------------------------------------------------- Lua scripts
BASE_UPDATE = """
local v = redis.call('HINCRBYFLOAT', KEYS[1], 'val', ARGV[1])
local ver = redis.call('HINCRBY', KEYS[1], 'ver', 1)
redis.call('RPUSH', KEYS[2], v)
return ver
"""
# KEYS: base, sum, res, contrib   ARGV: base_ver_read, sum_ver_read, value, sc, mode(versioned|noidem), repair(0/1)
COMMIT_V = """
local bver = redis.call('HGET', KEYS[1], 'ver')
if bver ~= ARGV[1] then return -1 end
local sver = redis.call('HGET', KEYS[2], 'ver') or '0'
if sver ~= ARGV[2] then return -2 end
local value = tonumber(ARGV[3])
local already = redis.call('SISMEMBER', KEYS[4], ARGV[4])
if already == 1 and ARGV[6] == '1' then
  local old = tonumber(redis.call('HGET', KEYS[3], 'val'))
  redis.call('HINCRBYFLOAT', KEYS[2], 'val', value - old)
  redis.call('HINCRBY', KEYS[2], 'ver', 1)
  redis.call('HSET', KEYS[3], 'val', ARGV[3], 'bver', ARGV[1])
  return 3
end
if already == 1 and ARGV[5] == 'versioned' then return 2 end
redis.call('HINCRBYFLOAT', KEYS[2], 'val', value)
redis.call('HINCRBY', KEYS[2], 'ver', 1)
redis.call('HSET', KEYS[3], 'val', ARGV[3], 'bver', ARGV[1])
redis.call('SADD', KEYS[4], ARGV[4])
return 1
"""
LEASE_RENEW = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
return 0
"""

# ------------------------------------------------------------------ processes
def replayer(events, rate, stop_at):
    r = R(); upd = r.register_script(BASE_UPDATE)
    i, t0 = 0, time.time()
    while time.time() < stop_at and i < len(events):
        due = int((time.time() - t0) * rate)
        while i < min(due, len(events)):
            sc, amt = events[i]
            upd(keys=[f"base:{sc}", f"hist:{sc}"], args=[amt]); i += 1
        time.sleep(0.02)

def analyse(value, wf, sc, attempt, r):
    """Stand-in for the LLM step: compute the answer from the input, after a delay."""
    time.sleep(random.uniform(*GEN))
    if attempt == 0 and r.get(f"plant:{wf}") == sc:      # planted wrong result
        return round(value * 1.3, 2)
    return value

def maybe_crash(r, wid, point):
    if r.get(f"crash:{wid}") == point:
        r.delete(f"crash:{wid}")
        r.rpush("events", json.dumps({"ev": "crash", "wid": wid, "point": point, "t": time.time()}))
        os.kill(os.getpid(), signal.SIGKILL)

def worker(wid, mode, seed):
    """mode: 'baseline' (list queue, no versions) | 'versioned' | 'noidem' (versioned, no idempotency)"""
    random.seed(seed); r = R(); commit = r.register_script(COMMIT_V)
    while True:
        if mode == "baseline":
            item = r.blpop("q:list", timeout=1)
            if not item: continue
            task, msg_id = json.loads(item[1]), None
        else:
            res = r.xreadgroup("g", wid, {"q:stream": ">"}, count=1, block=1000)
            if not res: continue
            msg_id, fields = res[0][1][0]
            task = json.loads(fields["t"])
        wf, sc, repair = task["wf"], task["sc"], task.get("repair", 0)
        start, gen_calls, outcome = time.time(), 0, None
        r.set(f"busy:{wid}", f"{wf}:{sc}")
        for attempt in range(12):
            b = r.hgetall(f"base:{sc}"); s = r.hgetall(f"sum:{wf}")
            bval, bver = float(b["val"]), b["ver"]
            sval, sver = float(s.get("val", 0)), s.get("ver", "0")
            maybe_crash(r, wid, "gen")
            value = analyse(round(bval, 2), wf, sc, task.get("attempt", 0) + attempt if not repair else 1, r)
            gen_calls += 1
            if mode == "baseline":
                stale = r.hget(f"base:{sc}", "ver") != bver
                pipe = r.pipeline()
                pipe.hset(f"sum:{wf}", mapping={"val": sval + value, "ver": int(sver) + 1})
                pipe.hset(f"res:{wf}:{sc}", mapping={"val": value, "bver": bver})
                pipe.sadd(f"contrib:{wf}", sc); pipe.execute()
                outcome = "stale" if stale else "ok"; break
            rc = commit(keys=[f"base:{sc}", f"sum:{wf}", f"res:{wf}:{sc}", f"contrib:{wf}"],
                        args=[bver, sver, value, sc, mode, repair])
            if rc in (1, 2, 3): outcome = {1: "ok", 2: "dup_skipped", 3: "repaired"}[rc]; break
            r.incr("stat:reject_stale" if rc == -1 else "stat:reject_conflict")
        maybe_crash(r, wid, "postwrite")
        if msg_id: r.xack("q:stream", "g", msg_id)
        r.delete(f"busy:{wid}")
        r.rpush("metrics", json.dumps({"wf": wf, "sc": sc, "lat": time.time() - start,
                                       "gen": gen_calls, "out": outcome, "end": time.time()}))

def enqueue(r, mode, wf, codes, repair=0):
    for sc in codes:
        t = json.dumps({"wf": wf, "sc": sc, "repair": repair})
        if mode == "baseline": r.rpush("q:list", t)
        else: r.xadd("q:stream", {"t": t})

def orchestrator(oid, mode, plan, W, recovery, standby):
    """Leader/standby orchestrator with lease, admission control, checker and recovery."""
    r = R(); renew = r.register_script(LEASE_RENEW)
    while not r.set("lease:orch", oid, nx=True, px=LEASE_MS):
        if not standby: return
        time.sleep(0.2)
    r.rpush("events", json.dumps({"ev": "leader", "oid": oid, "t": time.time()}))
    last_renew, started = 0, {}
    while True:
        now = time.time()
        if now - last_renew > 1.0:
            if not renew(keys=["lease:orch"], args=[oid, LEASE_MS]): return
            last_renew = now
        # reclaim unacknowledged tasks from crashed workers (queue modes only)
        if mode != "baseline":
            try:
                _, claimed, *_ = r.xautoclaim("q:stream", "g", oid, RECLAIM_IDLE_MS, "0-0", count=50)
                for mid, f in claimed:
                    r.xadd("q:stream", f); r.xack("q:stream", "g", mid)
                    r.rpush("events", json.dumps({"ev": "redeliver", "t": time.time()}))
            except redis.ResponseError: pass
        # admission control: keep at most W workflows active; checkpoint in Redis
        active = [w for w in r.smembers("wf:active")]
        while len(active) < W:
            i = r.incr("orch:next") - 1
            if i >= len(plan): r.decr("orch:next"); break
            wf, codes = plan[i]
            if r.set(f"enq:{wf}", 1, nx=True):
                r.sadd("wf:active", wf); r.hset("wf:start", wf, time.time())
                enqueue(r, mode, wf, codes)
            active.append(wf)
        # completion, checking and recovery
        for wf in list(r.smembers("wf:active")):
            codes = dict(plan)[wf]
            if r.scard(f"contrib:{wf}") == len(codes) and not r.llen(f"pending:{wf}"):
                bad = []
                if recovery != "none":
                    for sc in codes:
                        res = r.hgetall(f"res:{wf}:{sc}")
                        truth = float(r.lindex(f"hist:{sc}", int(res["bver"]) - 1))
                        if abs(float(res["val"]) - round(truth, 2)) > 0.011: bad.append(sc)
                if bad:
                    r.rpush("events", json.dumps({"ev": "detected", "wf": wf, "n": len(bad), "t": time.time()}))
                    r.delete(f"plant:{wf}")
                    if recovery == "dependency":
                        r.incrby("stat:recompute", len(bad)); enqueue(r, mode, wf, bad, repair=1)
                        r.rpush(f"pending:{wf}", *bad)
                    else:  # whole-task retry
                        r.incrby("stat:recompute", len(codes))
                        r.delete(f"sum:{wf}", f"contrib:{wf}", *[f"res:{wf}:{c}" for c in codes])
                        enqueue(r, mode, wf, codes)
                    continue
                r.srem("wf:active", wf); r.sadd("wf:done", wf); r.hset("wf:end", wf, time.time())
            elif r.llen(f"pending:{wf}"):
                # repaired results are in place when every pending result passes the check
                pend = r.lrange(f"pending:{wf}", 0, -1); ok = True
                for sc in pend:
                    res = r.hgetall(f"res:{wf}:{sc}")
                    truth = float(r.lindex(f"hist:{sc}", int(res["bver"]) - 1))
                    if abs(float(res["val"]) - round(truth, 2)) > 0.011: ok = False
                if ok: r.delete(f"pending:{wf}")
            elif mode == "baseline" and recovery == "whole_on_timeout":
                st = float(r.hget("wf:start", wf))
                if time.time() - st > WF_TIMEOUT:
                    r.incrby("stat:recompute", len(codes)); r.hset("wf:start", wf, time.time())
                    r.delete(f"sum:{wf}", f"contrib:{wf}", *[f"res:{wf}:{c}" for c in codes])
                    r.rpush("events", json.dumps({"ev": "whole_retry", "wf": wf, "t": time.time()}))
                    enqueue(r, mode, wf, codes)
        if r.scard("wf:done") == len(plan): r.set("all_done", time.time()); return
        time.sleep(0.05)
