"""Supervisor for the blackboard version (two copies: leader + standby, with a lease).

It is NOT in the work path - specialists hand jobs to each other directly. The supervisor only:
  1. watches heartbeats: a dead specialist's unacknowledged jobs (its PEL entries) go back into its role's
     mailbox for another specialist of the same role;
  2. scales each role on its own: desired = ceil(depth / target), between that role's min and max;
     sleeping specialists are woken over pub/sub at once, one is put to sleep at most every --cooldown s.

  python supervisor.py --name s1 --port 6400 --limits planner:1:2,worker:0:5,checker:0:2 [--target 2]
"""
import argparse, math, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "redisys"))
from common_r import CFG, connect, now, event

ap = argparse.ArgumentParser()
ap.add_argument("--name"); ap.add_argument("--port", type=int); ap.add_argument("--limits", default="")
ap.add_argument("--target", type=float, default=2.0); ap.add_argument("--cooldown", type=float, default=2.0)
ap.add_argument("--scale", type=int, default=1)
a = ap.parse_args()
r = connect(a.port); GROUP = "role"
LIM = {x.split(":")[0]: (int(x.split(":")[1]), int(x.split(":")[2])) for x in a.limits.split(",") if x}
RENEW = r.register_script("if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end")
last_down = {}

def is_leader():
    ms = int(CFG["lease"] * 1000)
    if RENEW(keys=["leader"], args=[a.name, ms]): return True
    if r.set("leader", a.name, nx=True, px=ms):
        prev = r.getset("leader:last", a.name)
        if prev and prev != a.name: event(r, "takeover", a.name, {"from": prev})
        return True
    return False

def monitor():
    roles = r.hgetall("agents:role")
    for ag in r.smembers("agents:alive"):
        if r.exists(f"hb:{ag}"): continue
        r.srem("agents:alive", ag); r.srem("agents:awake", ag); event(r, "detect", ag)
        stream = f"role:{roles[ag]}"
        for p in r.xpending_range(stream, GROUP, "-", "+", 1000, consumername=ag):
            msg = r.xrange(stream, p["message_id"], p["message_id"])
            if msg and not r.exists(f"finished:{msg[0][1]['job']}"):
                r.hset(f"job:{msg[0][1]['job']}", "requeued_at", now())
                r.xadd(stream, {"job": msg[0][1]["job"]}); event(r, "requeue", ag, {"job": msg[0][1]["job"]})
            r.xack(stream, GROUP, p["message_id"])

def depth(role):
    for g in r.xinfo_groups(f"role:{role}"):
        if g["name"] == GROUP: return (g.get("lag") or 0) + g["pending"]
    return 0

def scale():
    roles = r.hgetall("agents:role"); alive = r.smembers("agents:alive"); awake_set = r.smembers("agents:awake")
    for role, (lo, hi) in LIM.items():
        mine = sorted(n for n, x in roles.items() if x == role and n in alive)
        awake = [n for n in mine if n in awake_set]; asleep = [n for n in mine if n not in awake_set]
        d = depth(role); want = max(lo, min(hi, math.ceil(d / a.target)))
        if want > len(awake):
            for n in asleep[: want - len(awake)]: r.publish(f"ctl:{n}", "wake")
        elif want < len(awake) and now() - last_down.get(role, 0) >= a.cooldown:
            r.publish(f"ctl:{awake[-1]}", "sleep"); last_down[role] = now()
        r.xadd(f"scale:{role}", {"t": now(), "depth": d, "awake": len(awake)})

leader, last = False, 0
while not r.exists("control:stop"):
    if now() - last > CFG["lease"] / 3: leader = is_leader(); last = now()
    if not leader: time.sleep(CFG["hb"] / 2); continue
    monitor()
    if a.scale: scale()
    time.sleep(0.25)
