"""Live demo for the supervisor: 4 agents, 20 questions, one agent killed after 4 seconds.

  python demo.py            (needs redis-server installed, retail.db built, and: pip install redis)

What you see, line by line:
  * each agent starting (a separate process, with its process id)
  * every finished step: which agent did it, for which question
  * every finished question, with ✓ if the answer matches the exact SQL answer
  * the kill, the heartbeat monitor noticing it, and the job being handed to another agent
"""
import json, os, random, signal, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common_r import GROUP, ORCH_GROUP, connect, now, event, streams, step_key
from run_redis import start_redis

W, N, KILL_AT = 4, 20, 4.0
T0 = time.time()
def say(msg): print(f"[{time.time() - T0:5.1f}s] {msg}", flush=True)

workdir = "/tmp/demo"; os.makedirs(workdir, exist_ok=True)
qpath = os.path.join(ROOT, "questions_v2.json"); qs = random.Random(7).sample(json.load(open(qpath)), N)
rp, r, port = start_redis(workdir); say(f"Redis started (message broker + blackboard) on port {port}")
for s in streams("balanced"): r.xgroup_create(s, GROUP, id="0", mkstream=True)
r.xgroup_create("done", ORCH_GROUP, id="0", mkstream=True)
py = sys.executable; names = [f"a{i+1}" for i in range(W)]; agents = {}
for i, n in enumerate(names):
    agents[n] = subprocess.Popen([py, os.path.join(HERE, "agent_r.py"), "--name", n, "--port", str(port), "--mode", "balanced",
                                  "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(i)],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
orchs = []
for o in ("o1", "o2"):
    orchs.append(subprocess.Popen([py, os.path.join(HERE, "orch_r.py"), "--name", o, "--port", str(port), "--mode", "balanced",
                                   "--questions", qpath], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)); time.sleep(0.4)
while r.scard("agents:alive") < W: time.sleep(0.05)
for n, p in agents.items(): say(f"Agent {n} running as its own process (pid {p.pid})")
say("Orchestrator o1 is the leader, o2 is the standby")

start = now()
for i, q in enumerate(qs):
    tid = step_key(q["id"], "plan", 0, 1)
    r.hset(f"q:{q['id']}", mapping={"arrive": start, "idx": i, "assigned": "", "state": "new"})
    r.hset(f"task:{tid}", mapping={"qid": q["id"], "kind": "plan", "part": 0, "attempt": 1, "ready_at": start, "prev_end": "", "redo": 0})
    r.xadd("tasks:new", {"tid": tid})
say(f"Sent {N} questions at once, e.g. \"{qs[0]['question']}\"")

last_done, last_ev, killed, shown = "0-0", "0-0", False, set()
while int(r.get("q_done") or 0) < N:
    if not killed and now() - start >= KILL_AT:
        os.kill(agents["a2"].pid, signal.SIGKILL); killed = True
        say("*** KILLED agent a2 with kill -9 (in the middle of its work) ***")
    evs = r.xrange("events", min=f"({last_ev}" if last_ev != "0-0" else "-")
    for mid, f in evs:
        last_ev = mid
        if f["ev"] == "detect": say(f"Monitor: no heartbeat from {f['who']} for 0.75 s -> declared dead")
        if f["ev"] == "requeue": say(f"Monitor: {f['who']}'s unfinished job {json.loads(f['info'])['tid']} put back in the queue")
        if f["ev"] == "late_result_dropped": say(f"Late duplicate result from {f['who']} dropped")
    msgs = r.xrange("done", min=f"({last_done}" if last_done != "0-0" else "-")
    for mid, f in msgs:
        last_done = mid; t = r.hgetall(f"task:{f['tid']}")
        extra = "  <- taken over from the dead agent" if int(t.get("redo", 0)) > 0 else ""
        say(f"  {t.get('finished_by')} finished {t['kind']:5s} step of {t['qid']}{extra}")
    for q in qs:
        h = r.hgetall(f"q:{q['id']}")
        if h.get("state") == "done" and q["id"] not in shown:
            shown.add(q["id"]); say(f"QUESTION {q['id']} answered {'✓ correct' if h.get('correct') == '1' else '✗ wrong'}  ({len(shown)}/{N})")
    time.sleep(0.1)

ok = sum(r.hget(f"q:{q['id']}", "correct") == "1" for q in qs)
say(f"DONE: {N}/{N} answered, {ok} correct, 0 lost - even though agent a2 was killed")
r.set("control:stop", 1)
for p in list(agents.values()) + orchs:
    try: p.wait(timeout=5)
    except Exception: p.kill()
rp.terminate()
