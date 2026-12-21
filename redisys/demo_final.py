"""Live demo of the FINAL architecture (v4), about 45 seconds.

  python redisys/demo_final.py        (needs redis-server installed and retail.db built)

What happens, and what you see:
  0 s   quiet: 1 question per second; only 4 of the 20 agents are awake (16 asleep, costing nothing)
  6 s   a burst of 100 questions (10% emergency, 60% standard, 30% low): the autoscaler sees the queue
        and wakes agents over Redis Pub/Sub (4 -> 20); emergencies jump the queue (FIFO + priority)
  12 s  one async host (5 agents) is killed: heartbeats stop, the monitor puts its steps back, nothing is lost
  end   queue empty: agents go back to sleep (20 -> 4); summary of waits per priority class and cost
"""
import json, os, random, signal, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
from common_r import GROUP, ORCH_GROUP, PRI_STREAMS, now, pri_stream, step_key
from run_redis_next import start_redis

HOSTS, SLOTS, MIN_AWAKE, BURST, KILL_AT = 4, 5, 4, 100, 12.0
T0 = time.time()
def say(msg): print(f"[{time.time() - T0:5.1f}s] {msg}", flush=True)
def line(): print("-" * 78, flush=True)

workdir = "/tmp/demo_final"; os.makedirs(workdir, exist_ok=True)
qpath = os.path.join(ROOT, "questions_big.json"); allq = json.load(open(qpath))
rng = random.Random(3); qs = rng.sample(allq, 6 + BURST)
cls = {q["id"]: ("emergency" if x < .10 else "standard" if x < .70 else "low") for q, x in ((q, rng.random()) for q in qs)}
arrive_at = [float(i) for i in range(6)] + [6.0] * BURST

line(); print("FINAL ARCHITECTURE DEMO: Redis + async agent hosts + autoscaler + FIFO-priority + crash recovery"); line()
rp, r, port = start_redis(workdir); say(f"Redis started on port {port} (task queue, blackboard, heartbeats, Pub/Sub)")
for s in ["tasks:new", "tasks:next"] + PRI_STREAMS: r.xgroup_create(s, GROUP, id="0", mkstream=True)
r.xgroup_create("done", ORCH_GROUP, id="0", mkstream=True)
py = sys.executable; names = [f"p{j+1}s{i}" for j in range(HOSTS) for i in range(SLOTS)]
hosts = {}
for j in range(HOSTS):
    awake = max(0, min(SLOTS, MIN_AWAKE - j * SLOTS))
    hosts[j] = subprocess.Popen([py, os.path.join(HERE, "agent_async.py"), "--name", f"p{j+1}", "--slots", str(SLOTS), "--port", str(port),
                                 "--questions", qpath, "--db", os.path.join(ROOT, "retail.db"), "--seed", str(j), "--awake", str(awake),
                                 "--priority", "1"], stdout=subprocess.DEVNULL, stderr=open(os.path.join(workdir, f"p{j+1}.err"), "w"))
for o in ("o1", "o2"):
    subprocess.Popen([py, os.path.join(HERE, "orch_r.py"), "--name", o, "--port", str(port), "--mode", "balanced", "--questions", qpath,
                      "--priority", "1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); time.sleep(0.4)
while r.scard("agents:alive") < len(names): time.sleep(0.05)
for j, p in hosts.items(): say(f"Async host p{j+1}: one process (pid {p.pid}) running {SLOTS} agents p{j+1}s0..p{j+1}s{SLOTS-1}")
say("Orchestrator o1 is the leader, o2 is the standby")
subprocess.Popen([py, os.path.join(HERE, "scaler_r.py"), "--port", str(port), "--agents", ",".join(names), "--min", str(MIN_AWAKE),
                  "--max", str(len(names)), "--cooldown", "0.5", "--policy", "step"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
say(f"Autoscaler running (step rule): {r.scard('agents:awake')} of {len(names)} agents awake, the rest asleep"); line()

start = now(); admitted = 0; killed = False; seen_ev = "0-0"; last_awake = r.scard("agents:awake")
answered = set(); waits = {"emergency": [], "standard": [], "low": []}; burst_said = False; requeued = 0
awake_s, last_t = 0.0, now()
while True:
    el = now() - start
    while admitted < len(qs) and el >= arrive_at[admitted]:
        q = qs[admitted]; tid = step_key(q["id"], "plan", 0, 1); p = r.pipeline()
        p.hset(f"q:{q['id']}", mapping={"arrive": start + arrive_at[admitted], "idx": admitted, "assigned": "", "state": "new", "cls": cls[q["id"]]})
        p.hset(f"task:{tid}", mapping={"qid": q["id"], "kind": "plan", "part": 0, "attempt": 1, "ready_at": now(), "prev_end": "", "redo": 0})
        p.xadd(pri_stream(cls[q["id"]]), {"tid": tid, "t": start + arrive_at[admitted]}); p.execute(); admitted += 1
        if admitted <= 6: say(f"Question {admitted} arrives ({cls[q['id']]})")
        elif not burst_said:
            n_e = sum(cls[x["id"]] == "emergency" for x in qs[6:]); burst_said = True
            say(f"BURST: {BURST} questions arrive at once ({n_e} emergency) -> the queue grows")
    if not killed and el >= KILL_AT:
        os.kill(hosts[1].pid, signal.SIGKILL); killed = True; kill_t = now(); line()
        say(f"KILL: async host p2 (pid {hosts[1].pid}) killed -> its 5 agents stop mid-work"); line()
    evs = r.xrange("events", "(" + seen_ev, "+") if seen_ev != "0-0" else r.xrange("events")
    for mid, f in evs:
        seen_ev = mid
        if f["ev"] == "detect" and f["who"].startswith("p2s0"): say(f"Monitor: p2's heartbeats stopped -> detected {now() - kill_t:.2f} s after the kill")
        if f["ev"] == "requeue": requeued += 1
    aw = r.scard("agents:awake"); t = now(); awake_s += last_awake * (t - last_t); last_t = t
    if aw != last_awake:
        if aw < last_awake - 1 and killed: say(f"Monitor: host p2's dead agents removed from the pool -> agents awake {last_awake} -> {aw}")
        else: say(f"Autoscaler: queue {'grew' if aw > last_awake else 'shrank'} -> agents awake {last_awake} -> {aw}")
        last_awake = aw
    for q in qs[:admitted]:
        if q["id"] in answered: continue
        h = r.hgetall(f"q:{q['id']}")
        if h.get("finish"):
            answered.add(q["id"]); w = float(h["finish"]) - float(h["arrive"]); waits[h["cls"]].append(w)
            if h["cls"] == "emergency": say(f"  EMERGENCY answered in {w:4.1f} s  {'correct' if h.get('correct') == '1' else 'wrong'}  ({len(answered)}/{len(qs)} done)")
            elif len(answered) % 20 == 0: say(f"  progress: {len(answered)}/{len(qs)} answered")
    if requeued and killed and not getattr(sys, "_rq", False) and now() - kill_t > 1.5:
        sys._rq = True; say(f"Monitor: {requeued} unfinished steps of p2 put back in the queue for other agents")
    if len(answered) == len(qs) and aw <= MIN_AWAKE: break
    if el > 120: break
    time.sleep(0.1)
line(); total_t = now() - start
say(f"DONE: {len(answered)}/{len(qs)} answered, {len(qs) - len(answered)} lost, even though host p2 was killed")
print("   Average wait by priority (the burst made a queue; emergencies jumped it):")
for c in ("emergency", "standard", "low"):
    v = waits[c]; print(f"     {c:9s}  {len(v):3d} questions   average {sum(v)/len(v):5.1f} s   worst {max(v):5.1f} s") if v else None
print(f"   Cost: {awake_s:.0f} agent-seconds awake, vs {len(names) * total_t:.0f} if all 20 agents were always on "
      f"({100 * (1 - awake_s / (len(names) * total_t)):.0f}% less)")
correct = sum(r.hget(f"q:{q['id']}", "correct") == "1" for q in qs); print(f"   Accuracy: {correct}/{len(qs)} correct ({100 * correct / len(qs):.0f}%)")
r.set("control:stop", 1); time.sleep(0.5)
for p in hosts.values():
    if p.poll() is None: p.terminate()
rp.terminate(); line()
