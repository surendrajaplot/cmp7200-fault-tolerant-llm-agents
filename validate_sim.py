"""Check the simulation against the real system: run sim.py with the same timing settings as the real
system (realsys/common.py) on the same questions and seeds, and compare the main measurements."""
import json, random, statistics as st, sys, csv
import pandas as pd
sys.path.insert(0, "realsys")
from sim import simulate, load
from realsys.common import CFG

Q, T = load()
P = dict(llm_median=CFG["llm_median"], llm_sigma=CFG["llm_sigma"], hb=CFG["hb"], miss=CFG["miss"], orch_takeover=CFG["lease"],
         handover=0.02, slo=1e9)
real = pd.read_csv("results/real_e1_load.csv"); rows = []
for _, r in real.iterrows():
    qs = random.Random(int(r.seed)).sample(Q, int(r.N))
    s = simulate(qs, T, system=r.system, W=int(r.W), seed=int(r.seed), params=P)
    rows.append(dict(system=r.system, W=int(r.W), N=int(r.N), seed=int(r.seed), real_makespan=r.makespan, sim_makespan=s["makespan"],
                     real_lat=r.lat_mean, sim_lat=s["lat_mean"], real_thr=r.throughput, sim_thr=s["throughput"]))
d = pd.DataFrame(rows); d.to_csv("results/sim_vs_real.csv", index=False)
g = d.groupby(["system", "W", "N"])[["real_lat", "sim_lat", "real_thr", "sim_thr"]].mean()
g["lat_err_%"] = 100 * (g.sim_lat - g.real_lat) / g.real_lat
print(g.round(2).to_string())
print("mean absolute error, latency: %.1f%%" % g["lat_err_%"].abs().mean())
