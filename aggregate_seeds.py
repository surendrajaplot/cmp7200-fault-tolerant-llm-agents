"""Combine seed 1 (original runs) with seeds 2-3 (repeats.csv) -> results/summary_3seeds.csv and results/nums.json.
Each value is reported as mean and standard deviation over the seeds available."""
import csv, json, math, os, statistics as st
import pandas as pd
from scipy import stats
R = "results"
rows = []
p2 = pd.read_csv(f"{R}/part2.csv")
for _, r in p2[p2.exp.isin(["E11", "E12", "E13b", "E14"])].iterrows():
    rows.append(dict(exp=r.exp, setup=r.setup, N=int(r.N), seed=int(r.seed), lat_mean=r.lat_mean, lat_p95=r.lat_p95, throughput=r.throughput,
                     accuracy=r.accuracy, lost=r.lost, awake_agent_s=r.awake_agent_s, awake_mean=r.awake_mean, agent_mem_mb=None, wasted_calls=None,
                     detect_time=None, emergency_mean=None, standard_mean=None, low_mean=None, low_max=None))
e16 = pd.read_csv(f"{R}/e16_async.csv")
for _, r in e16.iterrows():
    rows.append(dict(exp="E16", setup=r.setup, N=int(r.N), seed=1, lat_mean=r.lat_mean, lat_p95=r.lat_p95, throughput=r.throughput, accuracy=r.accuracy,
                     lost=r.get("lost"), awake_agent_s=None, awake_mean=None, agent_mem_mb=r.agent_mem_mb, wasted_calls=r.get("wasted_calls"),
                     detect_time=r.get("detect_time"), emergency_mean=None, standard_mean=None, low_mean=None, low_max=None))
for r in csv.DictReader(open(f"{R}/e17_final_v4.csv")):
    f = lambda k: float(r[k]) if r.get(k) not in (None, "", "nan", "None") else None
    rows.append(dict(exp="E17", setup=r["setup"], N=int(r["N"]), seed=1, lat_mean=f("lat_mean"), lat_p95=f("lat_p95"), throughput=None, accuracy=f("accuracy"),
                     lost=f("lost"), awake_agent_s=f("awake_agent_s"), awake_mean=f("awake_mean"), agent_mem_mb=None, wasted_calls=f("wasted_calls"),
                     detect_time=f("detect_time"), emergency_mean=f("emergency_mean"), standard_mean=f("standard_mean"), low_mean=f("low_mean"), low_max=f("low_max")))
if os.path.exists(f"{R}/repeats.csv"):
    for r in csv.DictReader(open(f"{R}/repeats.csv")):
        f = lambda k: float(r[k]) if r.get(k) not in (None, "", "nan", "None") else None
        rows.append(dict(exp=r["exp"], setup=r["setup"], N=int(r["N"]), seed=int(r["seed"]), lat_mean=f("lat_mean"), lat_p95=f("lat_p95"), throughput=f("throughput"),
                         accuracy=f("accuracy"), lost=f("lost"), awake_agent_s=f("awake_agent_s"), awake_mean=f("awake_mean"), agent_mem_mb=f("agent_mem_mb"),
                         wasted_calls=f("wasted_calls"), detect_time=f("detect_time"), emergency_mean=f("emergency_mean"), standard_mean=f("standard_mean"),
                         low_mean=f("low_mean"), low_max=f("low_max")))
df = pd.DataFrame(rows)
metrics = ["lat_mean", "lat_p95", "throughput", "accuracy", "lost", "awake_agent_s", "awake_mean", "agent_mem_mb", "wasted_calls", "detect_time",
           "emergency_mean", "standard_mean", "low_mean", "low_max"]
out = []
for (e, s, n), g in df.groupby(["exp", "setup", "N"]):
    d = dict(exp=e, setup=s, N=n, seeds=len(g))
    for m in metrics:
        v = [x for x in g[m] if x is not None and not (isinstance(x, float) and math.isnan(x))]
        d[m] = st.mean(v) if v else None; d[m + "_sd"] = st.stdev(v) if len(v) > 1 else None
    out.append(d)
summ = pd.DataFrame(out); summ.to_csv(f"{R}/summary_3seeds.csv", index=False)
# Welch t-tests SQLite vs Redis (E11) per N
tt = {}
for n in sorted(df[df.exp == "E11"].N.unique()):
    a = df[(df.exp == "E11") & (df.N == n) & df.setup.str.startswith("SQLite")].lat_mean
    b = df[(df.exp == "E11") & (df.N == n) & df.setup.str.startswith("Redis")].lat_mean
    tt[int(n)] = dict(n_a=len(a), n_b=len(b), p=(float(stats.ttest_ind(a, b, equal_var=False).pvalue) if len(a) > 1 and len(b) > 1 else None))
json.dump(dict(ttests=tt), open(f"{R}/nums.json", "w"), indent=1)
pd.set_option("display.width", 250); pd.set_option("display.max_columns", 20); pd.set_option("display.max_rows", 100)
print(summ[["exp", "setup", "N", "seeds", "lat_mean", "lat_mean_sd", "lat_p95", "awake_agent_s", "awake_agent_s_sd", "throughput", "agent_mem_mb", "wasted_calls", "emergency_mean", "low_max"]].round(2).to_string())
print(tt)
