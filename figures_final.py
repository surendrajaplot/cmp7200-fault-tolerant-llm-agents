"""Figures from the 3-seed summary (results/summary_3seeds.csv): mean with ±1 standard deviation error bars.
  s1_final_priority_real.png : FIFO vs FIFO + priority in the REAL system, burst of 500 (E17)
  q1_async_wait.png          : average wait for 1,000 questions by host configuration (E16)"""
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
import pandas as pd, csv
s = pd.read_csv("results/summary_3seeds.csv")
def get(exp, setup, N, m):
    r = s[(s.exp == exp) & (s.setup == setup) & (s.N == N)].iloc[0]; sd = r.get(m + "_sd"); return r[m], (0 if pd.isna(sd) else sd)
# per-class values for E17 come from the per-run files (class means per seed)
runs = {}
for r in csv.DictReader(open("results/e17_final_v4.csv")): runs.setdefault(r["setup"], []).append(r)
for r in csv.DictReader(open("results/repeats.csv")):
    if r["exp"] == "E17": runs.setdefault(r["setup"], []).append(r)
import statistics as stt
sets = [("async 2x10, FIFO", "FIFO"), ("async 2x10, FIFO + priority", "FIFO + priority"), ("async 2x10, FIFO + priority, host killed at 4 s", "FIFO + priority,\none host killed")]
cls = [("emergency", "Emergency", "#c0392b"), ("standard", "Standard", "#2b7bd6"), ("low", "Low", "#6b6b6b")]
fig, ax = plt.subplots(figsize=(12.8, 6.6), dpi=100); w = 0.26
for i, (c, lab, col) in enumerate(cls):
    xs = [k + (i - 1) * w for k in range(len(sets))]
    vals = [[float(r[f"{c}_mean"]) for r in runs[sname]] for sname, _ in sets]
    ys = [stt.mean(v) for v in vals]; es = [stt.stdev(v) if len(v) > 1 else 0 for v in vals]
    ax.bar(xs, ys, w * 0.92, color=col, label=lab, yerr=es, capsize=4, error_kw=dict(ecolor="#333", lw=1))
    for x, y, e in zip(xs, ys, es): ax.text(x, y + e + 1, f"{y:.1f}", ha="center", va="bottom", fontsize=10, color="#222")
ax.set_xticks(range(len(sets))); ax.set_xticklabels([l for _, l in sets], fontsize=12)
ax.set_ylabel("Average wait (s), burst of 500 questions", fontsize=12)
ax.spines[["top", "right"]].set_visible(False); ax.grid(axis="y", color="#e5e5e5"); ax.set_axisbelow(True)
ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.08), fontsize=11)
ax.text(0.99, -0.13, "Mean of 3 seeds; error bars ±1 standard deviation", transform=ax.transAxes, ha="right", fontsize=9, color="#555")
plt.tight_layout(); plt.savefig("figs/s1_final_priority_real.png"); plt.close()
# E16
conf = [("20 separate processes", "20 agents\n20 processes"), ("Async 2x10", "20 agents\n2 processes"), ("Async 4x25", "100 agents\n4 processes"),
        ("Async 4x50", "200 agents\n4 processes"), ("Async 8x50", "400 agents\n8 processes*")]
fig, ax = plt.subplots(figsize=(12.8, 6.6), dpi=100)
ys, es = zip(*[get("E16", c, 1000, "lat_mean") for c, _ in conf])
cols = ["#6b6b6b", "#2b7bd6", "#2b7bd6", "#2b7bd6", "#2b7bd6"]
ax.bar(range(len(conf)), ys, 0.62, color=cols, yerr=es, capsize=5, error_kw=dict(ecolor="#333", lw=1))
for k, (y, e) in enumerate(zip(ys, es)): ax.text(k, y + e + 1, f"{y:.1f} s", ha="center", va="bottom", fontsize=11)
ax.set_xticks(range(len(conf))); ax.set_xticklabels([l for _, l in conf], fontsize=11.5)
ax.set_ylabel("Average wait (s), 1,000 questions at once", fontsize=12)
ax.spines[["top", "right"]].set_visible(False); ax.grid(axis="y", color="#e5e5e5"); ax.set_axisbelow(True)
ax.text(0.99, -0.16, "Mean of 3 seeds, error bars ±1 sd; *400 agents: single run (CPU-limited)", transform=ax.transAxes, ha="right", fontsize=9, color="#555")
plt.tight_layout(); plt.savefig("figs/q1_async_wait.png"); plt.close(); print("ok")
