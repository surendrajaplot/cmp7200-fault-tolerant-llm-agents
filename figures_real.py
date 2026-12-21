"""Figures from the REAL multi-process system (results/real_*.csv)."""
import pandas as pd, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
C = {"balanced": "#2a78d6", "static": "#eb6834", "single": "#1baf7a"}
LBL = {"balanced": "Team, shared queue (proposed)", "static": "Team, fixed split", "single": "Single agent"}
INK, MUTED, GRID = "#1d1d1f", "#6b6b6b", "#e6e6e3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8, "axes.axisbelow": True, "legend.frameon": False})
e1 = pd.read_csv("results/real_e1_load.csv"); e2 = pd.read_csv("results/real_e2_failures.csv")
NS = sorted(e1.N.unique())

def line_fig(col, ylab, fname, scale=1, W=4, ylim=None, legloc="upper left"):
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    for s in ("single", "static", "balanced"):
        d = e1[(e1.system == s) & ((e1.W == W) | (s == "single"))].groupby("N")[col].mean() * scale
        x = [NS.index(n) for n in d.index]
        ax.plot(x, d.values, color=C[s], lw=2, marker="o", ms=6, mec="white", mew=1.5, label=LBL[s])
        if s == "balanced": ax.annotate(f"{d.values[-1]:.0f}", (x[-1], d.values[-1]), xytext=(6, 0), textcoords="offset points", va="center", fontsize=9, color=INK)
    ax.set_xticks(range(len(NS)), [str(n) for n in NS]); ax.set_xlabel("Questions sent at the same time"); ax.set_ylabel(ylab)
    if ylim: ax.set_ylim(*ylim)
    ax.set_xlim(-.2, len(NS) - .6); ax.legend(loc=legloc, fontsize=9)
    fig.tight_layout(); fig.savefig(f"figs/{fname}.png", dpi=200); plt.close(fig)

line_fig("lat_mean", "Mean response time (seconds)", "r1_latency")
line_fig("accuracy", "Correct answers (%)", "r3_accuracy", 100, ylim=(70, 101), legloc="lower left")

fig, ax = plt.subplots(figsize=(6.4, 3.4)); d = e1[e1.N == 100]
sg = d[d.system == "single"].throughput.mean()
for i, s in enumerate(("static", "balanced")):
    v = d[d.system == s].groupby("W").throughput.mean(); xs = [j + (i - .5) * .36 for j in range(len(v))]
    ax.bar(xs, v.values, width=.34, color=C[s], label=LBL[s])
    for x, y in zip(xs, v.values): ax.text(x, y + 3, f"{y:.0f}", ha="center", fontsize=9, color=INK)
ax.axhline(sg, color=C["single"], lw=2, ls="--"); ax.text(-.55, sg + 4, f"Single agent: {sg:.0f}", ha="left", fontsize=9, color=INK)
ax.set_xticks(range(3), ["2 agents", "4 agents", "8 agents"]); ax.set_ylabel("Questions answered per minute")
ax.set_title("100 questions at once", fontsize=10, color=MUTED, loc="left"); ax.legend(loc="upper left", fontsize=9)
fig.tight_layout(); fig.savefig("figs/r2_throughput.png", dpi=200); plt.close(fig)

order = ["none", "crash early", "crash mid-run", "slow agent (4x)", "orchestrator crash"]
names = ["No failure", "Agent killed at 3 s", "Agent killed mid-run", "One agent 4x slower", "Orchestrator killed"]
for col, lab, fname, sc in (("accuracy", "Correct answers (%)", "r4a_fail_acc", 100), ("makespan", "Time to finish all 100 (seconds)", "r4b_fail_time", 1)):
    fig, ax = plt.subplots(figsize=(6.4, 3.4)); g = e2.groupby(["scenario", "system"])[col].mean() * sc
    for i, s in enumerate(("static", "balanced")):
        ys = [j + (i - .5) * .36 for j in range(5)]; vals = [g.get((o, s), float("nan")) for o in order]
        ax.barh(ys, vals, height=.34, color=C[s], label=LBL[s])
        for y, v in zip(ys, vals):
            ax.text((v if v == v else 0) + (1 if sc == 100 else 2), y, "n/a" if v != v else f"{v:.0f}", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(range(5), names); ax.invert_yaxis(); ax.set_xlabel(lab); ax.grid(axis="y", visible=False)
    ax.legend(loc="lower center", bbox_to_anchor=(.4, 1.0), ncol=2, fontsize=8.5)
    if sc == 100: ax.set_xlim(0, 110)
    fig.tight_layout(); fig.savefig(f"figs/{fname}.png", dpi=200); plt.close(fig)

try:
    v = pd.read_csv("results/sim_vs_real.csv"); g = v.groupby(["system", "W", "N"])[["real_lat", "sim_lat"]].mean().reset_index()
    fig, ax = plt.subplots(figsize=(6.4, 3.4)); mx = max(g.real_lat.max(), g.sim_lat.max()) * 1.05
    ax.plot([0, mx], [0, mx], color=MUTED, lw=1, ls="--")
    for s in ("single", "static", "balanced"):
        d = g[g.system == s]; ax.scatter(d.real_lat, d.sim_lat, s=40, color=C[s], edgecolor="white", linewidth=1.5, label=LBL[s], zorder=3)
    ax.set_xlabel("Real system: mean response time (s)"); ax.set_ylabel("Simulation (s)"); ax.set_xlim(0, mx); ax.set_ylim(0, mx)
    ax.text(mx * .62, mx * .55, "perfect agreement", color=MUTED, fontsize=8.5, rotation=0)
    ax.legend(loc="upper left", fontsize=9); fig.tight_layout(); fig.savefig("figs/r5_sim_vs_real.png", dpi=200); plt.close(fig)
except FileNotFoundError:
    pass
print("ok")
