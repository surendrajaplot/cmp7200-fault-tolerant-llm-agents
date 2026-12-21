"""Figures for part 2 (performance, scaling, cost, priority queueing)."""
import json, pandas as pd, numpy as np, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
BLUE, ORANGE, AQUA, GREY, PURPLE, RED = "#2a78d6", "#eb6834", "#1baf7a", "#6b6b6b", "#7a5af8", "#c0392b"
INK, MUTED, GRID = "#1d1d1f", "#6b6b6b", "#e6e6e3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8, "axes.axisbelow": True, "legend.frameon": False})
d = pd.read_csv("results/part2.csv")
def line(ax, g, col, lab, ls="-"):
    ax.plot(g.index, g.values, color=col, lw=2, ls=ls, marker="o", ms=5.5, mec="white", mew=1.3, label=lab)

# P1: SQLite vs Redis
e = d[d.exp == "E11"].groupby(["setup", "N"]).lat_mean.mean()
fig, ax = plt.subplots(figsize=(6.4, 3.3))
line(ax, e["SQLite queue, 8 agents"], GREY, "SQLite queue (v1)", "--"); line(ax, e["Redis, 8 agents"], BLUE, "Redis Streams (v2)")
ax.set_xlabel("Questions sent at once (8 agents)"); ax.set_ylabel("Average wait per question (s)"); ax.set_xticks([10, 100, 500, 1000])
ax.legend(loc="upper left", fontsize=9); fig.tight_layout(); fig.savefig("figs/p1_sqlite_redis.png", dpi=200); plt.close(fig)

# P2: average wait vs N for pools and autoscaling (bursts)
b = d[d.exp.isin(["E11", "E12", "E13a"])]; b = b[b.setup != "SQLite queue, 8 agents"].groupby(["setup", "N"]).lat_mean.mean()
fig, ax = plt.subplots(figsize=(6.4, 3.5))
for s, c, ls in (("Redis, 4 agents", GREY, "--"), ("Redis, 8 agents", BLUE, "-"), ("Redis, 15 agents", AQUA, "-"),
                 ("Redis, 20 agents", PURPLE, "-"), ("Autoscale 4-20, step rule", ORANGE, ":"), ("Autoscale 4-20, queueing rule", RED, "--")):
    if s in b.index.get_level_values(0): line(ax, b[s], c, s.replace("Redis, ", "Fixed "), ls)
ax.set_xlabel("Questions sent at once"); ax.set_ylabel("Average wait per question (s)"); ax.set_xticks([10, 100, 500, 1000])
ax.legend(loc="upper left", fontsize=8.5); fig.tight_layout(); fig.savefig("figs/p2_pools_bursts.png", dpi=200); plt.close(fig)

# P3: call-centre timeline (arrival rate, agents awake for both rules)
logs = [json.loads(x) for x in open("results/part2_logs.jsonl")]
cc = {l["setup"]: l for l in logs if l["exp"] == "E13b"}
if cc:
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(6.4, 3.9), sharex=True)
    arr = [t for t, _ in cc["Fixed 20 agents"]["lat_list"]]
    a1.hist(arr, bins=np.arange(0, 112, 2), color=GREY, alpha=.85); a1.set_ylabel("Questions\nper 2 s"); a1.set_title("Incoming calls (questions)", fontsize=9.5, color=MUTED, loc="left")
    for s, c in (("Autoscale 4-20, step rule", ORANGE), ("Autoscale 4-20, queueing rule", RED)):
        lg = cc[s]["scale_log"]; a2.step([x[0] for x in lg], [x[2] for x in lg], where="post", color=c, lw=2, label=s.replace("Autoscale 4-20, ", ""))
    a2.set_ylabel("Agents awake"); a2.set_ylim(0, 21); a2.set_xlabel("Time (s)"); a2.legend(loc="upper right", fontsize=8.5)
    a2.set_title("Agents woken by the scaler (pool of 20, 4 always on)", fontsize=9.5, color=MUTED, loc="left")
    fig.tight_layout(); fig.savefig("figs/p3_callcentre_timeline.png", dpi=200); plt.close(fig)

    # P4: call-centre cost vs slowest-5% wait
    c = d[d.exp == "E13b"].set_index("setup")
    fig, ax = plt.subplots(figsize=(6.4, 3.3))
    for s, r in c.iterrows():
        col = RED if "queueing" in s else ORANGE if "step" in s else GREY
        ax.scatter(r.awake_agent_s, r.lat_p95, s=60, color=col, edgecolor="white", linewidth=1.5, zorder=3)
        ax.annotate(s.replace("Autoscale 4-20, ", "Auto: "), (r.awake_agent_s, r.lat_p95), xytext=(7, 3), textcoords="offset points", fontsize=8.5, color=INK)
    ax.set_xlabel("Compute cost: agent-seconds awake"); ax.set_ylabel("Slowest 5% wait (s)"); ax.set_yscale("log")
    import matplotlib.ticker as mt; ax.set_yticks([2, 5, 10, 20, 50, 100]); ax.yaxis.set_major_formatter(mt.ScalarFormatter()); ax.yaxis.set_minor_formatter(mt.NullFormatter())
    ax.set_xlim(0, c.awake_agent_s.max() * 1.35); fig.tight_layout(); fig.savefig("figs/p4_callcentre_cost.png", dpi=200); plt.close(fig)

# P5: priority queueing (steady load), mean wait per class
try:
    p = pd.read_csv("results/e15_priority.csv")
    for scen, fname in (("steady 90% load", "p5_priority_steady"), ("burst of 500", "p6_priority_burst")):
        g = p[(p.scenario == scen) & (p.cls != "all")].groupby(["discipline", "cls"])["mean"].mean().unstack()
        order = ["FIFO", "LIFO", "Strict priority", "FIFO + priority"]; cls = ["emergency", "standard", "low"]; cols = [RED, BLUE, GREY]
        fig, ax = plt.subplots(figsize=(6.4, 3.3))
        for i, (cl, co) in enumerate(zip(cls, cols)):
            xs = [j + (i - 1) * .26 for j in range(4)]; vals = [g.loc[o, cl] for o in order]
            ax.bar(xs, vals, width=.25, color=co, label=cl.capitalize())
            for x, v in zip(xs, vals): ax.text(x, v * 1.02, f"{v:.0f}" if v >= 10 else f"{v:.1f}", ha="center", fontsize=7.5, color=INK)
        ax.set_xticks(range(4), order); ax.set_ylabel("Average wait (s)"); ax.legend(loc="lower center", bbox_to_anchor=(.5, 1.0), ncol=3, fontsize=8.5)
        fig.tight_layout(); fig.savefig(f"figs/{fname}.png", dpi=200); plt.close(fig)
except FileNotFoundError:
    pass
print("ok")
