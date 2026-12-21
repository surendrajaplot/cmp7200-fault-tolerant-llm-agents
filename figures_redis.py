"""Figures for the Redis work (17 November): broker comparison, duplicate calls, autoscaling."""
import json, pandas as pd, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
BLUE, ORANGE, AQUA, GREY = "#2a78d6", "#eb6834", "#1baf7a", "#6b6b6b"
INK, MUTED, GRID = "#1d1d1f", "#6b6b6b", "#e6e6e3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8, "axes.axisbelow": True, "legend.frameon": False})

def bars(ax, groups, series, colors, labels, fmt="{:.0f}", dy=2):
    n = len(series)
    for i, (vals, c, lab) in enumerate(zip(series, colors, labels)):
        xs = [j + (i - (n - 1) / 2) * .36 for j in range(len(groups))]
        ax.bar(xs, vals, width=.34, color=c, label=lab)
        for x, v in zip(xs, vals): ax.text(x, v + dy, fmt.format(v), ha="center", fontsize=9, color=INK)
    ax.set_xticks(range(len(groups)), groups)

# 1 broker comparison (throughput, 100 questions)
sq = pd.read_csv("results/real_e1_load.csv"); rd = pd.read_csv("results/redis_e4_broker.csv")
sq = sq[(sq.system == "balanced") & (sq.N == 100)].groupby("W").throughput.mean(); rdn = rd[rd.scenario == "none"].groupby("W").throughput.mean()
fig, ax = plt.subplots(figsize=(6.4, 3.3))
bars(ax, ["4 agents", "8 agents"], [[sq[4], sq[8]], [rdn[4], rdn[8]]], [GREY, BLUE], ["SQLite queue (home-made)", "Redis Streams (message broker)"], dy=4)
ax.set_ylabel("Questions answered per minute"); ax.legend(loc="upper left", fontsize=9); ax.set_ylim(0, 300)
fig.tight_layout(); fig.savefig("figs/x1_broker.png", dpi=200); plt.close(fig)

# 2 duplicate calls, crash after call
d = pd.read_csv("results/redis_e5_duplicates.csv"); c = d[d.scenario == "crash after call"].groupby(["param", "dedupe"]).duplicate_calls.mean()
fig, ax = plt.subplots(figsize=(6.4, 3.3))
bars(ax, ["2% of calls crash", "5% of calls crash"], [[c[(0.02, 0)], c[(0.05, 0)]], [c[(0.02, 1)], c[(0.05, 1)]]],
     [ORANGE, BLUE], ["Safeguard off", "Safeguard on"], fmt="{:.1f}", dy=.4)
ax.set_ylabel("Duplicate (paid) LLM calls per 100 questions"); ax.legend(loc="upper left", fontsize=9); ax.set_ylim(0, 30)
fig.tight_layout(); fig.savefig("figs/x2_duplicates.png", dpi=200); plt.close(fig)

# 3 autoscaling timeline: two panels, one measure each (no dual axis)
try:
    lg = json.load(open("results/redis_e6_scale_log.json")); s = lg["scale_log"]
    t = [x[0] for x in s]; depth = [x[1] for x in s]; awake = [x[2] for x in s]
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(6.4, 3.8), sharex=True, gridspec_kw={"height_ratios": [1, 1]})
    a1.plot(t, depth, color=GREY, lw=2); a1.set_ylabel("Steps waiting"); a1.set_title("Queue depth", fontsize=9.5, color=MUTED, loc="left")
    a2.step(t, awake, where="post", color=BLUE, lw=2); a2.set_ylabel("Agents awake"); a2.set_ylim(0, 8.8); a2.set_yticks([0, 2, 4, 6, 8])
    a2.set_title("Agents the scaler keeps awake (1 to 8)", fontsize=9.5, color=MUTED, loc="left"); a2.set_xlabel("Time (seconds)")
    for x in (10, 40): a1.annotate("spike", (x, max(depth) * .92), color=INK, fontsize=8.5)
    fig.tight_layout(); fig.savefig("figs/x3_scale_timeline.png", dpi=200); plt.close(fig)

    # 4 cost vs speed
    e = pd.read_csv("results/redis_e6_autoscale.csv").groupby("setup")[["awake_agent_s", "lat_mean", "lat_p95"]].mean()
    fig, ax = plt.subplots(figsize=(6.4, 3.3))
    for name, row in e.iterrows():
        col = BLUE if "auto" in name else GREY
        ax.scatter(row.awake_agent_s, row.lat_p95, s=60, color=col, edgecolor="white", linewidth=1.5, zorder=3)
        ax.annotate(name, (row.awake_agent_s, row.lat_p95), xytext=(7, 4), textcoords="offset points", fontsize=9, color=INK)
    ax.set_xlabel("Compute cost: agent-seconds awake (lower is cheaper)"); ax.set_ylabel("95th-percentile wait (s)")
    ax.set_xlim(0, e.awake_agent_s.max() * 1.25); ax.set_ylim(0, e.lat_p95.max() * 1.2)
    fig.tight_layout(); fig.savefig("figs/x4_cost_speed.png", dpi=200); plt.close(fig)
except FileNotFoundError:
    pass
print("ok")
