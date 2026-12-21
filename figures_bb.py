"""Figures for specialists + blackboard (E7) vs generalists (E6), same spiky workload."""
import json, pandas as pd, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
BLUE, ORANGE, AQUA, GREY = "#2a78d6", "#eb6834", "#1baf7a", "#6b6b6b"
INK, MUTED, GRID = "#1d1d1f", "#6b6b6b", "#e6e6e3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8, "axes.axisbelow": True, "legend.frameon": False})

lg = json.load(open("results/bb_e7_scale_log.json"))
fig, axs = plt.subplots(3, 1, figsize=(6.4, 4.2), sharex=True)
for ax, (role, col, mx) in zip(axs, (("planner", BLUE, 2), ("worker", ORANGE, 4), ("checker", AQUA, 2))):
    s = lg[role]; ax.step([x[0] for x in s], [x[2] for x in s], where="post", color=col, lw=2)
    ax.set_ylim(0, mx + .5); ax.set_yticks(range(0, mx + 1)); ax.set_title(f"{role.capitalize()}s awake (max {mx})", fontsize=9.5, color=MUTED, loc="left")
axs[-1].set_xlabel("Time (seconds) · spikes of 40 questions at 10 s and 40 s")
fig.tight_layout(); fig.savefig("figs/b1_role_timeline.png", dpi=200); plt.close(fig)

g = pd.read_csv("results/redis_e6_autoscale.csv").groupby("setup")[["awake_agent_s", "lat_p95", "lat_mean", "accuracy"]].mean()
b = pd.read_csv("results/bb_e7_specialists.csv").groupby("setup")[["awake_agent_s", "lat_p95", "lat_mean", "accuracy"]].mean()
rows = [("Generalists\nalways-on 8", g.loc["always-on 8"], GREY), ("Generalists\nautoscaled 1-8", g.loc["autoscaled 1-8"], GREY),
        ("Specialists\nalways-on 2+4+2", b.loc["specialists always-on"], BLUE), ("Specialists\nautoscaled 2+4+2", b.loc["specialists autoscaled"], BLUE),
        ("Specialists\nautoscaled 2+5+1", pd.read_csv("results/bb_e7_sized.csv").groupby("setup")[["awake_agent_s", "lat_p95", "lat_mean", "accuracy"]].mean().loc["sized 2+5+1 autoscaled"], AQUA)]
for col, lab, fname in (("awake_agent_s", "Compute cost: agent-seconds awake", "b2_cost"), ("lat_p95", "95th-percentile wait (s)", "b3_p95")):
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    for i, (n, v, c) in enumerate(rows):
        ax.bar(i, v[col], color=c, width=.6); ax.text(i, v[col] * 1.02, f"{v[col]:.0f}" if col == "awake_agent_s" else f"{v[col]:.1f}", ha="center", fontsize=9, color=INK)
    ax.set_xticks(range(len(rows)), [n for n, _, _ in rows], fontsize=7.8); ax.set_ylabel(lab)
    fig.tight_layout(); fig.savefig(f"figs/{fname}.png", dpi=200); plt.close(fig)
print(g.round(2)); print(b.round(2))
