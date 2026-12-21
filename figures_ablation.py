"""Figures for E8 (LangGraph vs ours) and E9 (ablation)."""
import pandas as pd, matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
BLUE, ORANGE, GREY, RED = "#2a78d6", "#eb6834", "#6b6b6b", "#c0392b"
INK, MUTED, GRID = "#1d1d1f", "#6b6b6b", "#e6e6e3"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": .8, "axes.axisbelow": True, "legend.frameon": False})
d = pd.read_csv("results/e8_e9_langgraph_ablation.csv")
e8 = d[d.experiment == "E8"].groupby("variant")[["makespan", "lat_p95", "wasted_calls", "lost", "accuracy", "pause_after_kill"]].mean()

# E8: time to finish 100 questions, grouped by scenario
fig, ax = plt.subplots(figsize=(6.4, 3.3)); groups = ["no crash", "1 crash", "2 crashes"]
for i, (sysname, col, lab) in enumerate((("LangGraph", ORANGE, "LangGraph + checkpointing"), ("Ours", BLUE, "Our design (Redis)"))):
    vals = [e8.loc[f"{sysname}: {g}", "makespan"] for g in groups]; xs = [j + (i - .5) * .36 for j in range(3)]
    ax.bar(xs, vals, width=.34, color=col, label=lab)
    for x, v in zip(xs, vals): ax.text(x, v + 0.6, f"{v:.1f}", ha="center", fontsize=9, color=INK)
ax.set_xticks(range(3), groups); ax.set_ylabel("Time to finish 100 questions (s)"); ax.legend(loc="upper left", fontsize=9)
ax.set_ylim(0, e8.makespan.max() * 1.25); fig.tight_layout(); fig.savefig("figs/a1_langgraph_time.png", dpi=200); plt.close(fig)

# E8: wasted LLM calls
fig, ax = plt.subplots(figsize=(6.4, 3.3))
for i, (sysname, col, lab) in enumerate((("LangGraph", ORANGE, "LangGraph + checkpointing"), ("Ours", BLUE, "Our design (Redis)"))):
    vals = [e8.loc[f"{sysname}: {g}", "wasted_calls"] for g in groups]; xs = [j + (i - .5) * .36 for j in range(3)]
    ax.bar(xs, vals, width=.34, color=col, label=lab)
    for x, v in zip(xs, vals): ax.text(x, v + 0.15, f"{v:.1f}", ha="center", fontsize=9, color=INK)
ax.set_xticks(range(3), groups); ax.set_ylabel("Wasted (paid, unused) LLM calls"); ax.legend(loc="upper left", fontsize=9)
ax.set_ylim(0, max(1, e8.wasted_calls.max()) * 1.35); fig.tight_layout(); fig.savefig("figs/a2_langgraph_waste.png", dpi=200); plt.close(fig)

# E9 ablation: questions answered correctly, and wasted calls
e9 = d[d.experiment == "E9"].copy(); e9["correct_n"] = e9.accuracy * 100
order = ["Full system, no faults", "Full system", "- heartbeat monitor", "- duplicate safeguard", "- checker agent",
         "- standby orchestrator", "- shared queue (fixed split)"]
g = e9.groupby("variant")[["correct_n", "lost", "wasted_calls", "makespan"]].mean().reindex(order)
fig, ax = plt.subplots(figsize=(6.4, 3.6))
cols = [GREY, BLUE] + [RED] * 5
ax.barh(range(len(order)), g.correct_n, color=cols, height=.6)
for y, (v, l) in enumerate(zip(g.correct_n, g.lost)):
    ax.text(v + 1, y, f"{v:.0f}" + (f"  ({l:.0f} lost)" if l >= 0.5 else ""), va="center", fontsize=8.8, color=INK)
ax.set_yticks(range(len(order)), order, fontsize=9); ax.invert_yaxis(); ax.set_xlim(0, 125); ax.grid(axis="y", visible=False)
ax.set_xlabel("Questions answered correctly (of 100)"); fig.tight_layout(); fig.savefig("figs/a3_ablation_correct.png", dpi=200); plt.close(fig)
print(e8.round(2).to_string()); print(g.round(2).to_string())
