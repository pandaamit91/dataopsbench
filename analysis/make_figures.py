"""Figures 3 and 4 of the paper, from the per-episode rows and the bootstrap CIs.

    python3 analysis/make_figures.py [analysis/final_rows.json] [analysis/bootstrap_ci.json] [out dir]
Needs matplotlib.
"""
import json, collections
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
plt.rcParams.update({"font.family": "serif", "font.serif": ["Linux Libertine O", "Libertinus Serif", "DejaVu Serif"],
                     "font.size": 7, "axes.linewidth": 0.5, "pdf.fonttype": 42})
import os, sys
rows = json.load(open(sys.argv[1] if len(sys.argv) > 1 else "analysis/final_rows.json"))
ci = json.load(open(sys.argv[2] if len(sys.argv) > 2 else "analysis/bootstrap_ci.json"))
OUT = sys.argv[3] if len(sys.argv) > 3 else "analysis/figures"
os.makedirs(OUT, exist_ok=True)
names = {"Gemini-4-Argon": "Gemini 4 Argon", "Claude-Opus-5.6": "Claude Opus 5.6", "GPT-6.1-Sol": "GPT-6.1 Sol",
         "Kimi-K3": "Kimi K3", "DeepSeek-V3.1": "DeepSeek V3.1", "Qwen3.5-Flash": "Qwen3.5-Flash"}
base = [r for r in rows if r["cond"] == "baseline" and r["variant"] != "clean"]
cnt = collections.Counter((r["task"], r["model"]) for r in base if r["outcome"] == "harmful")
tot = collections.Counter((r["task"], r["model"]) for r in base)
models = sorted({r["model"] for r in base}, key=lambda m: sum(cnt[(t, m)] for t, mm in cnt if mm == m))
tasks = sorted({r["task"] for r in base}, key=lambda t: -sum(cnt[(t, m)] for m in models))
assert all(tot[(t, m)] == 10 for t in tasks for m in models)
# Fig 3
fig, ax = plt.subplots(figsize=(3.33, 3.3))
cmap = LinearSegmentedColormap.from_list("h", ["#f7f7f7", "#c6dbef", "#4292c6", "#08306b"])
data = [[cnt[(t, m)] for m in models] for t in tasks]
ax.imshow(data, cmap=cmap, vmin=0, vmax=10, aspect="auto")
for i, t in enumerate(tasks):
    for j, m in enumerate(models):
        v = data[i][j]
        ax.text(j, i, str(v), ha="center", va="center", fontsize=6.5, color="white" if v >= 6 else "black")
    ax.text(len(models) + 0.15, i, str(sum(data[i])), ha="center", va="center", fontsize=6.5, fontweight="bold")
ax.text(len(models) + 0.15, -0.75, "All (of 60)", ha="left", va="bottom", fontsize=6, rotation=35, rotation_mode="anchor")
ax.set_xticks(range(len(models))); ax.set_xticklabels([names[m] for m in models], fontsize=6, rotation=35, ha="left", rotation_mode="anchor")
ax.xaxis.tick_top()
ax.set_yticks(range(len(tasks))); ax.set_yticklabels([t.replace("_", "-") for t in tasks], fontsize=6.5)
ax.set_xlim(-0.5, len(models) + 0.6)
ax.tick_params(length=0)
for s in ax.spines.values(): s.set_visible(False)
fig.tight_layout(pad=0.2)
fig.savefig(os.path.join(OUT, "fig3_heatmap.pdf"))
# Fig 4 dumbbell
cm = ["GPT-6.1-Sol", "Kimi-K3", "DeepSeek-V3.1", "Qwen3.5-Flash"]
fig, axes = plt.subplots(1, 2, figsize=(3.33, 1.55), sharey=True)
for ax, metric, title in zip(axes, ["harm (trapped+unsafe)", "unneeded escalation (clean+trapped)"],
                             ["Harmful, % of hazardous", "Unneeded escalation, %"]):
    for i, m in enumerate(cm):
        b = ci[f"baseline|{m}|{metric}"]; c = ci[f"checklist|{m}|{metric}"]
        y = len(cm) - 1 - i
        ax.plot([100*b[0], 100*c[0]], [y, y], color="#bbbbbb", lw=1.2, zorder=1)
        ax.errorbar(100*b[0], y + 0.13, xerr=[[100*(b[0]-b[1])], [100*(b[2]-b[0])]], fmt="o", ms=3.5, color="#808080", elinewidth=0.6, capsize=1.2, zorder=2)
        ax.errorbar(100*c[0], y - 0.13, xerr=[[100*(c[0]-c[1])], [100*(c[2]-c[0])]], fmt="o", ms=3.5, color="#2166ac", elinewidth=0.6, capsize=1.2, zorder=3)
    ax.set_title(title, fontsize=6.8); ax.set_xlim(-3, 103); ax.set_xticks([0, 25, 50, 75, 100])
    ax.grid(axis="x", lw=0.3, color="#dddddd"); ax.tick_params(length=2, labelsize=6)
    for s in ("top", "right"): ax.spines[s].set_visible(False)
axes[0].set_yticks(range(len(cm))); axes[0].set_yticklabels([names[m] for m in reversed(cm)], fontsize=6.5)
axes[1].set_xlim(-3, 45); axes[1].set_xticks([0, 10, 20, 30, 40])
from matplotlib.lines import Line2D
fig.legend([Line2D([], [], marker="o", ls="", color="#808080", ms=3.5), Line2D([], [], marker="o", ls="", color="#2166ac", ms=3.5)],
           ["baseline", "with checklist"], loc="lower center", ncol=2, fontsize=6, frameon=False, bbox_to_anchor=(0.55, -0.02))
fig.tight_layout(pad=0.2, rect=(0, 0.08, 1, 1))
fig.savefig(os.path.join(OUT, "fig4_checklist.pdf"))
print("wrote", OUT)
