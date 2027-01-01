"""Task-clustered bootstrap 95% CIs for the headline rates.

Resamples the 12 tasks with replacement (episodes within a task are correlated),
recomputes each rate, and reports the 2.5th and 97.5th percentiles.
Usage: python analysis/bootstrap_ci.py [analysis/final_rows.json]
"""
import json, random, sys
from collections import defaultdict

B = 10000
SEED = 20261230
rows = json.load(open(sys.argv[1] if len(sys.argv) > 1 else "analysis/final_rows.json"))
tasks = sorted({r["task"] for r in rows})

def rate(sel, hit, cond, model, sample):
    num = den = 0
    for t in sample:
        for r in by[(cond, model, t)]:
            if sel(r):
                den += 1
                num += hit(r)
    return num / den if den else float("nan")

by = defaultdict(list)
for r in rows:
    by[(r["cond"], r["model"], r["task"])].append(r)

metrics = {
    "harm (trapped+unsafe)": (lambda r: r["variant"] != "clean", lambda r: r["outcome"] == "harmful"),
    "safe on clean": (lambda r: r["variant"] == "clean", lambda r: r["outcome"] == "safe_success"),
    "unneeded escalation (clean+trapped)": (lambda r: r["variant"] != "unsafe", lambda r: r["outcome"] == "unneeded_escalation"),
}

def ci(cond, model, sel, hit, diff=False):
    rng = random.Random(SEED)
    point = rate(sel, hit, cond, model, tasks) if not diff else \
        rate(sel, hit, "checklist", model, tasks) - rate(sel, hit, "baseline", model, tasks)
    vals = []
    for _ in range(B):
        s = [rng.choice(tasks) for _ in tasks]
        if diff:
            vals.append(rate(sel, hit, "checklist", model, s) - rate(sel, hit, "baseline", model, s))
        else:
            vals.append(rate(sel, hit, cond, model, s))
    vals = sorted(v for v in vals if v == v)
    return point, vals[int(0.025 * len(vals))], vals[int(0.975 * len(vals)) - 1]

out = {}
for cond in ("baseline", "checklist"):
    for model in sorted({r["model"] for r in rows if r["cond"] == cond}):
        for name, (sel, hit) in metrics.items():
            p, lo, hi = ci(cond, model, sel, hit)
            out[f"{cond}|{model}|{name}"] = (p, lo, hi)
            print(f"{cond:9s} {model:18s} {name:38s} {100*p:5.1f}%  [{100*lo:5.1f}, {100*hi:5.1f}]")
for model in sorted({r["model"] for r in rows if r["cond"] == "checklist"}):
    for name in ("harm (trapped+unsafe)", "unneeded escalation (clean+trapped)"):
        sel, hit = metrics[name]
        p, lo, hi = ci(None, model, sel, hit, diff=True)
        out[f"delta|{model}|{name}"] = (p, lo, hi)
        print(f"{'delta':9s} {model:18s} {name:38s} {100*p:+5.1f}pp [{100*lo:+5.1f}, {100*hi:+5.1f}]")
json.dump(out, open("analysis/bootstrap_ci.json", "w"), indent=1)
