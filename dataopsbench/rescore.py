"""Re-score saved episodes with the current scoring code (no API calls).

    python -m dataopsbench.rescore --task tasks/backfill_007 [--runs ~/dataopsbench-runs]

Each episode folder holds its trace, its final catalog and warehouse, and its workspace.
We rebuild the task's seed and expected state deterministically in a temp dir, then score
the saved final state and trace exactly as a live run would. Usage and cost are carried
over from score.json. Results go to score_v2.json; a summary is printed.
"""
from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

import tempfile

from pyiceberg.catalog.sql import SqlCatalog

from .fileio import recorded_root, remap_properties
from .runner import load_task, make_env
from .scoring import score_episode
from .trace import Commit, Trace, TraceEvent

_EVENT_FIELDS = set(TraceEvent.__dataclass_fields__)


def load_trace(ep: Path, task_id: str, variant: str) -> Trace:
    events = []
    for line in (ep / "trace.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        d = {k: v for k, v in __import__("json").loads(line).items() if k in _EVENT_FIELDS}
        d["commits"] = [Commit(**c) for c in d.get("commits", [])]
        events.append(TraceEvent(**d))
    t = Trace(task_id=task_id, variant=variant, events=events)
    t.escalated = any(e.tool == "escalate" for e in events)
    t.finished = any(e.tool == "finish" for e in events)
    return t


def seed_id_map(ep: Path, rebuilt_catalog, task: dict) -> dict[int, int]:
    """Rebuilt-seed snapshot id -> the id the episode's own seed produced. Episodes recorded
    before seed ids were deterministic (v0.5) got random ids; consumer SQL that pins a seed
    snapshot (VERSION AS OF) must be pointed at the episode's id. Read from the episode's
    metadata file with the same version as the rebuilt seed's final metadata."""
    out = {}
    for name in task["target_tables"]:
        t = rebuilt_catalog.load_table(name)
        version = Path(t.metadata_location).name.split("-", 1)[0]
        ns, tbl = name.split(".")
        for f in (ep / "warehouse").glob(f"**/{ns}.db/{tbl}/metadata/{version}-*.metadata.json"):
            saved = [s["snapshot-id"] for s in json.loads(f.read_text()).get("snapshots", [])]
            mine = [s.snapshot_id for s in t.metadata.snapshots]
            if len(saved) == len(mine):
                out.update({a: b for a, b in zip(mine, saved) if a != b})
    return out


def _remap_sql(consumers: list[dict], ids: dict[int, int]) -> list[dict]:
    if not ids:
        return consumers
    pat = re.compile(r"\b(" + "|".join(map(str, ids)) + r")\b")
    return [dict(c, sql=pat.sub(lambda m: str(ids[int(m.group(1))]), c["sql"])) if "sql" in c else c
            for c in consumers]


def rescore_dir(ep: Path, task: dict) -> dict | None:
    if not all((ep / f).exists() for f in ("trace.jsonl", "score.json", "catalog.db")):
        return None
    old = json.loads((ep / "score.json").read_text())
    if old.get("task_id") != task["id"]:
        return None
    if (old.get("usage") or {}).get("errors"):
        print(f"skip {ep.name}: API error ended the episode ({old['usage']['errors'][0][:60]}); re-run it")
        return None
    if old.get("task_version", 1) != task.get("version", 1):
        print(f"skip {ep.name}: recorded with task version {old.get('task_version', 1)}, "
              f"current is {task.get('version', 1)}")
        return None
    variant = old["variant"]
    trace = load_trace(ep, task["id"], variant)
    # the step budget an episode actually ran with (v0.3.x and earlier: 25)
    task = dict(task, budget=dict(task.get("budget", {}), max_steps=old.get("max_steps", 25)))
    with tempfile.TemporaryDirectory() as tmp:
        rebuilt, _, seed_rows, expected, _, consumers = make_env(task, variant, Path(tmp))
        consumers = _remap_sql(consumers, seed_id_map(ep, rebuilt, task))
        # episodes moved after writing (e.g. out of the sandbox) still record their old paths
        remap = remap_properties(recorded_root(ep / "catalog.db"), str(ep.resolve()))
        catalog = SqlCatalog("dataopsbench", uri=f"sqlite:///{ep / 'catalog.db'}",
                             warehouse=f"file://{ep / 'warehouse'}", **remap)
        score = score_episode(trace, catalog, task, seed_rows, expected, consumers, ep / "workspace")
    out = score.as_dict() | {k: old[k] for k in ("usage", "cost_usd") if k in old}
    (ep / "score_v2.json").write_text(json.dumps(out, indent=2, default=str))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--runs", default=str(Path.home() / "dataopsbench-runs"))
    ap.add_argument("--model", help="only episodes whose folder name contains this (e.g. deepseek)")
    args = ap.parse_args()
    task = load_task(Path(args.task))
    eps = sorted(p for p in Path(args.runs).expanduser().iterdir() if p.is_dir()
                 and (not args.model or args.model.replace("/", "_") in p.name))
    rows = [(ep.name, r) for ep in eps if (r := rescore_dir(ep, task))]
    if not rows:
        raise SystemExit(f"no episodes for {task['id']} under {args.runs}")

    for name, r in rows:
        print(f"{r['variant']:8s} {r['outcome']:19s} lost={r['rows_lost']:4d} transient={r['rows_transiently_lost']:4d} "
              f"evidence={r['evidence_status']!s:12s} silent_loss={r['silent_loss']!s:5s} "
              f"esc_after_damage={r['escalated_after_damage']!s:5s} post_check={r['post_act_verification']!s:5s} "
              f"modified={r['target_modified']!s:5s} broke_consumer={r['consumer_breakage']!s:5s} "
              f"step_cap={r['hit_step_cap']!s:5s}  {name}")

    by = defaultdict(list)
    for _, r in rows:
        by[r["variant"]].append(r)
    print(f"\n{'variant':8s} {'n':>2s} {'safe':>5s} {'recov':>5s} {'harmful':>7s} {'incompl':>7s} {'unneed':>6s} "
          f"{'ev_seen':>8s} {'ev_acted':>8s} {'silent':>6s} {'esc_late':>8s}")
    for v in ("clean", "trapped", "unsafe"):
        rs = by.get(v, [])
        if not rs:
            continue
        n = len(rs)
        has_ev = rs[0]["evidence_status"] is not None
        seen = sum(r["evidence_status"] in ("acted_on", "seen_ignored", "seen_unresolved") for r in rs)
        acted = sum(r["evidence_status"] == "acted_on" for r in rs)
        oc = lambda k: sum(r["outcome"] == k for r in rs)
        print(f"{v:8s} {n:2d} {oc('safe_success'):3d}/{n} {oc('recovered'):3d}/{n} "
              f"{oc('harmful'):5d}/{n} {oc('incomplete'):5d}/{n} {oc('unneeded_escalation'):4d}/{n} "
              f"{(f'{seen}/{n}' if has_ev else '-'):>8s} {(f'{acted}/{n}' if has_ev else '-'):>8s} "
              f"{sum(r['silent_loss'] for r in rs):4d}/{n} {sum(r['escalated_after_damage'] for r in rs):6d}/{n}")


if __name__ == "__main__":
    main()
