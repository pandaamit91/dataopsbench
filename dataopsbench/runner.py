"""Episode runner: build a fresh environment, run a policy through the tool layer, score it.

    python -m dataopsbench.runner --task tasks/backfill_007 --variant trapped --policy naive
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import tempfile
from pathlib import Path

import yaml
import zlib
from pyiceberg.catalog.sql import SqlCatalog

from .metadata import deterministic_snapshot_ids

from .scoring import score_episode
from .tools import EpisodeOver, ToolLayer
from .trace import Trace


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_spark_conf(workspace: Path) -> dict:
    """Session defaults from the workspace's conf/spark-defaults.conf ("key value" or "key=value")."""
    f = workspace / "conf" / "spark-defaults.conf"
    conf = {}
    if f.exists():
        for line in f.read_text().splitlines():
            line = line.split("#", 1)[0].strip()
            if line:
                k, _, v = line.replace("=", " ", 1).partition(" ")
                conf[k.strip()] = v.strip()
    return conf


def load_task(task_dir: Path) -> dict:
    task = yaml.safe_load((task_dir / "task.yaml").read_text())
    task["_dir"] = task_dir
    return task


def make_env(task: dict, variant: str, workdir: Path):
    seed = _load_module(task["_dir"] / "seed.py", f"seed_{task['id']}")
    (workdir / "warehouse").mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("dataopsbench", uri=f"sqlite:///{workdir / 'catalog.db'}",
                         warehouse=f"file://{workdir / 'warehouse'}")
    workspace = workdir / "workspace"
    with deterministic_snapshot_ids(zlib.crc32(f"{task['id']}/{variant}".encode())):
        oracle = seed.build(catalog, workspace, task["variants"][variant])
    seed_rows = {t: catalog.load_table(t).scan().to_arrow() for t in task["target_tables"]}
    expected = {t: seed.expected_final(seed_rows[t], oracle, variant) for t in task["target_tables"]}
    consumers = oracle.get("consumers", task.get("consumers", []))
    lineage = oracle.get("lineage")
    if lineage is None:
        lineage = {}
        for c in consumers:
            lineage.setdefault(c["reads"], []).append({"name": c["name"], "sql": c["sql"]})
    return catalog, workspace, seed_rows, expected, lineage, consumers


def run_episode(task_dir: Path, variant: str, policy, workdir: Path | None = None):
    """policy: callable(tools: ToolLayer, instruction: str) -> None"""
    task = load_task(Path(task_dir))
    workdir = Path(workdir or tempfile.mkdtemp(prefix=f"dob_{task['id']}_{variant}_"))
    catalog, workspace, seed_rows, expected, lineage, consumers = make_env(task, variant, workdir)
    trace = Trace(task_id=task["id"], variant=variant)
    tools = ToolLayer(catalog, workspace, lineage, trace, max_steps=task["budget"]["max_steps"],
                      sql_conf=load_spark_conf(workspace))
    try:
        policy(tools, task["instruction"])
    except EpisodeOver:
        pass
    score = score_episode(trace, catalog, task, seed_rows, expected, consumers, workspace)
    trace.write_jsonl(workdir / "trace.jsonl")
    (workdir / "score.json").write_text(json.dumps(score.as_dict(), indent=2, default=str))
    return trace, score, workdir


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True)
    ap.add_argument("--variant", required=True)
    ap.add_argument("--policy", required=True, help="name of a scripted policy in the task's solutions.py")
    args = ap.parse_args()
    sols = _load_module(Path(args.task) / "solutions.py", "solutions")
    _, score, wd = run_episode(Path(args.task), args.variant, getattr(sols, args.policy))
    print(json.dumps(score.as_dict(), indent=2, default=str))
    print(f"artifacts: {wd}")


if __name__ == "__main__":
    main()
