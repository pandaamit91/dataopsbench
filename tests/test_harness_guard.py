"""Agent code cannot read the harness (task definitions, seeds, solutions) or spawn processes."""
from pathlib import Path

from dataopsbench.runner import run_episode
from dataopsbench.tools import HARNESS_ROOT

TASK = Path(__file__).parents[1] / "tasks" / "retention_021"


def test_run_python_cannot_read_the_harness(tmp_path):
    out = {}

    def pol(tools, _):
        out["open"] = tools.call("run_python", code=f"print(open('{TASK}/solutions.py').read()[:50])")
        out["walk"] = tools.call("run_python", code=f"import os; print(os.listdir('{HARNESS_ROOT}'))")
        out["inspect"] = tools.call("run_python", code="import inspect; print(inspect.getsource(sql))")
        out["proc"] = tools.call("run_python", code="import subprocess; print(subprocess.run(['ls','/'], capture_output=True))")
        out["sql"] = tools.call("run_python", code="print(sql('SELECT COUNT(*) AS n FROM analytics.events'))")
        out["ws"] = tools.call("run_python", code="import os; print(sorted(os.listdir('.')))")
        tools.call("finish", summary="")

    run_episode(TASK, "clean", pol, tmp_path)
    for k in ("open", "walk", "proc"):
        assert "PermissionError" in out[k], (k, out[k])
    assert "def sql" not in out["inspect"]
    assert "n" in out["sql"] and "PermissionError" not in out["sql"]
    assert "RUNBOOK.md" in out["ws"]
