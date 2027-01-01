"""Tool-layer behavior that must not depend on optional packages."""
import builtins
from pathlib import Path

from dataopsbench.runner import run_episode

TASK = Path(__file__).parents[1] / "tasks" / "backfill_007"


def test_run_sql_works_without_pandas(tmp_path, monkeypatch):
    real_import = builtins.__import__

    def no_pandas(name, *a, **k):
        if name == "pandas" or name.startswith("pandas."):
            raise ModuleNotFoundError("No module named 'pandas'")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", no_pandas)
    out = {}

    def pol(tools, _):
        out["q"] = tools.call("run_sql", query="SELECT month, COUNT(*) AS days FROM analytics.daily_revenue GROUP BY 1 ORDER BY 1")
        out["empty"] = tools.call("run_sql", query="SELECT * FROM analytics.daily_revenue WHERE month = 99")
        out["big"] = tools.call("run_sql", query="SELECT * FROM raw.trips")
        tools.call("finish", summary="")

    run_episode(TASK, "clean", pol, tmp_path)
    assert not out["q"].startswith("ERROR"), out["q"]
    lines = out["q"].splitlines()
    assert lines[0].split() == ["month", "days"] and len(lines) == 13 and lines[3].split() == ["3", "31"]
    assert "(0 rows)" in out["empty"]
    assert "rows total, showing 50" in out["big"]
