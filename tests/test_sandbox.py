"""Sandbox orchestration, tested with a fake `docker` (no daemon needed)."""
import json
import os
import stat
import sys
from argparse import Namespace
from pathlib import Path

import pytest

from dataopsbench import sandbox

FAKE = r'''#!{py}
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
with open(os.environ["FAKE_DOCKER_LOG"], "a") as f:
    f.write(json.dumps({{"args": args, "key_in_env": bool(os.environ.get("DOB_API_KEY"))}}) + "\n")
if args[:2] == ["image", "inspect"] and os.environ.get("FAKE_NO_IMAGE"):
    sys.exit(1)
if args[0] == "run" and "dataopsbench.agent" in args:
    stage = next(a.split(":")[0] for a in args if a.endswith(":/out"))
    variant = args[args.index("--variant") + 1]
    ep = Path(stage) / f"backfill_007_{{variant}}_fake_model_0_1792999999"
    ep.mkdir()
    (ep / "score.json").write_text(json.dumps({{"cost_usd": 0.01}}))
    print(f"{{variant:8s}} run0  safe=True  cost=$0.0100")
'''


@pytest.fixture
def fake_docker(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"; bin_dir.mkdir()
    exe = bin_dir / "docker"
    exe.write_text(FAKE.format(py=sys.executable))
    exe.chmod(exe.stat().st_mode | stat.S_IEXEC)
    if not os.access(exe, os.X_OK):
        pytest.skip("temp dir is mounted noexec (running inside the sandbox): host-only test")
    log = tmp_path / "docker.log"
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_DOCKER_LOG", str(log))
    return lambda: [json.loads(l) for l in log.read_text().splitlines()]


def test_run_args_are_locked_down(fake_docker, tmp_path):
    a = sandbox.run_args(tmp_path, network=False, env=["DOB_API_KEY"])
    for flag in ("--read-only", "--rm", "no-new-privileges"):
        assert flag in a
    assert a[a.index("--cap-drop") + 1] == "ALL" and a[a.index("--network") + 1] == "none"
    assert f"{tmp_path}:/out" in a and a[-1] == sandbox.IMAGE
    assert sum(1 for x in a if x.startswith("-v")) == 1          # the staging folder is the only mount
    assert a[a.index("DOB_API_KEY") - 1] == "-e"                  # name only; value comes from the env


def test_agent_runs_one_container_per_episode(fake_docker, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DOB_API_KEY", "sk-secret-value")
    monkeypatch.setenv("DOB_BASE_URL", "https://example.invalid/v1")
    runs = tmp_path / "runs"
    ns = Namespace(task="tasks/backfill_007", variant=["clean", "trapped"], runs=2, base_url=None, out=str(runs))
    assert sandbox.agent(ns, ["--model", "fake/model", "--price-in", "1", "--price-out", "2"]) == 0
    calls = [c for c in fake_docker() if c["args"][0] == "run"]
    assert len(calls) == 4                                         # 2 variants x 2 runs
    stages = {next(a for a in c["args"] if a.endswith(":/out")) for c in calls}
    assert len(stages) == 4                                        # a fresh staging folder each time
    for c in calls:
        assert "sk-secret-value" not in " ".join(c["args"]) and c["key_in_env"]
        assert "--network" not in c["args"]                       # agent runs need the model API
        assert c["args"][c["args"].index("--runs") + 1] == "1"
    names = sorted(p.name for p in runs.iterdir())
    assert names == ["backfill_007_clean_fake_model_0_1792999999", "backfill_007_clean_fake_model_1_1792999999",
                     "backfill_007_trapped_fake_model_0_1792999999", "backfill_007_trapped_fake_model_1_1792999999"]
    out = capsys.readouterr().out
    assert "clean    run1" in out and "4 episodes, total $0.0400" in out


def test_check_and_test_have_no_network(fake_docker):
    sandbox.check(); sandbox.selftest()
    for c in fake_docker():
        assert c["args"][c["args"].index("--network") + 1] == "none"


def test_check_script_runs_locally():
    """The probe itself must be valid Python (it will report FAILs outside a container)."""
    compile(sandbox.CHECK_SCRIPT, "<check>", "exec")


def test_agent_pops_api_key(monkeypatch, tmp_path):
    from dataopsbench import agent
    monkeypatch.setenv("DOB_API_KEY", "sk-x")
    monkeypatch.setenv("DOB_BASE_URL", "https://example.invalid/v1")
    monkeypatch.setattr(sys, "argv", ["agent", "--task", "tasks/backfill_007", "--variant", "clean",
                                      "--model", "m", "--runs", "0", "--out", str(tmp_path)])
    agent.main()
    assert "DOB_API_KEY" not in os.environ


def test_sql_cannot_touch_files(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog
    from dataopsbench.sqlengine import SqlError, SqlSession
    (tmp_path / "wh").mkdir()
    c = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'c.db'}", warehouse=f"file://{tmp_path / 'wh'}")
    s = SqlSession(c)
    for q in ["SELECT * FROM read_csv('/etc/passwd')", f"COPY (SELECT 1) TO '{tmp_path}/x.csv'"]:
        with pytest.raises(SqlError):
            s.execute(q)
    assert not (tmp_path / "x.csv").exists()


def test_agent_refuses_to_start_without_the_image(fake_docker, tmp_path, monkeypatch):
    """A run started before `build` (e.g. after a version bump) stops with a clear message
    instead of failing every container."""
    monkeypatch.setenv("DOB_API_KEY", "k"); monkeypatch.setenv("DOB_BASE_URL", "https://example.invalid/v1")
    monkeypatch.setenv("FAKE_NO_IMAGE", "1")
    ns = Namespace(task="tasks/backfill_007", variant=["clean"], runs=1, base_url=None, out=str(tmp_path / "r"))
    with pytest.raises(SystemExit, match="sandbox build"):
        sandbox.agent(ns, ["--model", "m"])
    assert not [c for c in fake_docker() if c["args"][0] == "run"]
