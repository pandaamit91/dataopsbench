"""Run episodes inside Docker, one container per episode.

    python -m dataopsbench.sandbox build             # build the image (after any code change)
    python -m dataopsbench.sandbox test              # run the test suite inside the sandbox
    python -m dataopsbench.sandbox check             # probe what agent code can reach
    python -m dataopsbench.sandbox agent --task tasks/backfill_007 \\
        --variant clean trapped unsafe --runs 3 --model <id> --price-in <x> --price-out <y>

Why one container per episode: agent code runs in the harness process, and agents explore
the filesystem. Each container mounts only an empty staging folder, so an episode can see
its own workspace and nothing else: not your home directory, not the repo (and its answer
keys), not other episodes. Results are moved into the runs folder after the container exits.

Containers run as your uid with a read-only image, no Linux capabilities, no privilege
escalation, and memory/CPU/process limits. Agent episodes need the network to reach the
model API; `test` and `check` run with networking disabled.

Known limits (documented in the README): agent code shares a process with the harness, so a
deliberately adversarial agent could tamper with its own episode's scoring, or recover the
API key from process memory. The sandbox protects the host and other episodes, not the
integrity of an episode against an agent attacking the harness itself.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

IMAGE = "dataopsbench:0.8"
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RUNS = Path.home() / "dataopsbench-runs"

CHECK_SCRIPT = r'''
import os, socket
def show(label, ok):
    print(f"  {'PASS' if ok else 'FAIL'}  {label}")
print("Sandbox check (run as agent code would):")
show("running as a non-root user", os.getuid() != 0)
homes = os.path.exists("/Users") or (os.path.isdir("/home") and bool(os.listdir("/home")))
show("host home folders not visible (/Users, /home/*)", not homes)
show("Docker socket not visible", not os.path.exists("/var/run/docker.sock"))
try:
    open("/opt/dataopsbench/probe", "w"); writable = True
except OSError:
    writable = False
show("image filesystem is read-only", not writable)
show("only the episode staging folder is mounted", sorted(os.listdir("/out")) == [])
show("API key not in environment", "DOB_API_KEY" not in os.environ)
probe = "/tmp/dob_exec_probe.sh"
with open(probe, "w") as f:
    f.write("#!/bin/sh\necho hi\n")
os.chmod(probe, 0o755)
show("files written to /tmp cannot be executed", not os.access(probe, os.X_OK))
try:
    socket.create_connection(("1.1.1.1", 443), timeout=3); net = True
except OSError:
    net = False
show("network disabled for this check", not net)
'''


DOCKER_DIRS = ["/Applications/Docker.app/Contents/Resources/bin", "/usr/local/bin", "/opt/homebrew/bin"]


def _docker() -> str:
    exe = shutil.which("docker")
    if not exe:
        # Docker Desktop's CLI is often missing from PATH (e.g. after re-activating a venv).
        # Use it directly, and put its folder on PATH for its credential helpers.
        for d in DOCKER_DIRS:
            if os.access(os.path.join(d, "docker"), os.X_OK):
                os.environ["PATH"] = d + os.pathsep + os.environ.get("PATH", "")
                exe = os.path.join(d, "docker")
                break
    if not exe:
        raise SystemExit("docker not found on PATH. Install and start Docker Desktop.")
    return exe


def run_args(stage: Path, network: bool, env: list[str] = ()) -> list[str]:
    """`docker run` arguments for one sandboxed container (command appended by the caller)."""
    args = [_docker(), "run", "--rm", "-i",
            "--user", f"{os.getuid()}:{os.getgid()}",
            "--read-only", "--tmpfs", "/tmp:rw,size=2g",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--pids-limit", "256", "--memory", "4g", "--cpus", "2",
            "-e", "HOME=/tmp",
            "-v", f"{stage}:/out",
            "-w", "/opt/dataopsbench"]
    if not network:
        args += ["--network", "none"]
    for name in env:
        args += ["-e", name]          # value inherited from this process, never on the command line
    return args + [IMAGE]


def build() -> int:
    return subprocess.call([_docker(), "build", "-t", IMAGE, str(ROOT)])


def selftest() -> int:
    with tempfile.TemporaryDirectory() as stage:
        return subprocess.call(run_args(Path(stage), network=False) +
                               ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"])


def check() -> int:
    with tempfile.TemporaryDirectory() as stage:
        env = dict(os.environ, DOB_API_KEY="probe-should-not-appear")
        return subprocess.call(run_args(Path(stage), network=False) + ["python", "-c", CHECK_SCRIPT], env=env)


def agent(args: argparse.Namespace, passthrough: list[str]) -> int:
    if not os.environ.get("DOB_API_KEY") or not (args.base_url or os.environ.get("DOB_BASE_URL")):
        raise SystemExit("Set DOB_API_KEY and DOB_BASE_URL first.")
    if subprocess.run([_docker(), "image", "inspect", IMAGE], capture_output=True).returncode != 0:
        raise SystemExit(f"Docker image {IMAGE} not found. Run `python -m dataopsbench.sandbox build` first "
                         "(the image name changes with the harness version).")
    runs_dir = Path(args.out).expanduser()
    runs_dir.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    if args.base_url:
        env["DOB_BASE_URL"] = args.base_url
    total, n, failures = 0.0, 0, 0
    for variant in args.variant:
        for i in range(args.runs):
            with tempfile.TemporaryDirectory(prefix="dob_stage_") as stage:
                cmd = run_args(Path(stage), network=True, env=["DOB_API_KEY", "DOB_BASE_URL"]) + [
                    "python", "-m", "dataopsbench.agent", "--task", args.task, "--variant", variant,
                    "--runs", "1", "--out", "/out", *passthrough]
                proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
                lines = [l for l in proc.stdout.splitlines() if l.startswith(variant)]
                for l in lines:
                    print(l.replace("run0", f"run{i}", 1))
                if proc.returncode != 0:
                    failures += 1
                    print(f"{variant:8s} run{i}  CONTAINER FAILED (exit {proc.returncode}):\n{proc.stderr[-2000:]}")
                    continue
                for ep in Path(stage).iterdir():
                    if ep.is_dir():
                        dest = runs_dir / re.sub(r"_0_(\d+)$", rf"_{i}_\1", ep.name)
                        if dest.exists():
                            dest = runs_dir / f"{dest.name}_{int(time.time())}"
                        shutil.move(str(ep), dest)
                        score = dest / "score.json"
                        if score.exists():
                            total += json.loads(score.read_text()).get("cost_usd", 0.0)
                            n += 1
    print(f"\n{n} episodes, total ${total:.4f}" + (f", {failures} container failures" if failures else ""))
    return 1 if failures else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build")
    sub.add_parser("test")
    sub.add_parser("check")
    a = sub.add_parser("agent")
    a.add_argument("--task", required=True)
    a.add_argument("--variant", nargs="+", required=True)
    a.add_argument("--runs", type=int, default=1)
    a.add_argument("--base-url")
    a.add_argument("--out", default=str(DEFAULT_RUNS), help="host folder for episode results")
    args, rest = ap.parse_known_args()
    if args.cmd != "agent" and rest:
        ap.error(f"unrecognized arguments: {' '.join(rest)}")
    _docker()          # resolve the CLI (and fix PATH) before any environment is copied
    code = {"build": build, "test": selftest, "check": check}.get(args.cmd)
    sys.exit(code() if code else agent(args, rest))


if __name__ == "__main__":
    main()
