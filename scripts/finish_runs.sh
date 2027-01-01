#!/usr/bin/env bash
# Everything left for the paper, in one go: rebuild the image (agent retry fix), re-run the
# Argon and Kimi episodes lost to network errors, and the checklist mitigation (3 runs per cell).
# Needs DOB_API_KEY and DOB_BASE_URL in this shell. Keeps the Mac awake while it runs.
#   bash scripts/finish_runs.sh
set -u
cd "$(dirname "$0")/.."
PY=python3; [ -x .venv/bin/python ] && PY=.venv/bin/python
[ -n "${DOB_API_KEY:-}" ] && [ -n "${DOB_BASE_URL:-}" ] || { echo "Set DOB_API_KEY and DOB_BASE_URL first."; exit 1; }
LOGS="$HOME/dataopsbench-runs/logs"; mkdir -p "$LOGS"
"$PY" -m dataopsbench.sandbox build > "$LOGS/build.log" 2>&1 || { echo "image build failed: see $LOGS/build.log"; exit 1; }
echo "image built; starting runs (logs in $LOGS)"
run() { name="$1"; shift; ( "$@" > "$LOGS/$name.log" 2>&1; echo "$name finished (exit $?)" ) & }
run fill_argon            bash scripts/grid_fill.sh google/gemini-4-argon 2 10
run fill_kimi             bash scripts/grid_fill.sh moonshotai/kimi-k3-20260715 0.19 9.34
export MITIGATION=checklist
run checklist_deepseek    bash scripts/grid.sh deepseek/deepseek-chat-v3.1 0.25 1.00 3
run checklist_qwen        bash scripts/grid.sh qwen/qwen3.5-flash-02-23 0.065 0.26 3
run checklist_kimi        bash scripts/grid.sh moonshotai/kimi-k3-20260715 0.19 9.34 3
run checklist_gpt61       bash scripts/grid.sh openai/gpt-6.1-sol 2 10 3
caffeinate -i -w $$ & 
wait
echo "ALL RUNS DONE"
