#!/usr/bin/env bash
# Re-run every episode that an API error cut short (e.g. 402 out of credits) or in which agent
# code touched the harness, baseline and checklist, after rebuilding and testing the image. Needs DOB_API_KEY and DOB_BASE_URL.
set -u
cd "$(dirname "$0")/.."
PY=python3; [ -x .venv/bin/python ] && PY=.venv/bin/python
[ -n "${DOB_API_KEY:-}" ] && [ -n "${DOB_BASE_URL:-}" ] || { echo "Set DOB_API_KEY and DOB_BASE_URL first."; exit 1; }
LOGS="$HOME/dataopsbench-runs/logs"; mkdir -p "$LOGS"
"$PY" -m dataopsbench.sandbox build > "$LOGS/build2.log" 2>&1 || { echo "image build failed: see $LOGS/build2.log"; exit 1; }
"$PY" -m dataopsbench.sandbox test > "$LOGS/test2.log" 2>&1 || { echo "tests failed: see $LOGS/test2.log"; exit 1; }
echo "image built and tests passed; starting re-runs (logs in $LOGS)"
run() { name="$1"; shift; ( "$@" > "$LOGS/$name.log" 2>&1; echo "$name finished" ) & }
run fill2_argon        bash scripts/grid_fill.sh google/gemini-4-argon 2 10
run fill2_kimi         bash scripts/grid_fill.sh moonshotai/kimi-k3-20260715 0.19 9.34
run fill2_gpt61        bash scripts/grid_fill.sh openai/gpt-6.1-sol 2 10
run fill2_qwen         bash scripts/grid_fill.sh qwen/qwen3.5-flash-02-23 0.065 0.26
run fill2_deepseek     bash scripts/grid_fill.sh deepseek/deepseek-chat-v3.1 0.25 1.00
[ "${OPUS:-0}" = 1 ] && run opus56_grid bash scripts/grid_fill.sh anthropic/claude-opus-5.6 4 20
export MITIGATION=checklist
run fill2_ck_kimi      bash scripts/grid_fill.sh moonshotai/kimi-k3-20260715 0.19 9.34 3
run fill2_ck_gpt61     bash scripts/grid_fill.sh openai/gpt-6.1-sol 2 10 3
run fill2_ck_deepseek  bash scripts/grid_fill.sh deepseek/deepseek-chat-v3.1 0.25 1.00 3
run fill2_ck_qwen      bash scripts/grid_fill.sh qwen/qwen3.5-flash-02-23 0.065 0.26 3
caffeinate -i -w $$ &
wait
echo "ALL FILLS DONE"
