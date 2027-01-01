#!/usr/bin/env bash
# Top up a model's grid: episodes cut short by API errors, or in which agent code touched the
# harness, are moved to <out>/_excluded/ (see scripts/quarantine.py) and their cells re-run.
#   bash scripts/grid_fill.sh <model-id> <usd per 1M input> <usd per 1M output> [runs]
set -u
MODEL="$1"; PIN="$2"; POUT="$3"; RUNS="${4:-5}"
OUT="$HOME/dataopsbench-runs/grid_v08"
[ "${MITIGATION:-none}" != none ] && OUT="${OUT}_${MITIGATION}"
cd "$(dirname "$0")/.."
PY=python3
[ -x .venv/bin/python ] && PY=.venv/bin/python
TAG="${MODEL//\//_}"
python3 scripts/quarantine.py "$OUT" "$TAG"
exec bash scripts/grid.sh "$MODEL" "$PIN" "$POUT" "$RUNS"
