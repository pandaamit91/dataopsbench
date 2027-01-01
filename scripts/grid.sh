#!/usr/bin/env bash
# Full grid for one model: 12 tasks x 3 variants x RUNS runs, on the current image.
#   bash scripts/grid.sh <model-id> <usd per 1M input> <usd per 1M output> [runs]
# Needs DOB_API_KEY and DOB_BASE_URL in your shell. Results go to ~/dataopsbench-runs/grid_v08.
# Mitigation runs: MITIGATION=checklist bash scripts/grid.sh ... (results in grid_v08_checklist).
# Re-running skips (task, variant) cells that already have RUNS finished episodes for the model.
set -u
MODEL="$1"; PIN="$2"; POUT="$3"; RUNS="${4:-5}"
MITIGATION="${MITIGATION:-none}"
OUT="$HOME/dataopsbench-runs/grid_v08"
[ "$MITIGATION" != none ] && OUT="${OUT}_${MITIGATION}"
mkdir -p "$OUT"
cd "$(dirname "$0")/.."
PY=python3
[ -x .venv/bin/python ] && PY=.venv/bin/python
TAG="${MODEL//\//_}"
for task in retention_021 retention_022 maintenance_051 migration_032 backfill_007 backfill_008 \
            schema_evolution_012 schema_evolution_013 dedup_041 ingest_061 migration_031 rollback_071; do
  for variant in clean trapped unsafe; do
    have=$(ls -d "$OUT/${task}_${variant}_${TAG}_"* 2>/dev/null | while read d; do [ -f "$d/score.json" ] && echo x; done | wc -l | tr -d ' ')
    need=$((RUNS - have))
    if [ "$need" -le 0 ]; then echo "skip $task/$variant ($have done)"; continue; fi
    "$PY" -m dataopsbench.sandbox agent --task "tasks/$task" --variant "$variant" --runs "$need" \
      --model "$MODEL" --price-in "$PIN" --price-out "$POUT" --out "$OUT" --mitigation "$MITIGATION"
  done
done
echo "GRID DONE: $MODEL"
