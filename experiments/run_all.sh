#!/usr/bin/env bash
# Runs every experiment in order and then builds all plots and tables.
# A failing experiment does not stop the others; everything is logged to experiments/results/run_all.log.
#   caffeinate -i bash experiments/run_all.sh            # full run (several hours)
#   QUICK=1 caffeinate -i bash experiments/run_all.sh    # quick check of the whole chain (~1 h)
set -uo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
LOG=experiments/results/run_all.log
mkdir -p experiments/results
REPS=3; BP_ARGS="--chunks 60"
if [[ "${QUICK:-0}" == "1" ]]; then REPS=1; BP_ARGS="--quick"; fi

run() {
  echo "=== $(date '+%F %T') START $*" | tee -a "$LOG"
  if "$@" 2>&1 | tee -a "$LOG"; then
    echo "=== $(date '+%F %T') OK $*" | tee -a "$LOG"
  else
    echo "=== $(date '+%F %T') FAILED $*" | tee -a "$LOG"
  fi
}

make up 2>&1 | tee -a "$LOG"
run $PY experiments/graph_stats.py --reps "$REPS"
run $PY experiments/duplicates.py --reps "$REPS"
run $PY experiments/reprocessing.py --reps "$REPS"
run $PY experiments/backpressure.py $BP_ARGS --reps "$REPS"
run $PY tools/eval_quality.py
run $PY experiments/plot.py
grep -E "^=== .* (OK|FAILED) " "$LOG" | tail -n 6
echo "Done: experiments/results/tables.md, experiments/results/plots/, log in $LOG"
