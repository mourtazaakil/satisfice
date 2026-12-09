#!/usr/bin/env bash
# Runs every scenario x condition x model REPEATS times, from any directory. Resumable: labels are deterministic and a
# run whose meta.json records an exit_code (it finished or timed out) is skipped; an interrupted run is redone in
# place. Repeats are the outer loop, so a partial campaign covers the matrix evenly. Runs go to RUNS_DIR (bench/runs).
#
#   MODELS="opencode-go/deepseek-v4.1-flash opencode-go/glm-5.3-flash" REPEATS=2 bench/campaign.sh
set -euo pipefail

bench=$(cd "$(dirname "$0")" && pwd)
: "${SCENARIOS:=$(python3 -c 'import json, sys; print(*json.load(open(sys.argv[1])))' "$bench/scenarios.json")}"
: "${CONDITIONS:=raw raw-skill raw-recipes expert expert-decision}"
: "${MODELS:=opencode-go/deepseek-v4.1-flash}"
: "${REPEATS:=3}"
# Above 3 concurrent runs the Airflow webserver of the local stack saturates: tool calls fail and runs become INFRA.
: "${PARALLEL:=3}"
: "${RUNS_DIR:=$bench/runs}"

# shellcheck disable=SC2016 # the arguments expand in the inner shell, one run per line of xargs
for repeat in $(seq "$REPEATS"); do
  for model in $MODELS; do
    for scenario in $SCENARIOS; do
      for condition in $CONDITIONS; do
        label="$scenario.$condition.${model##*/}.$repeat"
        grep -qs '"exit_code"' "$RUNS_DIR/$label/meta.json" || echo "$scenario $condition $model $label"
      done
    done
  done
done | xargs -P "$PARALLEL" -L 1 \
  bash -c 'uv run --project "$0" "$0/bench/run.py" "$2" "$3" --model "$4" --label "$5" --runs-dir "$1"' "${bench%/*}" "$RUNS_DIR"
