#!/usr/bin/env bash
# runs the experiments one at a time, eg experiments/run_all.sh e3 e4 ctl
set -uo pipefail
cd "$(dirname "$0")/.."
R=scripts/run.sh
STEPS=("${@:-e1 e2 e3 e4 e5}"); STEPS=(${STEPS[*]})
mkdir -p logs results
declare -A CSV=([e1]=e1_strong [e2]=e2_weak [e3]=e3_shuffle [e4]=e4_skew [e5]=e5_stream [ctl]=e1_g1_control)
A="results/archive_$(date +%Y%m%d_%H%M%S)"
for s in "${STEPS[@]}"; do
  f="results/${CSV[$s]}.csv"
  if [ -f "$f" ]; then mkdir -p "$A"; mv "$f" "$A"/; echo "archived $f to $A"; fi
done
run() { local n=$1 name=$2; shift 2; echo "[$(date +%T)] $name on $n cores"; $R "$n" "$@" > "logs/${name}_c${n}.log" 2>&1 || echo "  FAILED (see logs/${name}_c${n}.log)"; }
for s in "${STEPS[@]}"; do case $s in
  e1) for n in 1 2 4 8 16; do run $n e1_strong -m experiments.scaling --mode strong --trials 3; done ;;
  e2) for n in 1 2 4 8 16; do run $n e2_weak   -m experiments.scaling --mode weak   --trials 3; done ;;
  ctl)
      [ -f results/e2_g1_control.csv ] && { mkdir -p "$A"; mv results/e2_g1_control.csv "$A"/; }
      ( export SHOPFAST_JVM_OPTS="-XX:+UseG1GC"
        run 1 e1_g1ctl -m experiments.scaling --mode strong --trials 3 --out e1_g1_control.csv
        run 1 e2_g1ctl -m experiments.scaling --mode weak   --trials 3 --out e2_g1_control.csv ) ;;
  e3) run 8 e3_shuffle -m experiments.e3_shuffle --trials 3 ;;
  e4) run 8 e4_skew    -m experiments.e4_skew    --trials 3 ;;
  e5) for n in 2 4 8; do
        run $n e5_noop  -m experiments.e5_stream --sink noop
        run $n e5_merge -m experiments.e5_stream --sink merge
      done ;;
esac; done
echo "[$(date +%T)] done"; ls -l results/*.csv
