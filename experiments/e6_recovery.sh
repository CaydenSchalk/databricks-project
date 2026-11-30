#!/usr/bin/env bash
# usage: experiments/e6_recovery.sh cores rate kill_after outage
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
N="${1:-4}"; RATE="${2:-2000}"; KILL_AFTER="${3:-45}"; OUTAGE="${4:-30}"
WORK="$ROOT/data/exp/e6"; LOG="$WORK/progress.jsonl"
rm -rf "$WORK"; mkdir -p "$WORK"

setsid scripts/run.sh "$N" -m experiments.e6_recovery run --rate "$RATE" --seconds 600 --log "$LOG" \
  > "$WORK/run1.out" 2>&1 &
PGID=$!
sleep "$KILL_AFTER"
T_KILL=$(date +%s.%N)
kill -9 -- "-$PGID"
echo "killed at $T_KILL after ${KILL_AFTER}s; down for ${OUTAGE}s"
sleep "$OUTAGE"
T_RESTART=$(date +%s.%N)
scripts/run.sh "$N" -m experiments.e6_recovery run --rate "$RATE" --seconds 75 --log "$LOG" > "$WORK/run2.out" 2>&1
scripts/run.sh "$N" -m experiments.e6_recovery verify --rate "$RATE" --log "$LOG" \
  --t-kill "$T_KILL" --t-restart "$T_RESTART" --outage "$OUTAGE"
