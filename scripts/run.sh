#!/usr/bin/env bash
# usage: scripts/run.sh N -m some.module args
# pins spark to N e-cores starting at cpu 16 so it stays off the gpu job
set -euo pipefail

N="$1"; shift
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
FIRST="${SHOPFAST_FIRST_CPU:-16}"
LAST=$((FIRST + N - 1))
MAXCPU=$(($(nproc --all) - 1))
if [ "$LAST" -gt "$MAXCPU" ]; then
  echo "run.sh: cannot pin $N cores starting at CPU $FIRST (max CPU $MAXCPU)" >&2
  exit 1
fi

export SHOPFAST_CORES="$N"
export CUDA_VISIBLE_DEVICES=""
export TZ=UTC
export JAVA_HOME="$ROOT/.conda/lib/jvm"
export PATH="$ROOT/.conda/bin:$PATH"
export PYSPARK_PYTHON="$ROOT/.conda/bin/python"
export PYSPARK_DRIVER_PYTHON="$ROOT/.conda/bin/python"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"

cd "$ROOT"
exec taskset -c "$FIRST-$LAST" nice -n 5 "$ROOT/.conda/bin/python" "$@"
