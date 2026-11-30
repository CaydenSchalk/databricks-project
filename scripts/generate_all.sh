#!/usr/bin/env bash
# makes all the datasets, takes like 10 min
set -euo pipefail
cd "$(dirname "$0")/.."
G="scripts/run.sh ${GEN_CORES:-16} -m shopfast.generate"
$G --rows 10000000 --hot-factor 20 --out data/landing/main_10m --with-sensors
$G --rows 10000000 --hot-factor 1  --out data/landing/noskew_10m
for n in 1 2 4 16; do
  $G --rows $((1250000 * n)) --hot-factor 20 --out data/landing/weak_${n}x
done
ln -sfn main_10m data/landing/weak_8x
du -sh data/landing/*
