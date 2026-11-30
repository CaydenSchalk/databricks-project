# ShopFast

CSCI 4330/6330 final project. A PySpark + Delta Lake prototype of a real-time retail data platform for 500 stores,
plus the scaling experiments for the report. All the data is generated, nothing real.

## what's where

- `shopfast/` the actual pipeline. `generate.py` makes the fake data, `pipeline.py` does bronze/silver/gold,
  `streaming.py` is the structured streaming version, `uc.py` is the version for databricks/unity catalog
- `experiments/` one script per experiment (E1 to E9) plus `plots.py` and `paper_figures.py` for the figures
- `analysis/` the sizing and cost math for parts 1 and 4
- `databricks/` the three notebooks (pipeline, governance, late vendor demo)
- `tests/smoke_test.py` small end to end run that checks the totals line up
- `results/` csvs from my runs and the figures

## setup

You need conda. Everything goes in a local env so no sudo:

```
conda env create -p ./.conda -f environment.yml
```

Delta downloads its jars the first time spark starts.

## running

Run everything through `scripts/run.sh N`, it runs spark as `local[N]` and pins it to N cores with taskset. On my
machine (i9-14900K) it starts at cpu 16 so it only uses the E-cores, change `SHOPFAST_FIRST_CPU` if your cpu is
different.

```
scripts/run.sh 2 tests/smoke_test.py        # about a minute
scripts/generate_all.sh                     # makes the 10M row datasets, about 10 min
experiments/run_all.sh                      # E1 to E5, takes 1.5 to 2 hours
scripts/run.sh 4 -m experiments.e7_bi       # the other ones run the same way
experiments/e6_recovery.sh 4 2000 45 30     # crash test
.conda/bin/python -m experiments.plots
.conda/bin/python -m analysis.sizing
.conda/bin/python -m analysis.perf_calcs
```

## experiments

- E1 strong scaling, 10.2M events on 1 to 16 cores
- E2 weak scaling, 1.25M events per core
- E3 shuffle partitions from 16 to 2000
- E4 skew, one store with 20x the traffic, plain join vs AQE vs salting vs broadcast
- E5 streaming, raise the input rate until it can't keep up (noop sink and delta merge sink)
- E6 kill -9 the streaming job and restart it from the checkpoint
- E7 BI queries over 90 days of gold
- E8 fraud alert latency
- E9 late vendor records going through the reconciliation merge

Some numbers from my runs: 7.99x speedup on 16 cores, the hot store makes one task 6.5x slower than the median
(AQE brings it to 1.6x), the merge sink handles 40k rows/s within 5 s on 4 or 8 cores, and after the crash test
the totals matched a recomputation exactly.

Every run checks that silver has one row per event_id, that nothing got lost between bronze and
silver/quarantine, and that gold adds up to silver to the cent.

## databricks

Upload the code and notebooks, then run the notebooks in order (01, 02, 03). They make a `workspace.shopfast`
schema.

```
databricks workspace import-dir shopfast /Workspace/Users/<you>/shopfast/shopfast --overwrite
databricks workspace import-dir databricks /Workspace/Users/<you>/shopfast/databricks --overwrite
```

Serverless doesn't let you pick the core count so the scaling experiments only run locally.
