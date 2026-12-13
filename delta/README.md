# AIO-Lake evaluation artifact

This package reproduces the single-host, read-only Delta Lake evaluation. It contains the controller, replay harness, pinned Python dependencies, raw measurements, an aggregate summary, and a consistency checker.

## Run the evaluation

Use CPython 3.14 and a local environment that permits opening an HTTP socket on loopback. The run starts a new Moto S3-compatible service and a new Python process for each trial. It contacts no AWS account. The tested environment is recorded in `evidence/environment.json`. Start from this directory.

```bash
python3.14 -m venv .venv
. .venv/bin/activate
pip install -r requirements-lock.txt
curl -L --fail https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet -o taxi.parquet
python benchmark.py --input taxi.parquet --output reproduced --trials 5
python benchmark.py --input taxi.parquet --output reproduced-long --trials 5 --load-multiplier 4
python verify.py evidence
python verify.py evidence-long
python verify.py reproduced
python verify.py reproduced-long
```

Choose a new output directory for each run. Compare the downloaded file's SHA-256 with the value in `evidence/environment.json` before comparing runs. End-to-end timing and policy choices may vary with scheduling and measured calibration. The trace given the same seed, filtered dataset, and reference answers can be checked independently of timing.

The [NYC Taxi and Limousine Commission trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) provides the input. This package includes derived query counts and sums and omits the raw trip file. Each run projects three columns into eight immutable Delta tables and obtains the active Parquet files through the Delta log.

## Evidence files

`evidence/` holds the 150-query workload per policy. `evidence-long/` holds
the 600-query sensitivity experiment. Each contains five independently
restarted, paired trials and uses the file structure below.

- `evidence/environment.json` records runtime versions, platform, trial seeds, and the dataset checksum.
- `evidence/trial-*/calibration.json` records three calibration blocks for each shard and access state, sidecar build measurements, and verified copy measurements in both directions. Access states are stored in the order recorded in `states`. Within each block queries are zone 2, zone 161, and a whole-shard aggregate. Tuples store the result, elapsed seconds, delivered bytes, and HTTP range GET count.
- `evidence/trial-*/trial.jsonl` records each policy decision and replay. Per-query data include shard, zone or null for a scan, elapsed seconds, delivered bytes, range GETs, and exact count/sum. Per-phase data include chosen shard states, estimated gain, decision time, transition time, and individual migration and build events.
- `evidence/summary.json` records per-trial statistics and their medians. Case `fault` measures post-publication rollback and revalidation, outside the policy totals.
- `verify.py` checks completeness, paired trace and result equality, budgets, correspondence between state changes and operation logs, rollback records, and summary values. The benchmark also checks against a full-scan oracle and validates Delta snapshots as it runs.

## Scope

The cold path uses HTTP range requests against a same-host emulator. The hot path uses the local filesystem. The experiment measures physical copies of transaction logs and Parquet files, byte and request counts, transition elapsed time, and read-only index construction. Controller weights are experimental. Cloud pricing, distributed contention, multi-writer semantics, and maintenance under concurrent updates require another deployment and workload. The supplied failure test exercises automatic exception rollback after tentative publication. A process kill, host crash, or partial failure during post-commit source cleanup lies outside that test.
