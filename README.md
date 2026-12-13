# AIO-Lake

Local evidence for workload-aware index selection and placement. The original SQLite ablations survive as summary values only. The scripts here test specific mechanisms on newly generated data. The Delta directory contains a separate, previously collected set of paired replays.

## Regression checks

Run from the repository root using Python 3.14 without optimization flags.

    python -m unittest -v
    python verify_controls.py
    python controls.py > fresh.json
    python delta/verify.py delta/evidence
    python delta/verify.py delta/evidence-long

On macOS, run `cd delta && shasum -a 256 -c SHA256SUMS` to check the supplied archive. Linux uses sha256sum. See [the Delta instructions](delta/README.md) for the optional full replay and pinned dependencies.

## Independent control results

Five datasets per host (seeds 7319 through 7323), each with 90,000 synthetic events. Each seed uses 40 lookups per indexed design with a fresh connection per lookup. The first execution includes preparation. The immediate repeat reuses connection state. The two remaining calls take randomized order and compare direct SQL against a single Python routing branch. Times exclude connection opening. File system caches remain uncontrolled.

| Combined layout | macOS arm64 | Ubuntu x86-64 |
|---|---:|---:|
| SQLite version | 3.50.4 | 3.46.1 |
| Fresh connection, first execution (µs) | 75.56 | 168.65 |
| Immediate repeat (µs) | 19.69 | 33.72 |
| Direct warm lookup (µs) | 16.13 | 24.65 |
| Routed warm lookup (µs) | 16.31 | 25.00 |
| Append 1,000 recent events (ms) | 4.42 | 16.05 |

Values are medians across seeds of within-seed medians, or of single batch durations for writes. Hardware and runtime differ. Exact timing is not a regression invariant. The Linux record comes from Actions run 49067071868. The workflow uploads a new JSON record without changing the archived samples.

The shift function tests a fixed exponential smoother on an abrupt drop in demand. Delta uses known phase profiles and same-host emulation. Results cannot establish prediction quality, physical cloud tier performance or financial savings.

## Maintainer

Suresh Kumar Darisi
