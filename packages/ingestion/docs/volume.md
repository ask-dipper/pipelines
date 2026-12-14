# Rehearse a busy interval offline

Run from the repository root after building the ingestion check image from
this checkout (`scripts/platform local check ingestion`). No account, warehouse
or source settings are needed. The temporary files disappear with the container.

```sh
docker run --rm --network none --cpus 2 --memory 3g \
  -e DESTINATION__DUCKDB__CREDENTIALS__GLOBAL_CONFIG='{"threads":1}' \
  --entrypoint python analytics-ingestion-check:local \
  -m rehearsals.volume --units 100
```

Use `--units 5` for a quick comparison, or add `--workload events`,
`--workload orders` or `--workload keys` to isolate one. The
[runner](../rehearsals/volume.py) doubles the units, not the concurrency.
It runs three pairs per size, reversing the second pair, in fresh processes
with an eight-minute timeout per process. It aborts if a sample exceeds
2 GiB of working files. Check the exit status, not just the number of lines.
Each JSON line includes every step's requests, processed rows and
[phase timings](../README.md#reading-a-load-attempt). A correctness failure
stops the comparison. This is not a CI time limit.

## Workloads and checks

[Fixture generator](../tests/volume.py), seed 451. The transports serve
synthetic data; the connectors and local dlt writes are real. The baseline
flushes conversion profiles at every events page, using the same code and
input as the candidate otherwise. Orders and key listings are controls, not
different algorithms. Windows are UTC with exclusive ends.

- **Events:** 2026-11-10 07:00 to 2026-11-11 07:00. At 1× each of four
  passes processes 100,000 events with a 256-character property, 100
  attributions and 100 profiles. At 2× all three counts double. Each pass
  reads 100 or 200 event pages exactly once; profile requests fall from
  **100 to 1** or **200 to 2**. The conversion on each page links an event,
  an attribution and a profile. The corrected first value is 9.25, not 8.75.
- **Orders:** 2026-10-01 00:00 to 01:00. Each pass processes 10,000 or
  20,000 orders. Every fiftieth has nine lines before correction, the
  others one to three. Every tenth has a refund. The first order changes
  amount and loses one line. At 1× the fixture records 203 order page
  requests and 200 each for lines, extras and refund children. At 2×
  those counts are 403 and 400 each.
- **Keys:** same window as events. Seed 100,000 / 200,000 profiles via
  100 / 200 events pages and 1,000 / 2,000 profile requests. List every
  ID, then return a malformed second page. The failed extraction has two
  requests, no completed row count, and changes neither the list nor
  the profiles. Only a complete repair can remove every seventh ID.
  Repair and replay both list 85,714 / 171,428 keys with 1,000 / 2,000
  requests apiece. Listing is not conversion lookup.

For events and orders compare first load, overlap, correction and a clean
rebuild against the same expected rows. Compare multisets both ways,
including multiplicity, parent and child IDs, quantities, exact values,
refunds and links. The [small regressions](../tests/test_volume.py) also
check that dropping a child or changing one amount fails. Each success
reports the requested end. No direct source call publishes coverage.
For caller-owned progress see [the restart study](replay-studies.md#a-busy-klaviyo-day).

## Local paired results

Scale changes on base `62089641`, Linux arm64 ingestion check image
`3a887bbea568` with the worktree's packages, tests and rehearsal mounted
read-only. Python 3.12, dlt 1.31, DuckDB 1.5.6, one worker, one DuckDB
thread, temporary container storage, 2 CPUs, 3 GiB memory. A five-unit
comparison preceded the full run. The host also ran local development
services and tests; there was no dedicated hardware or simulated API latency.
Each cell is the median (minimum–maximum) of three samples. “Test” is the
candidate; 1× is 100 units and 2× is 200.

Elapsed includes setup, local reads, writes, validation and rebuilds.
Peak resident memory (RSS) includes fixtures, dlt and comparison sets.
Working bytes include the database and all state, sampled every 50 ms,
not a bound on transient files. Short-lived files can disappear between
samples, so the observed peak can fall with a larger workload.

| Workload | Whole trial (s) | Peak RSS (MiB) | Working files (MiB) |
| --- | ---: | ---: | ---: |
| events 1× base | 47.3 (47.1–49.3) | 725 (723–734) | 52.7 (52.2–54.7) |
| events 1× test | 43.6 (42.0–45.3) | 734 (723–735) | 55.2 (51.7–55.7) |
| events 2× base | 101.6 (94.0–116.2) | 810 (806–813) | 39.0 (32.8–39.2) |
| events 2× test | 96.6 (89.0–155.7) | 795 (794–797) | 32.7 (32.5–37.0) |
| orders 1× base | 51.0 (48.7–68.2) | 1689 (1675–1703) | 41.0 (39.0–43.3) |
| orders 1× test | 47.7 (45.5–62.9) | 1691 (1690–1732) | 41.5 (41.0–43.0) |
| orders 2× base | 104.5 (104.3–139.1) | 3024 (3013–3030) | 70.4 (69.7–73.2) |
| orders 2× test | 115.0 (107.3–120.5) | 3011 (2996–3024) | 70.9 (69.2–73.4) |
| keys 1× base | 42.8 (42.4–44.5) | 1267 (1260–1272) | 14.1 (13.4–14.2) |
| keys 1× test | 42.1 (42.1–46.6) | 1266 (1259–1269) | 13.9 (13.6–14.4) |
| keys 2× base | 95.3 (95.0–114.3) | 1386 (1378–1399) | 16.6 (16.4–17.3) |
| keys 2× test | 98.0 (90.2–118.5) | 1385 (1377–1404) | 16.1 (15.9–16.1) |

First load, or the first complete ID listing after seeding, in seconds.
Order setup builds the in-memory transport before the read. Other pages
are generated during extraction; their separate setup time is unknown.
No pre-existing package needed recovery in these trials. A dash is not
a measured zero. Loader total includes steps outside the three dlt phases.

| Workload | Setup | Extract | Normalize | Destination | Loader total |
| --- | ---: | ---: | ---: | ---: | ---: |
| events 1× base | — | 4.93 (4.80–5.67) | 2.37 (2.18–2.46) | 3.58 (3.50–3.70) | 11.06 (10.62–11.98) |
| events 1× test | — | 4.50 (4.38–4.54) | 2.64 (2.31–2.77) | 3.52 (3.51–3.52) | 10.84 (10.38–10.97) |
| events 2× base | — | 11.21 (9.99–12.14) | 4.83 (4.47–4.86) | 7.06 (6.29–7.57) | 23.81 (20.89–24.23) |
| events 2× test | — | 9.77 (9.46–11.72) | 5.30 (4.80–6.98) | 7.57 (6.79–9.97) | 22.32 (21.69–28.92) |
| orders 1× base | 0.24 (0.24–0.27) | 5.35 (5.02–6.14) | 1.84 (1.76–2.32) | 4.85 (4.40–7.26) | 11.88 (11.82–16.03) |
| orders 1× test | 0.19 (0.19–0.31) | 4.50 (4.27–6.42) | 2.04 (1.72–2.17) | 4.47 (4.40–6.12) | 11.13 (10.84–14.96) |
| orders 2× base | 0.37 (0.36–0.44) | 13.05 (12.94–21.63) | 3.35 (3.34–3.96) | 7.85 (7.70–10.37) | 24.36 (24.31–36.24) |
| orders 2× test | 0.38 (0.34–0.45) | 12.84 (12.68–14.62) | 3.60 (3.35–4.17) | 8.40 (7.89–8.54) | 25.21 (24.14–27.47) |
| keys 1× base | — | 7.14 (7.10–8.07) | 0.60 (0.59–0.62) | 1.15 (1.15–1.17) | 9.00 (8.95–9.96) |
| keys 1× test | — | 7.10 (7.05–7.53) | 0.62 (0.58–0.69) | 1.20 (1.17–1.25) | 8.97 (8.96–9.61) |
| keys 2× base | — | 16.96 (15.79–17.71) | 1.33 (1.29–1.44) | 2.53 (2.52–2.67) | 21.16 (19.75–21.60) |
| keys 2× test | — | 15.69 (15.20–19.37) | 1.27 (1.18–1.45) | 2.50 (2.44–2.70) | 19.43 (19.06–23.64) |

Interrupted listing and subsequent loads, in seconds. The failure stops
before normalization or destination load; neither phase has a duration.

| Workload | Truncated | Repair | Replay |
| --- | ---: | ---: | ---: |
| keys 1× base | 0.07 (0.06–0.10) | 8.75 (8.48–8.96) | 8.66 (8.66–8.91) |
| keys 1× test | 0.06 (0.06–0.06) | 8.53 (8.33–9.96) | 8.40 (8.38–8.71) |
| keys 2× base | 0.07 (0.07–0.12) | 18.90 (18.29–23.00) | 19.35 (17.80–27.46) |
| keys 2× test | 0.07 (0.07–0.09) | 21.59 (17.59–22.49) | 22.90 (18.51–24.66) |

The reliable improvement is fewer profile calls, not a promised speedup.
Extracting pages and writing nested orders take most of the time. At 2×
orders the process approaches the memory limit; the fixture and equality
checks themselves grow with row count. Do not extrapolate to a bigger
worker count, provider throughput, a serving warehouse or billing.

## Process interruption

Run `pytest -n 0 --log-cli-level=INFO tests/test_load_interruptions.py`
in the check image. A child exits at a package boundary, not on a timer.
One local run recorded these job payloads (files / bytes). Counts exclude
metadata. Byte sizes vary with generated IDs.

| Stop | Before reopening | Committed rows before recovery | After reopening |
| --- | --- | --- | --- |
| Before extract publication, twice | 2 / 231 each time | Seed only | No payload; seed only |
| During the final extract schema save | 2 / 231 | Seed only | No payload; seed only |
| Before normalized package publication | 2 / 231 extracted and 3 / 596 new | Seed only | No payload; A committed |
| After normalized publication, before removing the extract | 2 / 231 extracted and 3 / 599 normalized | Seed only | No payload; A committed |
| During extract deletion, then again during cleanup | 2 / 231 extracted and 3 / 597 normalized at both stops | Seed only | No payload; A committed |
| After commit, before acknowledgement | 4 / 2,396 loaded | Seed and A merged | No payload; A committed |

Separate stops while deleting an empty merge (zero job files) leave the seed
intact and allow the next nonempty window. Stopping during cleanup of
unpublished scratch leaves two job files until the next reopening, then none.
Unverified files and nonempty extracts missing their schema stay on disk.

Coverage stays at the seed cutoff in every case until the caller confirms
A. Replaying A, then overlapping B twice, leaves orders 1, 2 and 3 with
amounts 2.50, 6.50 and 1.20, children a, c and d and replacement snapshot
2 and 3, exactly as in the uninterrupted control.
