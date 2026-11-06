# Experiments

The course asks Wide projects to *"analyze performance across multiple workloads or scenarios"* using measures such as throughput, latency or resource use. Each configuration is run 3 times, and we report the mean and spread.

| # | Question | Workloads / scenarios | Measures |
| --- | --- | --- | --- |
| E1 | How does the Spark pipeline scale with data size? | 1, 7, 14, 24 days | runtime, events/s |
| E2 | How does it scale with more workers? | 1, 2, 4 EMR core nodes (and local cores) | runtime, speedup |
| E3 | Is Spark worth it compared with one machine? | `baseline_python.py` vs Spark, same days | runtime |
| E4 | Design choice: spread snapshots over more partitions in job 01? | `--partitions 0` (one task per day) vs 32 | runtime |
| E5 | Is the app fast enough? | 1, 10, 50 concurrent users; with/without index | search latency p50/p95, searches/s |

Where results are stored:

- `results.csv`: every Spark run, local and on EMR (one row per job). Local runs append
  automatically. EMR runs are copied from the step logs in S3 with
  `python cloud/collect_timings.py <bucket> <cluster-id>`.
- `e5_results.csv`: E5, written by `e5_app_latency.py`.

## Results so far

**Cloud = local.** On EMR (2 × m5.xlarge, 2026-11-06) the pipeline produced exactly the same
tables as the local run: 27,614,731 observations, 26,633,586 stop events and 2,973,389 departures.
(The first local 01 row in `results.csv` says 27,668,845 because it also counted a half-finished
2026-09-28 partition that was deleted afterwards. That partition is no longer in the data.)

**E5 (local laptop, mean of 3 runs):**

| Users at once | With index p50 / p95 | Without index p50 / p95 |
| --- | --- | --- |
| 1 | 7 / 7 ms | 80 / 85 ms |
| 10 | 20 / 29 ms | 215 / 470 ms |
| 50 | 100 / 150 ms | 1,570 / 2,200 ms |

Throughput: about 470 searches/s with the index, 33 without. Each search includes opening a new
database connection, as the app does; a connection pool would be the next improvement.

## Data-quality numbers for the report

From the first validated day (2026-09-14, teammate's audit):

- 34,848 scheduled trips. 96% had at least one observation, and 94% of scheduled passenger events were observed.
- 168 cases where observed times go backwards along a trip (132 trips, 0.4%). Planned rule in `02_stop_events`: drop such trips.
- The calculated delay always matched the delay reported by the feed.

Baseline (2026-09-15, one laptop): 6,024 snapshots -> 1,187,611 stop events in ~500 s. Median delay is +68 s.
