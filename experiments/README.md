# Experiments

The course asks Wide projects to *"analyze performance across multiple workloads or scenarios"* using measures such as throughput, latency or resource use. Each configuration is run 3 times, and we report the mean and spread.

| # | Question | Workloads / scenarios | Measures |
| --- | --- | --- | --- |
| E1 | How does the Spark pipeline scale with data size? | 1, 7, 14, 24 days | runtime, events/s |
| E2 | How does it scale with more workers? | 1, 2 EMR core nodes; 1, 2, 4, 8, 16 local cores | runtime, speedup |
| E3 | Is Spark worth it compared with one machine? | `baseline_python.py` vs Spark, same days | runtime |
| E4 | Design choice: spread snapshots over more partitions in job 01? | `--partitions 0` (one task per day) vs 32 | runtime |
| E5 | Is the app fast enough? | 1, 10, 50 concurrent users; with/without index | search latency p50/p95, searches/s |

Where results are stored:

- `results.csv`: every Spark run, local and on EMR (one row per job). Local runs append
  automatically. EMR runs are copied from the step logs in S3 with
  `python cloud/collect_timings.py <bucket> <cluster-id>`.
- `e5_results.csv`: E5, written by `e5_app_latency.py`.
- `charts/`: the charts below, drawn by `make_charts.py`.

Rows labelled `(machine busy)`, `(power saving mode)` or `(before restart)` in `results.csv` were
measured while the computer was in use or in another power mode. They are kept for transparency
but are not part of the results.

## Results

**Cloud = local.** On EMR (2 × m5.xlarge, 2026-11-06) the pipeline produced exactly the same
tables as the local run: 27,614,731 observations, 26,633,586 stop events and 2,973,389 departures.
(The first local 01 row in `results.csv` says 27,668,845 because it also counted a half-finished
2026-09-28 partition that was deleted afterwards. That partition is no longer in the data.)

**E1, data size (local, 16 cores, `--partitions 0`). Mean of 3 runs, (fastest–slowest) in seconds:**

| Days | Rows from job 01 | 01 parse | 02 stop events | 03 aggregate | Total | Rows/s in job 01 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,196,156 | 360 (355–366) | 48 (47–49) | 33 (33–33) | 441 | 3,300 |
| 7 | 7,671,935 | 516 (492–561) | 92 (85–102) | 54 (51–57) | 661 | 14,900 |
| 14 | 15,932,354 | 814 (755–914) | 136 (129–151) | 84 (78–95) | 1,035 | 19,600 |
| 24 | 27,614,731 | 1,570 (1,466–1,690) | 270 (259–288) | 134 (127–142) | 1,975 | 17,600 |

Job 01 is about 80% of the runtime. With one task per day, a single day uses only one core, which
is why rows/s rises up to 14 days and drops at 24, when there are more days than cores. In the
third round, job 01 on 7, 14 and 24 days was 12–20% slower than in the first two. The computer was
in light use (editor and browser) during that round, so the spread is larger there. All rounds
produced identical row counts.

![E1](charts/e1_data_size.png)

**E2, workers (job 01, one day, `--partitions 32`). Mean of 3 runs:**

| Local cores | 1 | 2 | 4 | 8 | 16 |
| --- | --- | --- | --- | --- | --- |
| Runtime (s) | 337 | 189 | 122 | 92 | 87 |
| Speedup | 1.0× | 1.8× | 2.8× | 3.7× | 3.9× |

On EMR (m5.xlarge, 4 vCPU per worker) 1 worker took 427 s and 2 workers 248 s, a speedup of 1.7×.
Larger clusters could not be measured because the Learner Lab terminates clusters of 5 instances
(see `cloud/README.md`). The curve flattens after 8 cores. This matches Amdahl's law: unpacking
the day's archive is one serial task, and the 16-core result implies a serial share of about 20%.

![E2](charts/e2_speedup.png)

**E3, Spark vs one Python process (one day, raw to silver).** The Python baseline took 351 s (mean
of 3 runs, 343–362). Spark on 16 cores took about 137 s (job 01 with 32 partitions, 88 s, plus job
02, 48 s), so about 2.6× faster. Job 02 was timed on the neighbouring day (2026-09-14), so the
comparison is approximate. Python reads only that day's archive and misses some night trips.

![E3](charts/e3_baseline.png)

**E4, partitions in job 01 (one day, 16 cores, mean of 4 runs).** One task per day took 353 s
(343–360) and 32 partitions took 88 s (87–91), which is 4.0× faster.

![E4](charts/e4_partitions.png)

**E5, app latency (local, mean of 3 runs):**

| Users at once | With index p50 / p95 | Without index p50 / p95 |
| --- | --- | --- |
| 1 | 7 / 13 ms | 80 / 87 ms |
| 10 | 20 / 32 ms | 215 / 472 ms |
| 50 | 85 / 142 ms | 1,568 / 2,183 ms |

Throughput at 10–50 users: about 470 searches/s with the index, about 35 without. With the index
at 50 users, the first of the three runs was faster than the other two (p50 48 ms vs 103 and
106 ms). Each search includes opening a new database connection, as the app does; a connection
pool would be the next improvement.

![E5](charts/e5_latency.png)

## Data-quality numbers for the report

From the first validated day (2026-09-14, teammate's audit):

- 34,848 scheduled trips. 96% had at least one observation, and 94% of scheduled passenger events were observed.
- 168 cases where observed times go backwards along a trip (132 trips, 0.4%). Planned rule in `02_stop_events`: drop such trips.
- The calculated delay always matched the delay reported by the feed.

Baseline (2026-09-15, one laptop): 6,024 snapshots -> 1,187,611 stop events in ~500 s. Median delay is +68 s.
