# Experiments

The course asks Wide projects to *"analyze performance across multiple workloads or scenarios"* using measures such as throughput, latency or resource use. Every experiment writes rows to `results.csv`. Each configuration is run 3 times, and we report the mean and spread.

| # | Question | Workloads / scenarios | Measures |
| --- | --- | --- | --- |
| E1 | How does the Spark pipeline scale with data size? | 1, 7, 14, 26 days | runtime, events/s |
| E2 | How does it scale with more workers? | 1, 2, 4, 8 cores (or cluster nodes) | runtime, speedup |
| E3 | Is Spark worth it compared with one machine? | `baseline_python.py` vs Spark, same days | runtime |
| E4 | Does a broadcast join beat a shuffle join for the timetable? | broadcast on/off | runtime, shuffle bytes (Spark UI) |
| E5 | Is the app fast enough? | 1, 10, 50 concurrent users; with/without index | query latency p50/p95 |

## Data-quality numbers for the report

From the first validated day (2026-09-14, teammate's audit):

- 34,848 scheduled trips. 96% had at least one observation, and 94% of scheduled passenger events were observed.
- 168 cases where observed times go backwards along a trip (132 trips, 0.4%). Planned rule in `02_stop_events`: drop such trips.
- The calculated delay always matched the delay reported by the feed.

Baseline (2026-09-15, one laptop): 6,024 snapshots -> 1,187,611 stop events in ~500 s. Median delay is +68 s.
