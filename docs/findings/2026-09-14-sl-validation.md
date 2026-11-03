# First SL service-day validation

This is a data-ingestion and quality-validation milestone, not an estimate of
long-term transport reliability. Results refer to service date **2026-09-14**
and quality policy **observation-quality-v1**.

## Scope and inputs

- Operator: SL, including bus, metro, rail, tram/light rail and ferry services
  present in the static timetable. "Rail" follows the source route type; it
  is not an independently classified transport category.
- Historical timetable: KoDa static GTFS for 2026-09-14.
- Realtime: the full 2026-09-14 TripUpdates archive plus 2026-09-15 archive
  hours 00 through 06. The timetable includes services until approximately
  05:58 the next morning; the extra hours avoid a midnight cutoff.
- 7,795 snapshot files, of which 2,035 were identical payloads and skipped.
- Actual feed timestamp span: 2026-09-13 22:00:03 UTC through
  2026-09-15 04:59:29 UTC. The largest feed gap during scheduled service was
  49 seconds; no expected passenger events fell outside this span.

Raw archives, derived datasets, API keys and the Python environment are not
committed. Generated coverage and quality JSON reports record source SHA-256
hashes. Reruns should compare those hashes before assuming identical inputs.

## Definitions

A candidate observation must have explicitly present `uncertainty=0`, an
absolute event timestamp no later than the feed and available trip-update
timestamps, and a matching scheduled trip/stop on the stated active service
date. Missing uncertainty is unknown, not zero. The newest qualifying event
is retained for each service date, trip, stop sequence and event type.

The coverage denominator contains all timed, passenger-relevant events on
active, non-frequency scheduled trips. No-drop-off arrivals and no-pickup
departures are excluded. Arrivals and departures are separate events.
Conditional pickup/drop-off events are included. Times use the agency
timezone and GTFS service-day rules, including times beyond 24:00.

Trip coverage means at least one qualifying passenger event was observed;
it does not mean every stop of that trip was observed. Missing observations
are not assumed to be cancellations or on-time services.

## Measured coverage

| Measure | Result |
| --- | ---: |
| Active scheduled trips | 34,848 |
| Trips with at least one candidate passenger observation | 33,549 (96.27%) |
| Scheduled passenger events | 1,282,938 |
| Candidate passenger observations | 1,206,001 (94.00%) |
| Passenger events missing observations | 76,937 |
| Matched observations including non-passenger events | 1,246,575 |

| Transport type | Scheduled passenger events | Coverage before quality filtering | Coverage after quality filtering |
| --- | ---: | ---: | ---: |
| Bus / coach | 1,130,259 | 94.30% | 94.04% |
| Ferry / water transport | 5,741 | 79.20% | 79.20% |
| Metro | 81,648 | 96.24% | 96.24% |
| Rail | 20,522 | 97.32% | 97.32% |
| Tram / light rail | 44,768 | 82.74% | 80.44% |

Of the 1,299 scheduled trips with no qualifying passenger observations,
1,276 were not seen in the feed, 21 were present without qualifying
observations, and 2 had cancellation messages without observations. These
are evidence categories, not reconstructed final operating statuses.
There were 36 routes with zero candidate event coverage on this date.

## Finding: matching reported delays is not enough

Every matched observation's calculated delay agreed with the supplied feed
delay, yet the observation sequence contained **168 backward time transitions
across 132 trips**. In 126 transitions the reversal exceeded one minute.

For example, bus trip `14010000702283530` on route 74 had a departure from
stop sequence 2 at 17:52:58 Stockholm time, followed by an arrival at sequence
3 timestamped 16:17:57. The arrival's original protobuf record explicitly
reported zero uncertainty and a delay of -5,839 seconds. This spot check
confirms the suspicious arrival timestamp is present in the source feed;
it does not establish the correct replacement time.

This motivates chronology checks in addition to identifier matching and
delay arithmetic. Source consistency is not independent proof of actual
arrival/departure time.

## Quality-policy decisions and impact

- Quarantine the whole service-date trip when its observed times run
  backwards along the stop sequence. This conservative rule avoids choosing
  which member of a conflicting pair is wrong. Equal timestamps are allowed;
  even a one-second reversal triggers quarantine.
- Quarantine individual events with invalid timestamp/uncertainty values,
  future observations or inconsistent delay arithmetic.
- Flag delays below -900 or above 1,800 seconds for review, but do not exclude
  events solely for being very early or late. Excluding large delays would
  bias later reliability estimates.
- Retain and label approximate timetable times and disagreements with the
  optional realtime delay. Absolute event time takes precedence under GTFS.
- Preserve original values and all flags in the labelled dataset.

The policy quarantines **4,020 passenger events** from the 132 affected trips:
92 bus trips and 40 tram/light-rail trips. No events additionally failed the
timestamp, uncertainty or delay-arithmetic checks in this input.

**1,201,981 passenger events remain eligible**, giving **93.69% coverage**.
The full scheduled denominator stays unchanged:

```text
1,282,938 scheduled = 1,201,981 accepted + 4,020 quarantined + 76,937 missing
```

Of 203 extreme-delay passenger events, 149 remain eligible with warning
flags; 54 are quarantined because of chronology conflicts on their trips.
Among accepted events, 891,326 have approximate scheduled times and 310,655
have explicit timing-point times. These categories should remain visible
in future analyses.

## Reproduce and validate

From the repository root in PowerShell, with the virtual environment and
dependencies installed and a KoDa key in the ignored `.env` file:

```powershell
.\.venv\Scripts\python.exe -m ingest.coverage_report --date 2026-09-14 --download
.\.venv\Scripts\python.exe -m ingest.quality_filter --date 2026-09-14
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

Omit `--download` once the required archives are available. The coverage
workflow is a local single-day audit, with in-memory deduplication and
temporary archive extraction, not the planned distributed Spark pipeline.

The milestone passes **55 offline automated tests**, including overnight/DST
conversion, explicit uncertainty handling, duplicate snapshots, repeated
stops, active service calendars, terminal-event denominators, cancellation
evidence, chronology conflicts, quality-rule boundaries and an end-to-end
small fixture. Real-data checks additionally confirmed original values were
preserved, eligible-table flags were consistent, source hashes matched, and
trip/mode/route/stop counts reconciled to the scheduled totals.

Validated on Windows with Python 3.15.2 and these relevant package versions:
requests 2.34.2, python-dotenv 1.2.4, py7zr 1.1.4,
gtfs-realtime-bindings 3.0.0, pyarrow 26.0.0, pandas 3.1.0 and tzdata 2026.6.
The current requirements file is not pinned, so later installations may differ.

## Limits and next work

One service day cannot support claims about weekday reliability over months.
Broad timestamp coverage does not guarantee complete coverage of every route.
Frequency-based and modified trips are not supported by this prototype.
Trip-wide quarantine can remove valid neighbouring events and cause selection
bias. Passing quality checks is not ground-truth verification.

Next, validate the rules across several dates, investigate routes with weak
coverage, and define how missing/quarantined outcomes and approximate timing
points appear alongside reliability estimates. Then implement and benchmark
the distributed pipeline, database aggregation and app.

## References

- [KoDa data and API](https://www.trafiklab.se/api/our-apis/koda/)
- [GTFS Realtime reference](https://gtfs.org/documentation/realtime/reference/)
- [GTFS Schedule reference](https://gtfs.org/documentation/schedule/reference/)
- [Extended route types](https://developers.google.com/transit/gtfs/reference/extended-route-types)
