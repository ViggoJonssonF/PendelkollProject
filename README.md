# Pendelkoll

**Which departure should I actually take?** Pendelkoll aims to use months of historical real-time data from Stockholm public transport (SL) to estimate how reliable each departure is. An illustrative future result is *"With the 08:12 you arrive on time 87% of weekdays."* This is not a measured result from the current prototype.

Course project for COMP4651 Cloud Computing & Big Data Systems, HKUST, Fall 2026 (Wide track).

## Current status

The local Python prototype downloads KoDa data, matches observations to the
timetable, audits coverage, and applies versioned quality flags. It has been
validated on one SL service day, including overnight trips. The distributed
Spark pipeline, PostgreSQL aggregation, Streamlit app and multi-week reliability
estimates are not implemented yet.

See [the first-day findings](docs/findings/2026-09-14-sl-validation.md) for
measured results, filtering decisions, limitations and reproduction commands.

## Planned architecture

```
KoDa (historical GTFS-RT, CC0)  ->  Spark  ->  PostgreSQL  ->  Streamlit
   raw archives (7z)              raw -> bronze -> silver -> gold     app
```

| Layer | Content | Format |
| --- | --- | --- |
| raw | KoDa archives as downloaded + static GTFS per date | 7z, txt |
| bronze | One row per stop-time update per snapshot | Parquet |
| silver | One row per trip and stop: planned vs observed time | Parquet |
| gold | Reliability stats per departure and day type | PostgreSQL |

Observed times come from GTFS-RT stop-time updates with `uncertainty = 0`. Covers SL commuter rail, metro, tram and bus.

## Repository layout

| Folder | Purpose |
| --- | --- |
| `ingest/` | Download KoDa archives and static GTFS into `data/raw/` |
| `spark_jobs/` | `01_parse` (raw -> bronze), `02_stop_events` (-> silver), `03_aggregate` (-> gold) |
| `db/` | PostgreSQL schema |
| `app/` | Streamlit app; all SQL lives in `queries.py` |
| `experiments/` | Scalability, latency and data-quality experiments + `results.csv` |
| `data/` | Local data, not committed |

## Getting started

```bash
cp .env.example .env        # add your Trafiklab keys
pip install -r requirements.txt
```

### Download a first sample (Windows PowerShell)

Set `TRAFIKLAB_KODA_KEY` in `.env`. KoDa supplies both the historical
TripUpdates and the matching historical timetable, so a separate
`TRAFIKLAB_GTFS_STATIC_KEY` is not needed for this download.

From the repository root, run:

```powershell
.\.venv\Scripts\python.exe ingest/download_sample.py --date 2026-09-14 --hour 8
```

This downloads one archive hour of SL TripUpdates and the date's static GTFS
to `data/raw/sl/2026-09-14/`. The hour is passed directly to KoDa; use the
timestamps inside the feed when interpreting times. Omit `--hour` for a full
day, or change `--date` to another historical date. Without `--date`, the
script uses `START_DATE` in `.env`; `END_DATE` is not used by this sample script.

KoDa can take up to an hour to prepare an archive. The script checks every
30 seconds when it receives HTTP 202 and stops after `--max-wait` seconds
(default 3900). Downloads are streamed to temporary `.part` files, checked
for archive structure, and renamed only after success. Static ZIP files are
also checked for CRC integrity. Completed files are reused on subsequent runs.
The default limit is 1024 MiB per file; change it with `--max-mb` if needed.
API keys and downloaded data remain excluded from Git.

Run the offline downloader checks with:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

### Build a table of scheduled versus observed events

After downloading the sample, run:

```powershell
.\.venv\Scripts\python.exe ingest/parse_sample.py --date 2026-09-14 --hour 8
```

The local sample parser writes the following to `data/silver/sl/2026-09-14/`:

- `stop_events_08.parquet`: the full table, one row per service date, trip,
  stop sequence and event type (`arrival` or `departure`).
- `stop_events_08.preview.html`: a browser-readable preview of the first 50
  rows, ordered by scheduled time.
- `stop_events_08.quality.json`: source file hashes, coverage timestamps,
  deduplication counts, exclusions and matching checks.

Omit `--hour` to read all downloaded `TripUpdates*.7z` archives for that date
and deduplicate overlapping records. Their output stem is `stop_events`.
Rerunning replaces only the corresponding derived outputs. No key or network
request is needed for parsing. Temporary extracted snapshots are removed
after processing. Each source archive is limited to 2 GiB uncompressed in
this sample implementation; the larger-scale Spark pipeline is still future work.

The full table includes route/stop names and identifiers, original GTFS times,
scheduled and observed Unix timestamps, local times with UTC offsets, delay
in seconds, original reported delay, and the source snapshot. A positive delay
means late; a negative delay means early. `scheduled_timepoint` preserves
whether the scheduled stop time is exact (`1`) or approximate (`0`).

Processing rules:

- Require explicitly present `uncertainty = 0` and an absolute event time no
  later than both the feed timestamp and available trip-update timestamp.
  Missing uncertainty is unknown, not zero. This is the project's operational
  definition of an observation, not independent proof of physical arrival.
- Use the newest qualifying event across snapshots. Arrival and departure
  remain separate; repeated snapshots do not multiply the number of events.
- Require the trip's stated service date to match `--date` and its calendar
  service to be active. Match by trip and stop sequence, checking stop ID
  agreement. A stop-ID-only match is accepted only when that stop is unique
  within the trip. A provided trip start time must match the static start.
- Convert scheduled times in the agency timezone using GTFS's local-noon
  minus 12 elapsed hours rule. Preserve times beyond 24:00 and DST behavior.
  Archive filenames are not used as event timestamps.
- Keep only scheduled trips/stops. Cancelled, skipped, modified and frequency
  trips, missing dates/times, and ambiguous matches are excluded and counted.
  Missing events are never interpreted as on time.

An hourly sample is useful for validating the joins, but does not provide a
complete denominator for reliability or cancellation rates. Delay is computed
from the timetable rather than copied from the realtime delay field; both are
retained so mismatches can be investigated.

Reference semantics: [GTFS Realtime](https://gtfs.org/documentation/realtime/reference/)
and [GTFS Schedule](https://gtfs.org/documentation/schedule/reference/).

### Audit a complete service day's coverage

```powershell
.\.venv\Scripts\python.exe -m ingest.coverage_report --date 2026-09-14 --download
```

The coverage workflow downloads the full calendar-day TripUpdates archive and,
when scheduled trips run after midnight, the following morning's hourly
archives through one hour after the last scheduled event. The historic static
timetable is always the service date's timetable. Omit `--download` to use
existing files without network access. Existing downloaded files are reused.

This workflow supports up to 16 GiB uncompressed per archive and temporarily
extracts one archive at a time into `data/work/`. It keeps daily deduplication
state in memory; it is intended for a single-day audit, not a replacement for
the planned distributed multi-month Spark pipeline. Do not run several daily
audits at once on a memory-constrained machine.

Results are written under `data/reports/sl/2026-09-14/`:

- `coverage.html`: coverage by mode, route and scheduled hour, with data-quality checks.
- `coverage.json`: machine-readable summary, source hashes, counts and methodology.
- `observed_events.parquet`: all matched observations, including non-passenger events.
- `trip_coverage.parquet`: every active scheduled trip and its observation status.
- `stop_coverage.parquet`: passenger-event coverage by transport mode and stop ID.
- `extreme_events.parquet`: passenger events more than 15 minutes early or
  30 minutes late, retained for review rather than discarded.

**Coverage denominator:** all timed, passenger-relevant arrival/departure events
on active, non-frequency scheduled trips. An arrival with `drop_off_type=1`
or a departure with `pickup_type=1` is excluded. Conditional pickup/drop-off
events remain included. An event with a missing scheduled time is counted
separately, not silently assigned a time. Trip coverage means at least one
qualifying passenger observation, not complete coverage of the trip. Stop-call
coverage uses `(trip_id, stop_sequence)`; stop summaries retain each original
GTFS stop ID rather than merging platforms into stations.

Missing trips are distinguished as not seen in the feed, present without a
qualifying observation, or having a cancellation message without observations.
Cancellation messages are tracked as historical evidence, not reconstructed
final status. Overlap between cancellation messages and observations is
reported explicitly. Missing observations are never classified as cancellations.

The report also checks feed-timestamp gaps, expected events outside that span,
approximate scheduled times, and disagreement between calculated and supplied
delays. It flags observed event times that move backwards along a trip's stop
sequence, including a departure before the same stop's arrival. Affected trip
rows carry `temporal_order_warning=true`; the JSON includes examples. Coverage
is measured before anomaly filtering, and flagged records remain available
for investigation. Extreme-delay thresholds are review triggers, not proof of errors.
Source route types are mapped using the [extended GTFS route types](https://developers.google.com/transit/gtfs/reference/extended-route-types).

### Apply observation quality flags before reliability analysis

After the coverage audit, run:

```powershell
.\.venv\Scripts\python.exe -m ingest.quality_filter --date 2026-09-14
```

This offline step checks that the timetable hash and coverage baseline match
the input observations. It preserves original values and writes new products
under `data/quality/sl/2026-09-14/`:

- `quality.html` and `quality.json`: policy, source hashes, and coverage before
  and after filtering, using the same scheduled denominator.
- `labelled_events.parquet`: every input event plus Boolean quality flags,
  `quality_status`, `is_passenger_event`, `eligible_for_reliability`, and the
  `quality_policy_version` string.
- `eligible_events.parquet`: passenger events accepted under the policy.
- `review_events.parquet`: quarantined events and events with extreme-delay
  or reported-delay-disagreement warnings, including non-passenger events.
- `trip_quality.parquet`: original scheduled/observed/missing event counts
  plus accepted and quarantined counts for every scheduled trip.

Policy `observation-quality-v1` is conservative and explicit:

1. Any observed time reversal along a trip quarantines the entire service-date
   trip, because the conflicting pair alone does not identify which event is
   wrong. Arrival precedes departure at a stop; equal times are allowed. All
   affected rows have `flag_trip_chronology=true`, and both members of each
   conflicting pair have `flag_conflict_endpoint=true`. Even a one-second
   reversal triggers this rule. Valid neighbouring events may be quarantined.
2. Invalid timestamp/uncertainty values, future observations and inconsistent
   delay arithmetic quarantine the individual event.
3. Extreme delays (less than -900 or greater than 1800 seconds) are review
   flags only. They do not disqualify an event by themselves; removing large
   delays would bias reliability upwards.
4. Approximate scheduled times (`timepoint=0`) and disagreements with the
   optional realtime delay receive informational flags. They remain eligible
   unless a blocking rule applies. Absolute event time takes precedence over
   a supplied delay under GTFS semantics. Explicit timing-point versus
   approximate-schedule counts are reported separately.

`quality_accepted` only expresses passing these checks. The stricter
`eligible_for_reliability` also requires a passenger-relevant event. The
review dataset can therefore overlap the eligible dataset for warning-only
events. Original observations are never overwritten or clamped.

The accounting identity is **scheduled events = accepted observations +
quarantined observations + missing observations**. Keep all three counts
with future statistics. Neither missing nor quarantined outcomes are assumed
on time or cancelled. Passing these checks is not independent verification
of real-world arrival times, and filtering may introduce selection bias.

## Data

- [KoDa](https://www.trafiklab.se/api/our-apis/koda) historical GTFS-RT, CC0
- [GTFS Regional](https://www.trafiklab.se/api/gtfs-datasets/gtfs-regional) static timetables, CC0

Data from Trafiklab.se.

## Ownership

Pendelkoll is owned by Viggo ([@ViggoJonssonF](https://github.com/ViggoJonssonF)). All rights reserved. Contributors to the course project are credited in the report.
