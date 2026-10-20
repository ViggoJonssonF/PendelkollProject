# Pendelkoll

**Which departure should I actually take?** Pendelkoll uses months of historical real-time data from Stockholm public transport (SL) to tell you how reliable each departure is, e.g. *"With the 08:12 you arrive on time 87% of weekdays."*

Course project for COMP4651 Cloud Computing & Big Data Systems, HKUST, Fall 2026 (Wide track).

## How it works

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

## Data

- [KoDa](https://www.trafiklab.se/api/our-apis/koda) historical GTFS-RT, CC0
- [GTFS Regional](https://www.trafiklab.se/api/gtfs-datasets/gtfs-regional) static timetables, CC0

Data from Trafiklab.se.

## Ownership

Pendelkoll is owned by Viggo ([@ViggoJonssonF](https://github.com/ViggoJonssonF)). All rights reserved. Contributors to the course project are credited in the report.
