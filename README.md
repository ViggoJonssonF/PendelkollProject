# Pendelkoll

**Which departure should I actually take?** Pendelkoll uses weeks of historical real-time data from Stockholm public transport (SL) to show how reliable each departure is, e.g. *"The 08:12 from Tensta is on time 87% of weekdays."*

Course project for COMP4651 Cloud Computing & Big Data Systems, HKUST, Fall 2026 (Wide track).

## How it works

```
KoDa (historical GTFS-RT, CC0)  ->  Spark  ->  PostgreSQL  ->  Streamlit
   raw archives (7z)              raw -> bronze -> silver -> gold     app
```

| Layer | Content | Built by | Course concept |
| --- | --- | --- | --- |
| raw | KoDa archives + static timetable, one folder per day | `ingest/download.py` | cloud storage |
| bronze | One row per observed stop event (newest snapshot wins) | `spark_jobs/01_parse.py` | `parallelize`, `flatMap`, `filter`, `reduceByKey` |
| silver | Observed vs timetable time = delay, per trip and stop | `spark_jobs/02_stop_events.py` | join, broadcast join, `cache`, window |
| gold | On-time %, % >5 min late, mean delay per departure and day type | `spark_jobs/03_aggregate.py` | `reduceByKey` on (count, sums), lab 5 |
| app | Pick line, stop and time; see on-time % and typical delay | `app/` | PostgreSQL + Streamlit |

An event counts as **observed** when the realtime feed reports it with `uncertainty = 0` and a time that has already passed. Delay = observed time - timetable time. The rules live in [spark_jobs/gtfs.py](spark_jobs/gtfs.py) and are shared by Spark and the baseline.

## Technologies

| Technology | Role |
| --- | --- |
| Apache Spark (PySpark) | Distributed processing of 24 days of snapshots (about 1.2M events per day) |
| AWS S3 + EMR | Cloud storage for the data and a temporary Spark cluster (see `cloud/`) |
| PostgreSQL | Stores the gold table and serves the app's queries |
| Streamlit | Web app for commuters |
| Docker | Reproducible setup for PostgreSQL and the app |

## Repository layout

| Folder | Purpose |
| --- | --- |
| `ingest/` | Download KoDa data into `data/raw/sl/<date>/` |
| `spark_jobs/` | Spark pipeline + shared GTFS rules (`gtfs.py`) |
| `cloud/` | Run the Spark jobs on AWS EMR + S3 (see [cloud/README.md](cloud/README.md)) |
| `db/` | PostgreSQL schema |
| `app/` | Streamlit app; all SQL lives in `queries.py` |
| `experiments/` | Baseline, performance experiments and `results.csv` (see [experiments/README.md](experiments/README.md)) |
| `tests/` | Unit tests (`python -m unittest discover -s tests`) |
| `data/` | Local data, not committed |

## Getting started

```bash
cp .env.example .env              # add your Trafiklab KoDa key
python -m venv .venv && .venv/Scripts/activate   # Windows; use bin/activate on Mac/Linux
pip install -r requirements.txt
python -m ingest.download         # downloads START_DATE..END_DATE from .env
python -m experiments.baseline_python --date 2026-09-14   # single-machine baseline for one day
```

Spark runs in Docker (no Java install needed). Start Docker Desktop, then:

```bash
docker compose build spark
docker compose run --rm spark                                   # all tests, including Spark
docker compose run --rm spark python spark_jobs/01_parse.py --master "local[*]"
docker compose run --rm spark python spark_jobs/02_stop_events.py --master "local[*]"
docker compose run --rm spark python spark_jobs/03_aggregate.py --master "local[*]"
```

Each job takes `--start/--end` (defaults from `.env`) and appends its runtime to `experiments/results.csv`.

Then load the gold table into PostgreSQL and open the app:

```bash
docker compose up -d db
docker compose run --rm app python db/load.py
docker compose up -d app          # http://localhost:8501
```

## Status

- [x] Download KoDa data for a date range
- [x] Shared GTFS rules + single-machine baseline (1 day: ~1.2M stop events in ~350 s)
- [x] Spark jobs 01-03 (local, in Docker): 24 days -> 27.6M observations -> 26.6M stop events -> 3.0M departures
- [x] Spark on AWS (EMR + S3): same results as locally, see [cloud/README.md](cloud/README.md)
- [x] PostgreSQL schema + load
- [x] Streamlit app
- [x] Experiments E1-E6: results and charts in [experiments/README.md](experiments/README.md)

## Data

- [KoDa](https://www.trafiklab.se/api/our-apis/koda) historical GTFS-RT and timetables, CC0

Data from Trafiklab.se.

## Ownership

Pendelkoll is owned by Viggo ([@ViggoJonssonF](https://github.com/ViggoJonssonF)). All rights reserved. Contributors to the course project are credited in the report.
