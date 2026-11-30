# Pendelkoll

Pendelkoll shows how often each departure in Stockholm public transport (SL) has been on time. Spark turns 24 days of public real-time data into statistics per departure, PostgreSQL stores them, and a Streamlit app lets a commuter pick a line, a stop, a day type and an hour window.

COMP4651 Cloud Computing and Big Data Systems, HKUST, Fall 2026. Wide project, group 12: Viggo Jönsson and Daniel Magnusson.

## How it works

```
KoDa archives -> Spark job 01 -> Spark job 02 -> Spark job 03 -> PostgreSQL -> Streamlit
     raw            bronze          silver          gold
```

| Layer | Content | Code |
| --- | --- | --- |
| raw | KoDa real-time archives (7z) and timetables, one folder per day | `ingest/download.py` |
| bronze | One row per observed stop event, newest report wins | `spark_jobs/01_parse.py` |
| silver | Events matched to the timetable, with delay in seconds | `spark_jobs/02_stop_events.py` |
| gold | On-time %, % more than 5 min late and mean delay per departure and day type | `spark_jobs/03_aggregate.py` |

The rules for what counts as an observed event are in `spark_jobs/gtfs.py`. On time means from 1 minute early to 3 minutes late.

## Folders

| Folder | Content |
| --- | --- |
| `ingest/` | Downloads KoDa data to `data/raw/sl/<date>/` |
| `spark_jobs/` | The three Spark jobs and shared helpers |
| `db/` | PostgreSQL table and loader |
| `app/` | Streamlit app and its SQL queries |
| `cloud/` | Runs the Spark jobs on AWS EMR with S3 |
| `experiments/` | Experiment scripts and recorded results (E1-E6) |
| `tests/` | Automated tests |

The data is not included (about 5.2 GB). It is downloaded with the steps below.

## Requirements

- Docker Desktop. Spark, PostgreSQL and the app run in containers, so Java is not needed.
- Python 3.11 or newer, for the download step.
- A free Trafiklab API key for KoDa: https://www.trafiklab.se/api/our-apis/koda/
- For the cloud run: the AWS CLI, an AWS Academy Learner Lab and a bash shell (Git Bash on Windows).

## Run locally

Run all commands from this folder. The commands are for Windows PowerShell; on macOS or Linux, use `.venv/bin/python` instead of `.venv\Scripts\python.exe`.

**1. Settings.** Copy `.env.example` to `.env` and add your key as `TRAFIKLAB_KODA_KEY`. `START_DATE` and `END_DATE` choose the days (default 2026-09-14 to 2026-10-09).

**2. Download the data.** KoDa archives for 2026-09-27 and 2026-09-28 are corrupt. They are reported as failed and skipped.

```
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe -m ingest.download
```

**3. Run the Spark jobs.** The full period takes about 33 minutes on a 16-core laptop.

```
docker compose build spark app
docker compose run --rm spark python spark_jobs/01_parse.py --master "local[*]"
docker compose run --rm spark python spark_jobs/02_stop_events.py --master "local[*]"
docker compose run --rm spark python spark_jobs/03_aggregate.py --master "local[*]"
```

Options for all jobs: `--start` and `--end` (dates), `--master "local[4]"` (number of cores). Job 01 also takes `--partitions 32` to split one day's snapshots over 32 partitions. Each run adds its runtime to `experiments/results.csv`.

**4. Load the database and start the app.**

```
docker compose up -d db
docker compose run --rm app python db/load.py
docker compose up -d app
```

Open http://localhost:8501.

**Tests.** `docker compose run --rm spark` runs all 24 tests.

## Run on AWS EMR

1. Start the Learner Lab and copy the AWS CLI credentials into `~/.aws/credentials`.
2. Create a bucket and upload the raw data:

```
aws s3 mb s3://<bucket> --region us-east-1
aws s3 sync data/raw/sl s3://<bucket>/data/raw/sl --exclude "*" --include "2026-*/TripUpdates.7z" --include "2026-*/static/*.txt"
```

3. Run the pipeline (1 primary node and 2 core nodes):

```
INSTANCE_TYPE=m5.xlarge bash cloud/emr.sh <bucket> 2
```

`cloud/emr.sh <bucket> [core nodes] [start] [end] [label]` uploads the code, starts an EMR 7.0.0 cluster, runs the three jobs as steps and terminates the cluster when the last step ends or a step fails. The results are written to `s3://<bucket>/data/` and the logs to `s3://<bucket>/logs/`. Optional variables: `INSTANCE_TYPE` (default m4.large), `JOBS`, `PARTITIONS`, `REPEATS` and `EXECUTORS` (for example `"1 2"` to time 1 and 2 workers in one cluster).

4. Copy the runtimes into `experiments/results.csv`, and download gold to load it into the app:

```
python cloud/collect_timings.py <bucket> <cluster-id>
aws s3 sync s3://<bucket>/data/gold data/gold
```

The Learner Lab terminates EMR clusters with 5 instances, so we used at most 1 primary and 2 core nodes. Delete the bucket when you are done.

## Experiments

| Experiment | How to run | Results |
| --- | --- | --- |
| E1 data size, E2 local cores, E3 Python baseline, E4 partitions | `bash experiments/run_local.sh` (or for example `bash experiments/run_local.sh E4`) | `experiments/results.csv` |
| E2 on EMR, 1 and 2 workers | `JOBS=01_parse PARTITIONS=32 REPEATS=3 EXECUTORS="1 2" INSTANCE_TYPE=m5.xlarge bash cloud/emr.sh <bucket> 2 2026-09-15 2026-09-15 E2` | `experiments/results.csv` |
| E5 app latency, with and without index | `docker compose run --rm app python experiments/e5_app_latency.py` | `experiments/e5_results.csv` |
| E6 recommendation on held-out days | `docker compose run --rm spark python experiments/e6_holdout.py` | `experiments/e6_results.csv` |

Rows in `results.csv` labelled "(machine busy)", "(power saving mode)" or "(before restart)" were measured under other conditions and are not used in the report.

## Data

KoDa historical GTFS and GTFS Realtime data from Trafiklab (CC0).
