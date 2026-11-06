"""Single-machine baseline: raw KoDa archive -> silver stop events, in plain Python.

Same logic as spark_jobs (parse -> keep observations -> deduplicate -> join with
the timetable), but in one process with dictionaries. Used as the baseline in
the scalability experiment: how long does one machine take compared to Spark?

Run from the repository root:
    python -m experiments.baseline_python --date 2026-09-14

Limitation: reads only this date's archive, so trips running after midnight
(their events are in the next day's archive) are partly missing.
"""

import argparse
import csv
from datetime import datetime
import io
import time
from pathlib import Path
import tempfile
import zipfile

import py7zr
import pyarrow as pa
import pyarrow.parquet as pq

from spark_jobs.gtfs import active_services, feed_to_rows, is_observation, recency, scheduled_unix

ROOT = Path(__file__).resolve().parents[1]


def read_csv(archive, name):
    if name not in archive.namelist():
        return []
    with archive.open(name) as source:
        return list(csv.DictReader(io.TextIOWrapper(source, encoding="utf-8-sig")))


def latest_observations(archive_path, service_date):
    """Parse every snapshot; keep the newest observation per (trip, stop, event)."""
    start_date = service_date.replace("-", "")
    latest = {}
    snapshots = 0
    with tempfile.TemporaryDirectory() as tmp:
        with py7zr.SevenZipFile(archive_path, mode="r") as archive:
            archive.extractall(path=tmp)
        for path in sorted(Path(tmp).rglob("*.pb")):
            snapshots += 1
            for row in feed_to_rows(path.read_bytes()):
                if row["start_date"] != start_date or not is_observation(row):
                    continue
                key = (row["trip_id"], row["stop_sequence"], row["event_type"])
                if key not in latest or recency(row) > recency(latest[key]):
                    latest[key] = row
    return latest, snapshots


def load_timetable(static_path, service_date):
    with zipfile.ZipFile(static_path) as archive:
        active = active_services(read_csv(archive, "calendar.txt"), read_csv(archive, "calendar_dates.txt"), service_date)
        trips = {t["trip_id"]: t for t in read_csv(archive, "trips.txt") if t["service_id"] in active}
        routes = {r["route_id"]: r for r in read_csv(archive, "routes.txt")}
        stops = {s["stop_id"]: s["stop_name"] for s in read_csv(archive, "stops.txt")}
        stop_times = {(s["trip_id"], int(s["stop_sequence"])): s
                      for s in read_csv(archive, "stop_times.txt") if s["trip_id"] in trips}
    return trips, routes, stops, stop_times


def join(latest, timetable, service_date):
    """Inner join with the timetable; compute delay = observed - scheduled."""
    trips, routes, stops, stop_times = timetable
    rows = []
    for (trip_id, sequence, event_type), obs in latest.items():
        planned = stop_times.get((trip_id, sequence))
        if planned is None or (obs["stop_id"] and obs["stop_id"] != planned["stop_id"]):
            continue
        gtfs_time = planned.get(event_type + "_time", "")
        if not gtfs_time:
            continue
        trip = trips[trip_id]
        route = routes.get(trip["route_id"], {})
        scheduled = scheduled_unix(service_date, gtfs_time)
        rows.append({
            "service_date": service_date, "trip_id": trip_id,
            "route_id": trip["route_id"], "route_name": route.get("route_short_name", ""),
            "route_type": route.get("route_type", ""), "direction_id": trip.get("direction_id", ""),
            "stop_sequence": sequence, "stop_id": planned["stop_id"],
            "stop_name": stops.get(planned["stop_id"], ""), "event_type": event_type,
            "scheduled_time": gtfs_time, "scheduled_unix": scheduled,
            "observed_unix": obs["event_time"], "delay_seconds": obs["event_time"] - scheduled,
        })
    return rows


def run(service_date, operator="sl"):
    raw = ROOT / "data" / "raw" / operator / service_date
    started = time.perf_counter()
    latest, snapshots = latest_observations(raw / "TripUpdates.7z", service_date)
    rows = join(latest, load_timetable(raw / "static.zip", service_date), service_date)
    seconds = time.perf_counter() - started

    output = ROOT / "data" / "silver" / operator / service_date
    output.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), output / "baseline_stop_events.parquet")
    print(f"{service_date}: {snapshots} snapshots -> {len(rows):,} stop events in {seconds:.1f} s")
    return rows, seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--date", required=True, help="Service date YYYY-MM-DD")
    parser.add_argument("--operator", default="sl")
    parser.add_argument("--label", default="", help="Free text saved with the timing, e.g. 'E3'")
    args = parser.parse_args()
    rows, seconds = run(args.date, args.operator)
    log_result(args, len(rows), seconds)


def log_result(args, rows, seconds):
    """Append the timing to experiments/results.csv, in the same format as the Spark jobs."""
    results = ROOT / "experiments" / "results.csv"
    with results.open("a", newline="") as handle:
        csv.writer(handle).writerow([datetime.now().isoformat(timespec="seconds"), "baseline_python",
                                     args.label, "python (1 core)", 1, 1, args.date, args.date,
                                     round(seconds, 1), rows])


if __name__ == "__main__":
    main()
