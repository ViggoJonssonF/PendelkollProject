"""Match a downloaded KoDa sample to GTFS and write observed stop events.

This is a local sample parser, not the distributed Spark pipeline. Observed
means an explicit zero-uncertainty event in the past, per the project rule;
it is not independent evidence of a physical arrival/departure.
"""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, time, timezone
from functools import lru_cache
import hashlib
import html
import io
import json
from pathlib import Path, PurePosixPath
import tempfile
from zoneinfo import ZoneInfo
import zipfile

from google.transit import gtfs_realtime_pb2 as gtfs
import py7zr
import pyarrow as pa
import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[1]
SCHEMA = pa.schema([
    ("service_date", pa.string()), ("trip_id", pa.string()),
    ("route_id", pa.string()), ("route_name", pa.string()),
    ("route_type", pa.string()), ("direction_id", pa.string()),
    ("stop_sequence", pa.int32()), ("stop_id", pa.string()),
    ("stop_name", pa.string()), ("event_type", pa.string()),
    ("scheduled_gtfs_time", pa.string()), ("scheduled_timepoint", pa.string()),
    ("agency_timezone", pa.string()), ("scheduled_unix", pa.int64()),
    ("observed_unix", pa.int64()), ("scheduled_local", pa.string()),
    ("observed_local", pa.string()), ("delay_seconds", pa.int64()),
    ("reported_delay_seconds", pa.int64()), ("reported_delay_difference_seconds", pa.int64()),
    ("uncertainty_seconds", pa.int32()), ("feed_timestamp", pa.int64()),
    ("trip_update_timestamp", pa.int64()), ("source_archive", pa.string()),
    ("source_file", pa.string()),
])


def gtfs_seconds(value):
    """Preserve times beyond 24:00 instead of wrapping to the next midnight."""
    parts = value.split(":")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError(f"Invalid GTFS time: {value!r}")
    hours, minutes, seconds = map(int, parts)
    if minutes >= 60 or seconds >= 60:
        raise ValueError(f"Invalid GTFS time: {value!r}")
    return hours * 3600 + minutes * 60 + seconds


@lru_cache(maxsize=128)
def service_epoch(service_date, timezone_name):
    # GTFS measures time from local noon minus 12 elapsed hours. Subtract
    # from the UTC timestamp, not a local datetime, to handle DST correctly.
    noon = datetime.combine(date.fromisoformat(service_date), time(12), ZoneInfo(timezone_name))
    return int(noon.timestamp()) - 12 * 3600


def rows_in(archive, name):
    if name not in archive.namelist():
        return
    with archive.open(name) as source:
        yield from csv.DictReader(io.TextIOWrapper(source, encoding="utf-8-sig"))


def active_services(archive, service_date):
    day = date.fromisoformat(service_date)
    compact = day.strftime("%Y%m%d")
    weekday = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")[day.weekday()]
    active = {r["service_id"] for r in rows_in(archive, "calendar.txt")
              if r["start_date"] <= compact <= r["end_date"] and r[weekday] == "1"}
    for row in rows_in(archive, "calendar_dates.txt"):
        if row["date"] == compact:
            if row["exception_type"] == "1":
                active.add(row["service_id"])
            elif row["exception_type"] == "2":
                active.discard(row["service_id"])
    return active


def collect_feed(feed, service_date, source_archive, source_file, latest, counts):
    """Keep the newest eligible observation for each raw stop event identity."""
    if not feed.IsInitialized():
        raise ValueError(f"Incomplete protobuf in {source_file}")
    if feed.header.incrementality != gtfs.FeedHeader.FULL_DATASET:
        raise ValueError("Differential feeds are not supported by the sample parser.")
    if not feed.header.HasField("timestamp") or feed.header.timestamp <= 0:
        raise ValueError(f"Missing feed timestamp in {source_file}")
    feed_ts = feed.header.timestamp
    for entity in feed.entity:
        counts["entities"] += 1
        if entity.is_deleted or not entity.HasField("trip_update"):
            counts["excluded_entities_deleted_or_not_trip_updates"] += 1
            continue
        update = entity.trip_update
        trip = update.trip
        if trip.schedule_relationship != gtfs.TripDescriptor.SCHEDULED:
            counts["excluded_trips_not_scheduled"] += 1
            continue
        if not trip.trip_id or not trip.start_date:
            counts["excluded_trips_missing_identity_or_service_date"] += 1
            continue
        if trip.start_date != service_date.replace("-", ""):
            counts["excluded_trips_other_service_date"] += 1
            continue
        update_ts = update.timestamp if update.HasField("timestamp") and update.timestamp > 0 else None
        as_of = min(feed_ts, update_ts) if update_ts is not None else feed_ts
        for stop in update.stop_time_update:
            if stop.schedule_relationship != gtfs.TripUpdate.StopTimeUpdate.SCHEDULED:
                counts["excluded_stops_not_scheduled"] += 1
                continue
            sequence = stop.stop_sequence if stop.HasField("stop_sequence") else None
            if sequence is None and not stop.stop_id:
                counts["excluded_stops_missing_identity"] += 1
                continue
            for event_type in ("arrival", "departure"):
                if not stop.HasField(event_type):
                    continue
                counts["events_seen"] += 1
                event = getattr(stop, event_type)
                if not event.HasField("uncertainty"):
                    counts["excluded_events_unknown_uncertainty"] += 1
                    continue
                if event.uncertainty != 0:
                    counts["excluded_events_nonzero_uncertainty"] += 1
                    continue
                if not event.HasField("time") or event.time <= 0:
                    counts["excluded_events_missing_absolute_time"] += 1
                    continue
                if event.time > as_of:
                    counts["excluded_events_in_future"] += 1
                    continue
                counts["eligible_event_occurrences"] += 1
                identity = (trip.trip_id, trip.start_time, sequence, stop.stop_id, event_type)
                row = {
                    "trip_id": trip.trip_id, "trip_start_time": trip.start_time,
                    "descriptor_route_id": trip.route_id,
                    "descriptor_direction_id": str(trip.direction_id) if trip.HasField("direction_id") else "",
                    "stop_sequence": sequence, "stop_id": stop.stop_id, "event_type": event_type,
                    "observed_unix": event.time,
                    "reported_delay_seconds": event.delay if event.HasField("delay") else None,
                    "feed_timestamp": feed_ts, "trip_update_timestamp": update_ts,
                    "source_archive": source_archive, "source_file": source_file,
                    "rank": (update_ts or feed_ts, feed_ts, source_archive, source_file, entity.id),
                }
                previous = latest.get(identity)
                if previous is None or row["rank"] > previous["rank"]:
                    latest[identity] = row


def read_realtime(paths, service_date, scratch, max_unpacked_gib=2, on_feed=None):
    counts = Counter()
    latest = {}
    digests = set()
    timestamps = []
    for path in paths:
        print(f"Reading {path.name}", flush=True)
        with tempfile.TemporaryDirectory(prefix="parse-", dir=scratch) as directory:
            root = Path(directory)
            with py7zr.SevenZipFile(path, mode="r") as archive:
                members = archive.list()
                if sum(m.uncompressed for m in members) > max_unpacked_gib * 1024**3:
                    raise ValueError(f"Archive exceeds the {max_unpacked_gib} GiB unpacked limit.")
                for member in members:
                    name = PurePosixPath(member.filename)
                    if name.is_absolute() or ".." in name.parts or "\\" in member.filename or ":" in member.filename:
                        raise ValueError("Unsafe archive member path.")
                    if getattr(member, "is_symlink", False):
                        raise ValueError("Archive links are not supported.")
                targets = [m.filename for m in members if not m.is_directory and m.filename.endswith(".pb")]
                if not targets:
                    raise ValueError(f"No protobuf snapshots in {path.name}")
                archive.extract(path=root, targets=targets)
            for index, name in enumerate(sorted(targets)):
                counts["snapshot_files"] += 1
                payload = (root / name).read_bytes()
                digest = hashlib.sha256(payload).digest()
                if digest in digests:
                    counts["identical_snapshot_files_skipped"] += 1
                    continue
                digests.add(digest)
                feed = gtfs.FeedMessage()
                feed.ParseFromString(payload)
                if on_feed is not None:
                    on_feed(feed)
                collect_feed(feed, service_date, path.name, name, latest, counts)
                timestamps.append(feed.header.timestamp)
                if (index + 1) % 50 == 0:
                    print(f"  {index + 1}/{len(targets)} snapshots", flush=True)
    counts["unique_snapshot_payloads"] = len(digests)
    counts["unique_raw_event_identities"] = len(latest)
    counts["repeated_eligible_event_occurrences"] = counts["eligible_event_occurrences"] - len(latest)
    return latest, counts, (min(timestamps), max(timestamps))


def load_schedule(path, service_date, needed_trips):
    with zipfile.ZipFile(path) as archive:
        required = {"trips.txt", "stop_times.txt", "routes.txt", "stops.txt", "agency.txt"}
        if not required.issubset(archive.namelist()):
            raise ValueError("Static ZIP is missing required GTFS files at its root.")
        if not {"calendar.txt", "calendar_dates.txt"}.intersection(archive.namelist()):
            raise ValueError("Static ZIP has no service calendar.")
        active = active_services(archive, service_date)
        trips = {r["trip_id"]: r for r in rows_in(archive, "trips.txt") if r["trip_id"] in needed_trips}
        routes = {r["route_id"]: r for r in rows_in(archive, "routes.txt")}
        stops = {r["stop_id"]: r for r in rows_in(archive, "stops.txt")}
        agencies = {r.get("agency_id", ""): r for r in rows_in(archive, "agency.txt")}
        frequencies = {r["trip_id"] for r in rows_in(archive, "frequencies.txt")}
        by_sequence = {}
        by_stop = defaultdict(list)
        first_stops = {}
        for row in rows_in(archive, "stop_times.txt"):
            trip = row["trip_id"]
            if trip not in trips:
                continue
            sequence = int(row["stop_sequence"])
            key = (trip, sequence)
            if key in by_sequence:
                raise ValueError("Duplicate trip_id/stop_sequence in the static timetable.")
            by_sequence[key] = row
            by_stop[(trip, row["stop_id"])].append(row)
            if trip not in first_stops or sequence < first_stops[trip][0]:
                first_stops[trip] = (sequence, row.get("departure_time", ""))
    return dict(trips=trips, routes=routes, stops=stops, agencies=agencies, active=active,
                frequencies=frequencies, by_sequence=by_sequence, by_stop=by_stop, first_stops=first_stops)


def match_event(event, schedule, service_date):
    """Return a matched event or an explicit reason it cannot be used."""
    trip_id = event["trip_id"]
    trip = schedule["trips"].get(trip_id)
    if trip is None:
        return None, "trip_not_in_static"
    if trip["service_id"] not in schedule["active"]:
        return None, "service_inactive_on_date"
    if trip_id in schedule["frequencies"]:
        return None, "frequency_trip_not_supported"
    start = event["trip_start_time"]
    if start:
        static_start = schedule["first_stops"].get(trip_id, (None, ""))[1]
        if not static_start or gtfs_seconds(start) != gtfs_seconds(static_start):
            return None, "trip_start_time_mismatch"
    if event["descriptor_route_id"] and event["descriptor_route_id"] != trip["route_id"]:
        return None, "route_mismatch"
    if event["descriptor_direction_id"] and event["descriptor_direction_id"] != trip.get("direction_id", ""):
        return None, "direction_mismatch"
    sequence = event["stop_sequence"]
    if sequence is not None:
        stop_time = schedule["by_sequence"].get((trip_id, sequence))
    else:
        candidates = schedule["by_stop"].get((trip_id, event["stop_id"]), [])
        if len(candidates) > 1:
            return None, "ambiguous_repeated_stop"
        stop_time = candidates[0] if candidates else None
    if stop_time is None:
        return None, "stop_not_in_trip"
    if event["stop_id"] and event["stop_id"] != stop_time["stop_id"]:
        return None, "stop_id_sequence_mismatch"
    scheduled_text = stop_time.get(event["event_type"] + "_time", "")
    if not scheduled_text:
        return None, "scheduled_time_missing"
    route = schedule["routes"].get(trip["route_id"])
    if route is None:
        return None, "route_not_in_static"
    agency = schedule["agencies"].get(route.get("agency_id", ""))
    if agency is None and len(schedule["agencies"]) == 1 and not route.get("agency_id"):
        agency = next(iter(schedule["agencies"].values()))
    if agency is None:
        return None, "agency_not_in_static"
    zone_name = agency["agency_timezone"]
    scheduled = service_epoch(service_date, zone_name) + gtfs_seconds(scheduled_text)
    delay = event["observed_unix"] - scheduled
    reported = event["reported_delay_seconds"]
    row = {key: event[key] for key in ("trip_id", "event_type", "observed_unix", "reported_delay_seconds",
                                      "feed_timestamp", "trip_update_timestamp", "source_archive", "source_file")}
    row.update(service_date=service_date, route_id=trip["route_id"],
               route_name=route.get("route_short_name") or route.get("route_long_name", ""),
               route_type=route["route_type"], direction_id=trip.get("direction_id", ""),
               stop_sequence=int(stop_time["stop_sequence"]), stop_id=stop_time["stop_id"],
               stop_name=schedule["stops"].get(stop_time["stop_id"], {}).get("stop_name", ""),
               scheduled_gtfs_time=scheduled_text, scheduled_timepoint=stop_time.get("timepoint", ""),
               agency_timezone=zone_name, scheduled_unix=scheduled,
               scheduled_local=datetime.fromtimestamp(scheduled, ZoneInfo(zone_name)).isoformat(),
               observed_local=datetime.fromtimestamp(event["observed_unix"], ZoneInfo(zone_name)).isoformat(),
               delay_seconds=delay, reported_delay_difference_seconds=None if reported is None else delay - reported,
               uncertainty_seconds=0)
    return row, None


def join_events(latest, schedule, service_date):
    selected = {}
    excluded = Counter()
    for event in latest.values():
        row, reason = match_event(event, schedule, service_date)
        if reason:
            excluded[reason] += 1
            continue
        key = (row["service_date"], row["trip_id"], row["stop_sequence"], row["event_type"])
        if key not in selected or event["rank"] > selected[key][0]:
            selected[key] = (event["rank"], row)
    rows = [entry[1] for entry in selected.values()]
    rows.sort(key=lambda r: (r["scheduled_unix"], r["trip_id"], r["stop_sequence"], r["event_type"]))
    return rows, excluded


def preview_html(rows, report):
    columns = [("Route", "route_name"), ("Stop", "stop_name"), ("Event", "event_type"),
               ("Scheduled (agency local time)", "scheduled_local"), ("Observed (agency local time)", "observed_local"),
               ("Delay (seconds)", "delay_seconds")]
    head = "".join(f"<th>{html.escape(label)}</th>" for label, _ in columns)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(str(row[key]))}</td>" for _, key in columns) + "</tr>"
                   for row in rows[:50])
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><title>Pendelkoll sample</title>
<style>body{{font:16px system-ui;margin:40px;color:#172b38;background:#f5f8fa}}h1{{color:#125c64}}
table{{border-collapse:collapse;background:white;font-size:14px}}th,td{{padding:9px 12px;text-align:left;border-bottom:1px solid #dde5ea}}
th{{background:#125c64;color:white;position:sticky;top:0}}p{{max-width:1000px;line-height:1.5}}</style>
<h1>Pendelkoll: scheduled and observed events</h1>
<p>Service date: {html.escape(report['service_date'])}. {len(rows):,} distinct arrival/departure events from
{report['counts']['snapshot_files']:,} snapshot files. Preview shows the first {min(50,len(rows))} rows ordered by schedule.</p>
<p>Positive delay means late; negative means early. Times use the agency timezone and include its UTC offset.
Only explicit zero-uncertainty events at or before their update timestamp are included.
The most recent qualifying observation is retained across snapshots. These are feed-reported observations,
not independently measured arrivals. Some static stop times are estimates (GTFS timepoint=0),
which is preserved in the full table. This sample cannot establish overall reliability or cancellation rates.</p>
<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>
<p>Sources: downloaded KoDa TripUpdates and matching historical static GTFS for the same date.
See the accompanying quality JSON for source hashes, filters, join exclusions and counts.</p></html>"""


def file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, help="Service date YYYY-MM-DD")
    parser.add_argument("--operator", default="sl")
    parser.add_argument("--hour", type=int, choices=range(24), help="Select one downloaded archive hour; omit to read all TripUpdates archives for the date")
    args = parser.parse_args()
    try:
        service_date = date.fromisoformat(args.date).isoformat()
        if not args.operator or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789-" for c in args.operator):
            raise ValueError("Invalid operator name.")
        source = ROOT / "data" / "raw" / args.operator / service_date
        archives = sorted(source.glob("TripUpdates*.7z")) if args.hour is None else [source / f"TripUpdates_{args.hour:02d}.7z"]
        static = source / "static.zip"
        if not archives or not static.is_file() or not all(p.is_file() for p in archives):
            raise ValueError("Sample archives are missing. Run ingest/download_sample.py first.")
        scratch = ROOT / "data" / "work"
        scratch.mkdir(parents=True, exist_ok=True)
        latest, counts, span = read_realtime(archives, service_date, scratch)
        print("Matching observed events to the static timetable...", flush=True)
        schedule = load_schedule(static, service_date, {r["trip_id"] for r in latest.values()})
        rows, excluded = join_events(latest, schedule, service_date)
        counts["matched_unique_events"] = len(rows)
        counts["matched_raw_event_identities"] = len(latest) - sum(excluded.values())
        counts["canonical_duplicates_removed"] = counts["matched_raw_event_identities"] - len(rows)
        counts["reported_delay_disagreements"] = sum(r["reported_delay_difference_seconds"] not in (None, 0) for r in rows)
        report = {
            "service_date": service_date, "operator": args.operator,
            "source_files": [{"path": str(p.relative_to(ROOT)), "sha256": file_hash(p)} for p in [static, *archives]],
            "feed_timestamp_start_utc": datetime.fromtimestamp(span[0], timezone.utc).isoformat(),
            "feed_timestamp_end_utc": datetime.fromtimestamp(span[1], timezone.utc).isoformat(),
            "counts": dict(sorted(counts.items())), "join_exclusions_by_unique_raw_identity": dict(sorted(excluded.items())),
            "event_types": dict(Counter(r["event_type"] for r in rows)),
            "scheduled_timepoint_counts": dict(Counter(r["scheduled_timepoint"] for r in rows)),
            "distinct_trips": len({r["trip_id"] for r in rows}),
            "distinct_stops": len({r["stop_id"] for r in rows}),
            "rules": ["Only SCHEDULED trips and stops with explicit matching service dates.",
                      "Explicit uncertainty=0 and absolute event time <= min(feed timestamp, available trip timestamp).",
                      "Newest qualifying event by trip timestamp, then feed timestamp; source names break ties.",
                      "One row per service date, trip, stop sequence and arrival/departure type.",
                      "Dates/times use agency timezone and GTFS local noon minus 12 elapsed hours; times >24 supported.",
                      "Delay is observed minus static scheduled time; reported delay is retained separately.",
                      "GTFS timepoint=0 means the scheduled stop time is approximate; the original flag is retained.",
                      "Counters describe distinct snapshot payloads; repeated raw snapshots are skipped.",
                      "Only events present in the sample are included; missing events/cancellations are not on-time observations.",
                      "Frequency-based, modified and non-scheduled trips are unsupported and excluded.",
                      "Missing date, time, uncertainty and ambiguous repeated stops are not inferred."]}
        output = ROOT / "data" / "silver" / args.operator / service_date
        output.mkdir(parents=True, exist_ok=True)
        stem = "stop_events" + (f"_{args.hour:02d}" if args.hour is not None else "")
        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        partial = output / f"{stem}.parquet.part"
        pq.write_table(table, partial, compression="snappy")
        partial.replace(output / f"{stem}.parquet")
        (output / f"{stem}.quality.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        (output / f"{stem}.preview.html").write_text(preview_html(rows, report), encoding="utf-8")
        print(json.dumps({"events": len(rows), "trips": report["distinct_trips"], "stops": report["distinct_stops"],
                          "join_exclusions": dict(excluded), "reported_delay_disagreements": counts["reported_delay_disagreements"]}, indent=2))
        print(f"Saved {output / (stem + '.parquet')}")
    except (ValueError, OSError, zipfile.BadZipFile) as error:
        parser.exit(1, f"Error: {error}\n")


if __name__ == "__main__":
    main()
