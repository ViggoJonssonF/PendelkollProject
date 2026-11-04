"""GTFS helpers shared by the Spark jobs and the single-machine baseline.

Plain Python functions on purpose: Spark ships them to the executors inside
the closures of map/flatMap/filter, and they can be unit-tested without Spark.

Pipeline vocabulary (see README):
  bronze = one row per stop-time event in a realtime snapshot  -> feed_to_rows()
  silver = observed events only, matched to the timetable        -> is_observation()
"""

from datetime import date, datetime, time, timedelta
from functools import lru_cache
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2 as gtfs

TIMEZONE = "Europe/Stockholm"  # SL only in V1
SCHEDULED_TRIP = gtfs.TripDescriptor.SCHEDULED
SCHEDULED_STOP = gtfs.TripUpdate.StopTimeUpdate.SCHEDULED


def dates_between(start, end):
    """All dates from start to end inclusive, as 'YYYY-MM-DD' strings."""
    day, last = date.fromisoformat(start), date.fromisoformat(end)
    days = []
    while day <= last:
        days.append(day.isoformat())
        day += timedelta(days=1)
    return days


def gtfs_seconds(value):
    """'25:15:30' -> 90930. GTFS times can pass 24:00 for trips after midnight."""
    parts = value.split(":")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        raise ValueError(f"Invalid GTFS time: {value!r}")
    hours, minutes, seconds = map(int, parts)
    if minutes >= 60 or seconds >= 60:
        raise ValueError(f"Invalid GTFS time: {value!r}")
    return hours * 3600 + minutes * 60 + seconds


@lru_cache(maxsize=512)
def service_epoch(service_date, timezone=TIMEZONE):
    """Unix time that GTFS times count from: local noon minus 12 hours (handles DST)."""
    noon = datetime.combine(date.fromisoformat(service_date), time(12), ZoneInfo(timezone))
    return int(noon.timestamp()) - 12 * 3600


def scheduled_unix(service_date, gtfs_time):
    return service_epoch(service_date) + gtfs_seconds(gtfs_time)


def active_services(calendar, calendar_dates, service_date):
    """service_ids running on service_date, from calendar.txt + calendar_dates.txt rows."""
    day = date.fromisoformat(service_date)
    compact = day.strftime("%Y%m%d")
    weekday = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")[day.weekday()]
    active = {r["service_id"] for r in calendar
              if r["start_date"] <= compact <= r["end_date"] and r[weekday] == "1"}
    for r in calendar_dates:
        if r["date"] == compact:
            if r["exception_type"] == "1":
                active.add(r["service_id"])
            elif r["exception_type"] == "2":
                active.discard(r["service_id"])
    return active


def feed_to_rows(payload):
    """Flatten one GTFS-Realtime snapshot (.pb bytes) into bronze rows.

    One row per arrival/departure in each stop-time update. Nothing is filtered
    here except entities that are not trip updates.
    """
    feed = gtfs.FeedMessage()
    feed.ParseFromString(payload)
    feed_ts = feed.header.timestamp
    rows = []
    for entity in feed.entity:
        if entity.is_deleted or not entity.HasField("trip_update"):
            continue
        update = entity.trip_update
        trip = update.trip
        update_ts = update.timestamp if update.HasField("timestamp") and update.timestamp > 0 else None
        for stop in update.stop_time_update:
            for event_type in ("arrival", "departure"):
                if not stop.HasField(event_type):
                    continue
                event = getattr(stop, event_type)
                rows.append({
                    "trip_id": trip.trip_id,
                    "start_date": trip.start_date,  # YYYYMMDD = the service date
                    "trip_status": trip.schedule_relationship,
                    "stop_sequence": stop.stop_sequence if stop.HasField("stop_sequence") else None,
                    "stop_id": stop.stop_id,
                    "stop_status": stop.schedule_relationship,
                    "event_type": event_type,
                    "event_time": event.time if event.HasField("time") else None,
                    "uncertainty": event.uncertainty if event.HasField("uncertainty") else None,
                    "feed_timestamp": feed_ts,
                    "update_timestamp": update_ts,
                })
    return rows


def is_observation(row):
    """True if a bronze row is a real observation and not a prediction.

    Project rule: scheduled trip and stop, uncertainty explicitly 0, and an
    event time that had already happened when the snapshot was produced.
    """
    as_of = min(row["feed_timestamp"], row["update_timestamp"] or row["feed_timestamp"])
    return (row["trip_status"] == SCHEDULED_TRIP
            and row["stop_status"] == SCHEDULED_STOP
            and bool(row["trip_id"]) and bool(row["start_date"])
            and row["stop_sequence"] is not None
            and row["uncertainty"] == 0
            and row["event_time"] is not None and 0 < row["event_time"] <= as_of)


def recency(row):
    """Sort key: the newest snapshot wins when the same event is reported many times."""
    return (row["update_timestamp"] or row["feed_timestamp"], row["feed_timestamp"])
