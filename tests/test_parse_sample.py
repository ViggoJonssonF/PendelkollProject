"""Tests of GTFS time conversion, observation eligibility and trip/stop joins."""

from collections import Counter
from copy import deepcopy
from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from google.transit import gtfs_realtime_pb2 as gtfs
import py7zr

from ingest.parse_sample import (active_services, collect_feed, gtfs_seconds,
                                 join_events, load_schedule, match_event,
                                 read_realtime, service_epoch)


DAY = "2026-09-14"
SCHEDULED = int(datetime(2026, 9, 14, 6, tzinfo=timezone.utc).timestamp())


def feed_at(observed=SCHEDULED + 60, feed_ts=SCHEDULED + 120):
    feed = gtfs.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = feed_ts
    entity = feed.entity.add(id="e1")
    update = entity.trip_update
    update.trip.trip_id = "t1"
    update.trip.start_date = "20260914"
    update.timestamp = feed_ts
    stop = update.stop_time_update.add(stop_id="s1", stop_sequence=1)
    stop.arrival.time = observed
    stop.arrival.uncertainty = 0
    stop.arrival.delay = observed - SCHEDULED
    return feed


def collect(feed, latest=None):
    latest = {} if latest is None else latest
    counts = Counter()
    collect_feed(feed, DAY, "sample.7z", "snapshot.pb", latest, counts)
    return latest, counts


def static_zip(path):
    files = {
        "agency.txt": "agency_id,agency_timezone\na1,Europe/Stockholm\n",
        "routes.txt": "route_id,agency_id,route_short_name,route_type\nr1,a1,40,100\n",
        "trips.txt": "trip_id,route_id,service_id,direction_id\nt1,r1,weekday,0\n",
        "stops.txt": "stop_id,stop_name\ns1,Central\ns2,Next stop\n",
        "stop_times.txt": "trip_id,stop_sequence,stop_id,arrival_time,departure_time,timepoint\nt1,1,s1,08:00:00,08:00:00,1\nt1,2,s2,08:05:00,08:05:00,1\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nweekday,1,1,1,1,1,0,0,20260101,20261231\n",
    }
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)


class TimeTests(unittest.TestCase):
    def test_after_midnight_time_does_not_wrap(self):
        self.assertEqual(gtfs_seconds("25:15:30"), 90930)
        instant = service_epoch(DAY, "Europe/Stockholm") + gtfs_seconds("25:15:30")
        self.assertEqual(datetime.fromtimestamp(instant, timezone.utc).isoformat(), "2026-09-14T23:15:30+00:00")

    def test_dst_service_anchor_is_twelve_elapsed_hours_before_local_noon(self):
        spring = service_epoch("2026-03-29", "Europe/Stockholm")
        autumn = service_epoch("2026-10-25", "Europe/Stockholm")
        self.assertEqual(datetime.fromtimestamp(spring, timezone.utc).isoformat(), "2026-03-28T22:00:00+00:00")
        self.assertEqual(datetime.fromtimestamp(autumn, timezone.utc).isoformat(), "2026-10-24T23:00:00+00:00")

    def test_invalid_time_is_rejected(self):
        for value in ("08:61:00", "08:00:60", "-1:00:00", "", "08:00"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                gtfs_seconds(value)


class EligibilityTests(unittest.TestCase):
    def test_missing_uncertainty_is_not_zero(self):
        feed = feed_at()
        feed.entity[0].trip_update.stop_time_update[0].arrival.ClearField("uncertainty")
        latest, counts = collect(feed)
        self.assertFalse(latest)
        self.assertEqual(counts["excluded_events_unknown_uncertainty"], 1)

    def test_zero_uncertainty_future_event_is_not_observed(self):
        latest, counts = collect(feed_at(observed=SCHEDULED + 121))
        self.assertFalse(latest)
        self.assertEqual(counts["excluded_events_in_future"], 1)

    def test_trip_timestamp_also_limits_observation_time(self):
        feed = feed_at()
        feed.entity[0].trip_update.timestamp = SCHEDULED
        self.assertFalse(collect(feed)[0])

    def test_latest_revision_wins_regardless_of_input_order(self):
        older = feed_at()
        newer = feed_at(observed=SCHEDULED + 30, feed_ts=SCHEDULED + 180)
        for feeds in ((older, newer), (newer, older)):
            latest = {}
            for feed in feeds:
                collect(feed, latest)
            self.assertEqual(len(latest), 1)
            self.assertEqual(next(iter(latest.values()))["observed_unix"], SCHEDULED + 30)

    def test_cancelled_trip_and_skipped_stop_are_excluded(self):
        feed = feed_at()
        feed.entity[0].trip_update.trip.schedule_relationship = gtfs.TripDescriptor.CANCELED
        self.assertFalse(collect(feed)[0])
        feed = feed_at()
        feed.entity[0].trip_update.stop_time_update[0].schedule_relationship = gtfs.TripUpdate.StopTimeUpdate.SKIPPED
        self.assertFalse(collect(feed)[0])

    def test_missing_date_and_delay_only_events_are_not_inferred(self):
        feed = feed_at()
        feed.entity[0].trip_update.trip.ClearField("start_date")
        self.assertFalse(collect(feed)[0])
        feed = feed_at()
        feed.entity[0].trip_update.stop_time_update[0].arrival.ClearField("time")
        self.assertFalse(collect(feed)[0])


class JoinTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.static = self.root / "static.zip"
        static_zip(self.static)
        self.schedule = load_schedule(self.static, DAY, {"t1"})
        self.latest, _ = collect(feed_at())
        self.event = next(iter(self.latest.values()))

    def test_join_has_correct_timezone_delay_and_identifier(self):
        rows, excluded = join_events(self.latest, self.schedule, DAY)
        self.assertFalse(excluded)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["scheduled_local"], "2026-09-14T08:00:00+02:00")
        self.assertEqual(row["delay_seconds"], 60)
        self.assertEqual(row["reported_delay_difference_seconds"], 0)
        self.assertEqual(row["stop_name"], "Central")

    def test_early_event_and_reported_delay_disagreement_preserved(self):
        self.event["observed_unix"] = SCHEDULED - 10
        row, reason = match_event(self.event, self.schedule, DAY)
        self.assertIsNone(reason)
        self.assertEqual(row["delay_seconds"], -10)
        self.assertEqual(row["reported_delay_difference_seconds"], -70)

    def test_stop_id_must_agree_with_sequence(self):
        self.event["stop_id"] = "s2"
        self.assertEqual(match_event(self.event, self.schedule, DAY)[1], "stop_id_sequence_mismatch")

    def test_repeated_stop_requires_sequence(self):
        self.event["stop_sequence"] = None
        self.schedule["by_stop"][("t1", "s1")].append(dict(self.schedule["by_sequence"][("t1", 1)], stop_sequence="3"))
        self.assertEqual(match_event(self.event, self.schedule, DAY)[1], "ambiguous_repeated_stop")

    def test_unique_stop_id_without_sequence_can_match(self):
        self.event["stop_sequence"] = None
        self.assertEqual(match_event(self.event, self.schedule, DAY)[0]["stop_sequence"], 1)

    def test_canonical_dedup_handles_sequence_only_and_id_only(self):
        copy = deepcopy(self.event)
        copy["stop_sequence"] = None
        rows, _ = join_events({"one": self.event, "two": copy}, self.schedule, DAY)
        self.assertEqual(len(rows), 1)

    def test_inactive_frequency_and_wrong_start_are_excluded(self):
        self.schedule["active"].clear()
        self.assertEqual(match_event(self.event, self.schedule, DAY)[1], "service_inactive_on_date")
        self.schedule["active"].add("weekday")
        self.schedule["frequencies"].add("t1")
        self.assertEqual(match_event(self.event, self.schedule, DAY)[1], "frequency_trip_not_supported")
        self.schedule["frequencies"].clear()
        self.event["trip_start_time"] = "08:30:00"
        self.assertEqual(match_event(self.event, self.schedule, DAY)[1], "trip_start_time_mismatch")

    def test_calendar_exceptions_override_weekly_service(self):
        with zipfile.ZipFile(self.static, "a") as archive:
            archive.writestr("calendar_dates.txt", "service_id,date,exception_type\nweekday,20260914,2\nextra,20260914,1\n")
        with zipfile.ZipFile(self.static) as archive:
            self.assertEqual(active_services(archive, DAY), {"extra"})

    def test_archive_to_matched_rows_and_duplicate_snapshot_filter(self):
        payload = feed_at().SerializeToString()
        archive_path = self.root / "sample.7z"
        with py7zr.SevenZipFile(archive_path, "w") as archive:
            archive.writestr(payload, "snapshots/one.pb")
            archive.writestr(payload, "snapshots/two.pb")
        latest, counts, _ = read_realtime([archive_path], DAY, self.root)
        rows, excluded = join_events(latest, self.schedule, DAY)
        self.assertEqual(len(rows), 1)
        self.assertFalse(excluded)
        self.assertEqual(counts["snapshot_files"], 2)
        self.assertEqual(counts["identical_snapshot_files_skipped"], 1)
        self.assertFalse(list(self.root.glob("parse-*")))

    def test_daily_coverage_cli_writes_reconciled_reports(self):
        import shutil
        import pyarrow.parquet as pq
        from ingest import coverage_report

        raw = self.root / "data" / "raw" / "sl" / DAY
        raw.mkdir(parents=True)
        shutil.copy2(self.static, raw / "static.zip")
        with py7zr.SevenZipFile(raw / "TripUpdates.7z", "w") as archive:
            archive.writestr(feed_at().SerializeToString(), "snapshot.pb")
        with patch.object(coverage_report, "ROOT", self.root), patch("sys.argv", ["coverage", "--date", DAY]), redirect_stdout(io.StringIO()):
            coverage_report.main()
        output = self.root / "data" / "reports" / "sl" / DAY
        report = json.loads((output / "coverage.json").read_text(encoding="utf-8"))
        self.assertEqual(report["totals"]["expected_events"], 4)
        self.assertEqual(report["totals"]["observed_events"], 1)
        self.assertEqual(report["totals"]["event_coverage_pct"], 25)
        self.assertEqual(pq.read_table(output / "observed_events.parquet").num_rows, 1)
        self.assertEqual(pq.read_table(output / "trip_coverage.parquet").num_rows, 1)
        self.assertTrue((output / "coverage.html").is_file())
        from ingest import quality_filter
        with patch.object(quality_filter, "ROOT", self.root), redirect_stdout(io.StringIO()):
            quality_report = quality_filter.run(DAY)
        quality = self.root / "data" / "quality" / "sl" / DAY
        original = pq.read_table(output / "observed_events.parquet")
        labelled = pq.read_table(quality / "labelled_events.parquet")
        self.assertTrue(original.equals(labelled.select(original.column_names)))
        self.assertEqual(pq.read_table(quality / "eligible_events.parquet").num_rows, 1)
        self.assertEqual(quality_report["totals"]["scheduled_passenger_events"], 4)
        self.assertEqual(quality_report["totals"]["after_coverage_pct"], 25)


if __name__ == "__main__":
    unittest.main()
