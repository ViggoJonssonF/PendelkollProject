"""Tests of the shared GTFS rules: time conversion, observations, calendars."""

from datetime import datetime, timezone
import unittest

from google.transit import gtfs_realtime_pb2 as gtfs

from spark_jobs.gtfs import (active_services, feed_to_rows, gtfs_seconds, is_observation,
                             scheduled_unix, service_epoch)

DAY = "2026-09-14"
SCHEDULED = int(datetime(2026, 9, 14, 6, tzinfo=timezone.utc).timestamp())  # 08:00 Stockholm


def snapshot(observed=SCHEDULED + 60, feed_ts=SCHEDULED + 120):
    """One TripUpdates snapshot: trip t1 arrived at stop s1 (sequence 1)."""
    feed = gtfs.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = feed_ts
    update = feed.entity.add(id="e1").trip_update
    update.trip.trip_id = "t1"
    update.trip.start_date = "20260914"
    update.timestamp = feed_ts
    stop = update.stop_time_update.add(stop_id="s1", stop_sequence=1)
    stop.arrival.time = observed
    stop.arrival.uncertainty = 0
    return feed


def rows(feed):
    return feed_to_rows(feed.SerializeToString())


class TimeTests(unittest.TestCase):
    def test_after_midnight_time_does_not_wrap(self):
        self.assertEqual(gtfs_seconds("25:15:30"), 90930)
        instant = scheduled_unix(DAY, "25:15:30")
        self.assertEqual(datetime.fromtimestamp(instant, timezone.utc).isoformat(), "2026-09-14T23:15:30+00:00")

    def test_dst_days_count_from_noon_minus_twelve_hours(self):
        spring = service_epoch("2026-03-29")
        autumn = service_epoch("2026-10-25")
        self.assertEqual(datetime.fromtimestamp(spring, timezone.utc).isoformat(), "2026-03-28T22:00:00+00:00")
        self.assertEqual(datetime.fromtimestamp(autumn, timezone.utc).isoformat(), "2026-10-24T23:00:00+00:00")

    def test_invalid_time_is_rejected(self):
        for value in ("08:61:00", "08:00:60", "-1:00:00", "", "08:00"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                gtfs_seconds(value)


class ObservationTests(unittest.TestCase):
    def test_flattens_one_row_per_event(self):
        feed = snapshot()
        feed.entity[0].trip_update.stop_time_update[0].departure.time = SCHEDULED + 90
        result = rows(feed)
        self.assertEqual([r["event_type"] for r in result], ["arrival", "departure"])
        self.assertEqual(result[0]["stop_sequence"], 1)

    def test_past_zero_uncertainty_event_is_observation(self):
        self.assertTrue(is_observation(rows(snapshot())[0]))

    def test_missing_uncertainty_is_not_zero(self):
        feed = snapshot()
        feed.entity[0].trip_update.stop_time_update[0].arrival.ClearField("uncertainty")
        self.assertFalse(is_observation(rows(feed)[0]))

    def test_future_event_is_a_prediction(self):
        self.assertFalse(is_observation(rows(snapshot(observed=SCHEDULED + 121))[0]))

    def test_trip_timestamp_also_limits_observation_time(self):
        feed = snapshot()
        feed.entity[0].trip_update.timestamp = SCHEDULED
        self.assertFalse(is_observation(rows(feed)[0]))

    def test_cancelled_trip_and_skipped_stop_are_not_observations(self):
        feed = snapshot()
        feed.entity[0].trip_update.trip.schedule_relationship = gtfs.TripDescriptor.CANCELED
        self.assertFalse(is_observation(rows(feed)[0]))
        feed = snapshot()
        feed.entity[0].trip_update.stop_time_update[0].schedule_relationship = gtfs.TripUpdate.StopTimeUpdate.SKIPPED
        self.assertFalse(is_observation(rows(feed)[0]))

    def test_missing_date_or_time_is_not_inferred(self):
        feed = snapshot()
        feed.entity[0].trip_update.trip.ClearField("start_date")
        self.assertFalse(is_observation(rows(feed)[0]))
        feed = snapshot()
        feed.entity[0].trip_update.stop_time_update[0].arrival.ClearField("time")
        self.assertFalse(is_observation(rows(feed)[0]))


class CalendarTests(unittest.TestCase):
    def test_calendar_exceptions_override_weekly_service(self):
        calendar = [{"service_id": "weekday", "monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1",
                     "friday": "1", "saturday": "0", "sunday": "0", "start_date": "20260101", "end_date": "20261231"}]
        self.assertEqual(active_services(calendar, [], DAY), {"weekday"})
        exceptions = [{"service_id": "weekday", "date": "20260914", "exception_type": "2"},
                      {"service_id": "extra", "date": "20260914", "exception_type": "1"}]
        self.assertEqual(active_services(calendar, exceptions, DAY), {"extra"})


if __name__ == "__main__":
    unittest.main()
