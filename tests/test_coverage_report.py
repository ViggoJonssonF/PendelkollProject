"""Coverage denominator and missing-data semantics, using a tiny timetable."""

import unittest

from google.transit import gtfs_realtime_pb2 as gtfs

from ingest.coverage_report import (FeedAudit, build_coverage, gap_metrics,
                                    needed_archives, passenger_event, transport_mode, temporal_order_checks)
from ingest.parse_sample import service_epoch


DAY = "2026-09-14"
BASE = service_epoch(DAY, "Europe/Stockholm")


def schedule_fixture():
    first = {"trip_id": "t1", "stop_id": "s1", "stop_sequence": "1", "arrival_time": "08:00:00",
             "departure_time": "08:00:00", "drop_off_type": "1", "pickup_type": "0", "timepoint": "1"}
    last = {"trip_id": "t1", "stop_id": "s2", "stop_sequence": "2", "arrival_time": "08:10:00",
            "departure_time": "08:10:00", "drop_off_type": "0", "pickup_type": "1", "timepoint": "0"}
    return {"trips": {"t1": {"route_id": "r1", "service_id": "active"}},
            "routes": {"r1": {"agency_id": "a1", "route_type": "700", "route_short_name": "1"}},
            "agencies": {"a1": {"agency_timezone": "Europe/Stockholm"}},
            "stops": {"s1": {"stop_name": "First"}, "s2": {"stop_name": "Last"}},
            "by_sequence": {("t1", 1): first, ("t1", 2): last}, "frequencies": set()}


class CoverageTests(unittest.TestCase):
    def setUp(self):
        self.schedule = schedule_fixture()
        self.audit = FeedAudit(DAY)
        self.audit.timestamps = {BASE + h * 60 for h in range(7 * 60, 10 * 60)}

    def test_terminal_non_passenger_events_are_excluded(self):
        first = self.schedule["by_sequence"][("t1", 1)]
        last = self.schedule["by_sequence"][("t1", 2)]
        self.assertFalse(passenger_event(first, "arrival"))
        self.assertTrue(passenger_event(first, "departure"))
        self.assertTrue(passenger_event(last, "arrival"))
        self.assertFalse(passenger_event(last, "departure"))

    def test_coverage_uses_full_schedule_not_only_observed_events(self):
        observed = {("t1", 1, "departure"): (60, 0, BASE + 8 * 3600 + 60)}
        result = build_coverage(self.schedule, observed, self.audit, DAY)
        totals = result["totals"]
        self.assertEqual(totals["expected_events"], 2)
        self.assertEqual(totals["observed_events"], 1)
        self.assertEqual(totals["event_coverage_pct"], 50)
        self.assertEqual(totals["trip_coverage_pct"], 100)
        self.assertEqual(totals["missing_events"], 1)
        self.assertEqual(totals["expected_approximate_schedule_events"], 1)

    def test_missing_trip_is_not_a_cancellation(self):
        result = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(result["trip_rows"][0]["status"], "not_seen_in_feed")
        self.assertFalse(result["trip_rows"][0]["cancellation_ever_reported"])
        self.assertEqual(result["totals"]["event_coverage_pct"], 0)

    def test_present_without_qualifying_observations_is_distinct(self):
        self.audit.seen.add("t1")
        result = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(result["trip_rows"][0]["status"], "present_in_feed_no_qualifying_observations")

    def test_cancellation_evidence_can_coexist_with_observations(self):
        self.audit.seen.add("t1")
        self.audit.cancelled.add("t1")
        without = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(without["trip_rows"][0]["status"], "cancellation_reported_no_observations")
        observed = {("t1", 1, "departure"): (0, 0, BASE + 8 * 3600)}
        with_events = build_coverage(self.schedule, observed, self.audit, DAY)
        self.assertEqual(with_events["totals"]["cancellation_message_and_observations"], 1)
        self.assertEqual(with_events["trip_rows"][0]["status"], "observed")

    def test_frequency_templates_are_not_counted_as_scheduled_trip_instances(self):
        self.schedule["frequencies"].add("t1")
        result = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(result["totals"]["unsupported_frequency_templates"], 1)
        self.assertIsNone(result["totals"]["event_coverage_pct"])
        self.assertIsNone(result["totals"]["trip_coverage_pct"])

    def test_missing_scheduled_time_does_not_inflate_event_denominator(self):
        self.schedule["by_sequence"][("t1", 2)]["arrival_time"] = ""
        result = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(result["totals"]["expected_events"], 1)
        self.assertEqual(result["totals"]["events_without_scheduled_time"], 1)

    def test_overnight_archives_extend_through_final_event_plus_hour(self):
        last = self.schedule["by_sequence"][("t1", 2)]
        last["arrival_time"] = last["departure_time"] = "29:58:00"
        specs = needed_archives(self.schedule, DAY, "sl")
        self.assertEqual(len(specs), 8)
        self.assertEqual(specs[0][1:], (DAY, None))
        self.assertEqual(specs[-1][1:], ("2026-09-15", 6))

    def test_outside_feed_span_is_visible(self):
        self.audit.timestamps = {BASE + 8 * 3600 + 10, BASE + 8 * 3600 + 100}
        result = build_coverage(self.schedule, {}, self.audit, DAY)
        self.assertEqual(result["totals"]["events_outside_feed_span"], 2)

    def test_gaps_include_uncovered_boundaries(self):
        result = gap_metrics({400, 500, 600}, 0, 1000)
        self.assertEqual(result["max_gap_seconds"], 400)
        self.assertEqual(result["gaps_over_five_minutes"], 2)

    def test_extended_route_types(self):
        self.assertEqual(transport_mode("401"), "Metro")
        self.assertEqual(transport_mode("100"), "Rail")
        self.assertEqual(transport_mode("900"), "Tram / light rail")
        self.assertEqual(transport_mode("1000"), "Ferry / water transport")

    def test_time_reversal_is_flagged_without_changing_coverage(self):
        observed = {("t1", 1, "departure"): (0, 0, BASE + 8 * 3600),
                    ("t1", 2, "arrival"): (-1200, 0, BASE + 7 * 3600 + 50 * 60)}
        result = build_coverage(self.schedule, observed, self.audit, DAY)
        self.assertEqual(result["totals"]["event_coverage_pct"], 100)
        self.assertTrue(result["trip_rows"][0]["temporal_order_warning"])
        self.assertEqual(result["temporal_order_checks"]["backward_transitions"], 1)
        self.assertEqual(result["temporal_order_checks"]["worst_transitions"][0]["backward_seconds"], 600)

    def test_time_order_does_not_compare_different_trips(self):
        observed = {("a", 1, "departure"): (0, 0, 100), ("b", 1, "arrival"): (0, 0, 50),
                    ("a", 1, "arrival"): (0, 0, 100), ("b", 2, "arrival"): (0, 0, 60)}
        self.assertEqual(temporal_order_checks(observed)["backward_transitions"], 0)

    def test_audit_ignores_other_service_dates(self):
        feed = gtfs.FeedMessage()
        feed.header.gtfs_realtime_version = "2.0"
        feed.header.timestamp = BASE + 3600
        trip = feed.entity.add(id="1").trip_update.trip
        trip.trip_id = "t1"
        trip.start_date = "20260913"
        trip.schedule_relationship = gtfs.TripDescriptor.CANCELED
        self.audit(feed)
        self.assertFalse(self.audit.cancelled)
        trip.start_date = "20260914"
        self.audit(feed)
        self.assertEqual(self.audit.cancelled, {"t1"})


if __name__ == "__main__":
    unittest.main()
