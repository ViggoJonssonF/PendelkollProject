"""Quality-policy boundaries, whole-trip quarantine and unchanged denominators."""

import unittest

import pandas as pd
import pyarrow as pa

from ingest.parse_sample import SCHEMA
from ingest.quality_filter import annotate_events, apply_passenger_scope, summarize


def event(trip="a", sequence=1, kind="arrival", observed=1000, scheduled=1000, day="2026-09-14", **changes):
    row = {name: None for name in SCHEMA.names}
    row.update(service_date=day, trip_id=trip, stop_sequence=sequence, stop_id="s1", event_type=kind,
               observed_unix=observed, scheduled_unix=scheduled, delay_seconds=observed - scheduled,
               feed_timestamp=10000, trip_update_timestamp=9999, uncertainty_seconds=0,
               reported_delay_seconds=observed - scheduled, scheduled_timepoint="1")
    row.update(changes)
    return row


def annotate(rows):
    return annotate_events(pa.Table.from_pylist(rows, schema=SCHEMA))


class QualityTests(unittest.TestCase):
    def test_chronology_quarantines_whole_trip_and_flags_both_endpoints(self):
        frame, diagnostics = annotate([event(sequence=1, observed=1000), event(sequence=2, observed=900),
                                       event(sequence=3, observed=1100), event(trip="b", observed=500)])
        self.assertEqual(frame["quality_accepted"].tolist(), [False, False, False, True])
        self.assertEqual(frame["flag_conflict_endpoint"].tolist(), [True, True, False, False])
        self.assertEqual(diagnostics["quarantined_trip_instances"], 1)

    def test_equal_arrival_and_departure_allowed(self):
        frame, _ = annotate([event(), event(kind="departure")])
        self.assertTrue(frame["quality_accepted"].all())

    def test_departure_before_arrival_is_conflict_even_if_source_order_reversed(self):
        frame, _ = annotate([event(kind="departure", observed=900), event(observed=1000)])
        self.assertTrue(frame["flag_conflict_endpoint"].all())

    def test_service_dates_separate_same_trip_identifier(self):
        frame, diagnostic = annotate([event(sequence=1, observed=1000), event(sequence=2, observed=900, day="2026-09-15")])
        self.assertTrue(frame["quality_accepted"].all())
        self.assertEqual(diagnostic["backward_transitions"], 0)

    def test_large_delays_are_not_automatically_excluded(self):
        frame, _ = annotate([event(observed=6000), event(trip="b", observed=100, scheduled=2000)])
        self.assertTrue(frame["flag_extreme_delay"].all())
        self.assertTrue(frame["quality_accepted"].all())

    def test_extreme_delay_thresholds_are_strict(self):
        frame, _ = annotate([event(trip=str(d), observed=4000+d, scheduled=4000) for d in [-901, -900, 1800, 1801]])
        self.assertEqual(frame["flag_extreme_delay"].tolist(), [True, False, False, True])

    def test_approximate_times_and_reported_mismatch_are_warning_only(self):
        frame, _ = annotate([event(scheduled_timepoint="0", reported_delay_seconds=30)])
        self.assertTrue(frame.loc[0, "flag_approximate_schedule"])
        self.assertTrue(frame.loc[0, "flag_reported_delay_difference"])
        self.assertTrue(frame.loc[0, "quality_accepted"])

    def test_optional_reported_delay_and_trip_timestamp_can_be_missing(self):
        frame, _ = annotate([event(reported_delay_seconds=None, trip_update_timestamp=None)])
        self.assertFalse(frame.loc[0, "flag_reported_delay_difference"])
        self.assertTrue(frame.loc[0, "quality_accepted"])

    def test_missing_uncertainty_and_future_timestamp_are_blocking(self):
        rows = [event(trip="a", uncertainty_seconds=None), event(trip="b", observed=11000),
                event(trip="c", trip_update_timestamp=500), event(trip="d", delay_seconds=3)]
        frame, _ = annotate(rows)
        self.assertTrue(frame["flag_invalid_observation"].all())
        self.assertFalse(frame["quality_accepted"].any())

    def test_source_order_and_values_preserved(self):
        rows = [event(sequence=3, observed=1200), event(sequence=1, observed=1000), event(sequence=2, observed=1100)]
        frame, _ = annotate(rows)
        self.assertEqual(frame["stop_sequence"].tolist(), [3, 1, 2])
        self.assertEqual(frame["observed_unix"].tolist(), [1200, 1000, 1100])
        self.assertTrue(frame["quality_accepted"].all())

    def test_duplicate_identities_fail_instead_of_multiplying_events(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            annotate([event(), event()])

    def test_nonpassenger_event_remains_labelled_but_ineligible(self):
        frame, _ = annotate([event(), event(kind="departure")])
        schedule = {"by_sequence": {("a", 1): {"arrival_time": "08:00:00", "departure_time": "08:00:00",
                                                "drop_off_type": "1", "pickup_type": "0"}}}
        frame = apply_passenger_scope(frame, schedule, "2026-09-14")
        self.assertEqual(frame["eligible_for_reliability"].tolist(), [False, True])
        self.assertEqual(frame["quality_status"].tolist(), ["accepted", "accepted"])

    def test_missing_static_match_fails(self):
        frame, _ = annotate([event()])
        with self.assertRaisesRegex(ValueError, "static timetable"):
            apply_passenger_scope(frame, {"by_sequence": {}}, "2026-09-14")

    def test_scheduled_denominator_and_missing_events_do_not_shrink(self):
        frame, diagnostics = annotate([event(sequence=1), event(sequence=2, observed=900), event(trip="b")])
        frame["is_passenger_event"] = True
        frame["eligible_for_reliability"] = frame["quality_accepted"]
        trips = pd.DataFrame([{"trip_id": "a", "mode": "Bus", "expected_events": 4, "observed_events": 2, "missing_events": 2},
                              {"trip_id": "b", "mode": "Bus", "expected_events": 3, "observed_events": 1, "missing_events": 2}])
        baseline = {"totals": {"observed_events": 3, "expected_events": 7}}
        report, impact = summarize(frame, trips, baseline, diagnostics)
        t = report["totals"]
        self.assertEqual((t["accepted_passenger_events"], t["quarantined_passenger_events"], t["missing_passenger_events"]), (1,2,4))
        self.assertEqual(t["scheduled_passenger_events"], 7)
        self.assertEqual(impact["expected_events"].tolist(), [4,3])

    def test_stale_baseline_is_rejected(self):
        frame, diagnostics = annotate([event()])
        frame["is_passenger_event"] = frame["eligible_for_reliability"] = True
        trips = pd.DataFrame([{"trip_id": "a", "mode": "Bus", "expected_events": 3, "observed_events": 2, "missing_events": 1}])
        with self.assertRaisesRegex(ValueError, "baseline"):
            summarize(frame, trips, {"totals": {"observed_events": 2, "expected_events": 3}}, diagnostics)


if __name__ == "__main__":
    unittest.main()
