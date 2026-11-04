"""End-to-end test of the single-machine baseline on a tiny fake day."""

from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import py7zr

from experiments import baseline_python
from test_gtfs import DAY, SCHEDULED, snapshot


def write_static(path):
    files = {
        "routes.txt": "route_id,route_short_name,route_type\nr1,40,100\n",
        "trips.txt": "trip_id,route_id,service_id,direction_id\nt1,r1,weekday,0\n",
        "stops.txt": "stop_id,stop_name\ns1,Central\ns2,Next stop\n",
        "stop_times.txt": "trip_id,stop_sequence,stop_id,arrival_time,departure_time\n"
                          "t1,1,s1,08:00:00,08:00:00\nt1,2,s2,08:05:00,08:05:00\n",
        "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "weekday,1,1,1,1,1,0,0,20260101,20261231\n",
    }
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)


class BaselineTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw = self.root / "data" / "raw" / "sl" / DAY
        self.raw.mkdir(parents=True)
        write_static(self.raw / "static.zip")

    def run_baseline(self, *feeds):
        with py7zr.SevenZipFile(self.raw / "TripUpdates.7z", "w") as archive:
            for i, feed in enumerate(feeds):
                archive.writestr(feed.SerializeToString(), f"snapshots/{i}.pb")
        with patch.object(baseline_python, "ROOT", self.root), redirect_stdout(io.StringIO()):
            return baseline_python.run(DAY)[0]

    def test_newest_snapshot_wins_and_delay_uses_timetable(self):
        older = snapshot(observed=SCHEDULED + 60)
        newer = snapshot(observed=SCHEDULED + 30, feed_ts=SCHEDULED + 180)
        rows = self.run_baseline(newer, older)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["delay_seconds"], 30)
        self.assertEqual(rows[0]["stop_name"], "Central")
        self.assertTrue((self.root / "data" / "silver" / "sl" / DAY / "baseline_stop_events.parquet").is_file())

    def test_stop_id_must_agree_with_timetable(self):
        feed = snapshot()
        feed.entity[0].trip_update.stop_time_update[0].stop_id = "s2"
        self.assertEqual(self.run_baseline(feed), [])

    def test_trip_from_other_service_date_is_ignored(self):
        feed = snapshot()
        feed.entity[0].trip_update.trip.start_date = "20260913"
        self.assertEqual(self.run_baseline(feed), [])


if __name__ == "__main__":
    unittest.main()
