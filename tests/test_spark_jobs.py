"""End-to-end test of the three Spark jobs on a tiny fake day. Needs PySpark + Java,
so run it in Docker:  docker compose run --rm spark
"""

from datetime import datetime, timezone
import importlib
from pathlib import Path
import sys
import tempfile
import unittest

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

from google.transit import gtfs_realtime_pb2 as gtfs
import py7zr

ROOT = Path(__file__).resolve().parents[1]
DAY = "2026-09-14"  # a Monday
EIGHT = int(datetime(2026, 9, 14, 6, tzinfo=timezone.utc).timestamp())  # 08:00 Stockholm


def snapshot(feed_ts, events):
    """events: (trip_id, start_date, stop_sequence, stop_id, 'arrival'|'departure', time)."""
    feed = gtfs.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = feed_ts
    for i, (trip_id, start_date, seq, stop_id, kind, when) in enumerate(events):
        update = feed.entity.add(id=str(i)).trip_update
        update.trip.trip_id = trip_id
        update.trip.start_date = start_date
        stop = update.stop_time_update.add(stop_sequence=seq, stop_id=stop_id)
        getattr(stop, kind).time = when
        getattr(stop, kind).uncertainty = 0
    return feed.SerializeToString()


def write_day(raw):
    static = raw / "static"
    static.mkdir(parents=True)
    (static / "routes.txt").write_text("route_id,route_short_name,route_type\nr1,40,700\n")
    (static / "trips.txt").write_text("route_id,service_id,trip_id,direction_id\nr1,x,t1,0\nr1,x,t2,0\n")
    (static / "stops.txt").write_text("stop_id,stop_name\ns1,Central\ns2,Odenplan\n")
    (static / "stop_times.txt").write_text(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence,pickup_type,drop_off_type,stop_headsign\n"
        "t1,08:00:00,08:00:00,s1,1,0,1,Odenplan\nt1,08:05:00,08:05:00,s2,2,1,0,Odenplan\n"
        "t2,08:00:00,08:00:00,s1,1,0,1,Odenplan\nt2,08:05:00,08:05:00,s2,2,1,0,Odenplan\n")
    snapshots = [
        # t1 left s1 at 08:01:00 according to an early snapshot ...
        snapshot(EIGHT + 120, [("t1", "20260914", 1, "s1", "departure", EIGHT + 60)]),
        # ... and at 08:00:30 according to a newer one (the newest wins). It reached s2 6 min late.
        # t2's times run backwards (left s1 08:02, "arrived" s2 08:01), so t2 must be dropped.
        # The trip from 2026-09-13 belongs to another service date and must be ignored.
        snapshot(EIGHT + 900, [("t1", "20260914", 1, "s1", "departure", EIGHT + 30),
                               ("t1", "20260914", 2, "s2", "arrival", EIGHT + 300 + 360),
                               ("t2", "20260914", 1, "s1", "departure", EIGHT + 120),
                               ("t2", "20260914", 2, "s2", "arrival", EIGHT + 60),
                               ("t9", "20260913", 1, "s1", "departure", EIGHT)]),
    ]
    with py7zr.SevenZipFile(raw / "TripUpdates.7z", "w") as archive:
        for i, payload in enumerate(snapshots):
            archive.writestr(payload, f"snapshots/{i}.pb")


@unittest.skipIf(pyspark is None, "PySpark not installed: run in Docker")
class SparkPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, str(ROOT / "spark_jobs"))
        cls.jobs = [importlib.import_module(f"spark_jobs.{name}")
                    for name in ("01_parse", "02_stop_events", "03_aggregate")]
        from common import spark_session
        cls.spark = spark_session("pendelkoll-test", "local[2]")
        cls.temp = tempfile.TemporaryDirectory()
        cls.data = cls.temp.name
        write_day(Path(cls.data) / "raw" / "sl" / DAY)
        cls.counts = [job.run(cls.spark, cls.data, "sl", [DAY]) for job in cls.jobs]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temp.cleanup()

    def test_row_counts_per_layer(self):
        bronze, silver, gold = self.counts
        self.assertEqual(bronze, 4)  # t1 x2 + t2 x2; duplicates and other dates removed
        self.assertEqual(silver, 2)  # t2 dropped for running backwards
        self.assertEqual(gold, 2)

    def test_newest_snapshot_wins_and_delay_uses_timetable(self):
        rows = {r["stop_name"]: r for r in self.spark.read.parquet(f"{self.data}/silver/sl/stop_events").collect()}
        self.assertEqual(rows["Central"]["delay_seconds"], 30)
        self.assertEqual(rows["Odenplan"]["delay_seconds"], 360)
        self.assertEqual(rows["Central"]["day_type"], "weekday")
        self.assertEqual(rows["Central"]["route_name"], "40")

    def test_gold_reliability(self):
        rows = {r["stop_name"]: r for r in self.spark.read.parquet(f"{self.data}/gold/sl/departure_stats").collect()}
        self.assertEqual((rows["Central"]["on_time_pct"], rows["Central"]["mean_delay_s"]), (100.0, 30.0))
        self.assertEqual((rows["Odenplan"]["on_time_pct"], rows["Odenplan"]["late_5min_pct"]), (0.0, 100.0))


if __name__ == "__main__":
    unittest.main()
