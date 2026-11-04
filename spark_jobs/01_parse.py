"""Job 1, raw -> bronze: turn realtime snapshots into one row per observed stop event.

    archives --flatMap--> snapshots --flatMap--> stop events --filter--> observations
             --reduceByKey(newest)--> bronze (Parquet, one folder per service date)

Course concepts (lectures 09-11, lab 9):
- parallelize: one input record (and one task) per day's archive.
- flatMap/filter are narrow transformations, so Spark pipelines them in one stage.
- reduceByKey: the same event appears in hundreds of snapshots. Keeping the newest
  is commutative and associative, so Spark can combine on the map side before
  the shuffle (the "in-place combiner").
"""

import os
from pathlib import Path
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gtfs  # noqa: E402
from common import log_result, parse_args, spark_session  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

BRONZE = T.StructType([
    T.StructField("service_date", T.StringType()), T.StructField("trip_id", T.StringType()),
    T.StructField("stop_sequence", T.IntegerType()), T.StructField("event_type", T.StringType()),
    T.StructField("stop_id", T.StringType()), T.StructField("observed_unix", T.LongType()),
    T.StructField("feed_timestamp", T.LongType()),
])


def snapshots(archive_path):
    """Yield the bytes of every .pb snapshot in one day's 7z archive. Runs on a worker."""
    import py7zr
    with tempfile.TemporaryDirectory() as tmp:
        local = archive_path
        if archive_path.startswith("s3://"):  # on EMR: copy the archive from S3 first
            import boto3
            bucket, key = archive_path[5:].split("/", 1)
            local = os.path.join(tmp, "archive.7z")
            try:
                boto3.client("s3").download_file(bucket, key, local)
            except Exception:
                local = None
        if not local or not os.path.exists(local):
            print(f"No archive {archive_path}: skipping that day")  # e.g. 2026-09-27
            return
        with py7zr.SevenZipFile(local, mode="r") as archive:
            archive.extractall(path=os.path.join(tmp, "x"))
        for path in sorted(Path(tmp, "x").rglob("*.pb")):
            yield path.read_bytes()


def key_value(row):
    """(event identity, compact value) for reduceByKey."""
    service_date = f"{row['start_date'][:4]}-{row['start_date'][4:6]}-{row['start_date'][6:]}"
    key = (service_date, row["trip_id"], row["stop_sequence"], row["event_type"])
    return key, (gtfs.recency(row), row["stop_id"], row["event_time"], row["feed_timestamp"])


def newest(a, b):
    """Keep the observation from the newest snapshot. max() is commutative and associative."""
    return max(a, b)


def to_row(kv):
    (service_date, trip_id, stop_sequence, event_type), (_, stop_id, observed, feed_ts) = kv
    return service_date, trip_id, stop_sequence, event_type, stop_id, observed, feed_ts


def run(spark, data, operator, days, partitions=0):
    """partitions=0: parse each day's snapshots in the task that unpacked them (one task
    per day). partitions=N: first spread the snapshots over N partitions, so even one
    day can use every core, at the cost of shuffling the raw bytes (experiment E4)."""
    sc = spark.sparkContext
    wanted = set(days)  # an archive also holds the previous night's trips; skip other dates
    archives = [f"{data}/raw/{operator}/{day}/TripUpdates.7z" for day in days]
    snapshot_bytes = sc.parallelize(archives, len(archives)).flatMap(snapshots)  # ~6,000 per day
    if partitions:
        snapshot_bytes = snapshot_bytes.repartition(partitions)
    rows = (snapshot_bytes
            .flatMap(gtfs.feed_to_rows)   # snapshot -> every arrival/departure in it
            .filter(gtfs.is_observation)  # drop predictions, keep what happened
            .map(key_value)
            .filter(lambda kv: kv[0][0] in wanted)
            .reduceByKey(newest, sc.defaultParallelism)  # shuffle: one row per event
            .map(to_row))
    output = f"{data}/bronze/{operator}/observations"
    spark.createDataFrame(rows, BRONZE).write.mode("overwrite").partitionBy("service_date").parquet(output)
    return spark.read.parquet(output).where(f"service_date between '{days[0]}' and '{days[-1]}'").count()


def main():
    args = parse_args(__doc__)
    days = gtfs.dates_between(args.start, args.end)
    spark = spark_session("pendelkoll-01-parse", args.master)
    started = time.perf_counter()
    rows = run(spark, args.data, args.operator, days, args.partitions)
    log_result(spark, "01_parse", args, days, time.perf_counter() - started, rows)


if __name__ == "__main__":
    main()
