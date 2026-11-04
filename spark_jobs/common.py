"""Driver-side helpers shared by the three Spark jobs: arguments, SparkSession, timing log."""

import argparse
import csv
from datetime import datetime
import os
from pathlib import Path

from pyspark.sql import SparkSession

RESULTS = Path(__file__).resolve().parents[1] / "experiments" / "results.csv"


def parse_args(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--data", default="data", help="Data root: a local folder or s3://bucket/prefix")
    parser.add_argument("--operator", default="sl")
    parser.add_argument("--start", default=os.getenv("START_DATE", "2026-09-14"), help="First service date")
    parser.add_argument("--end", default=os.getenv("END_DATE", "2026-10-09"), help="Last service date")
    parser.add_argument("--master", help="e.g. local[4] for 4 cores; omit on a cluster such as EMR")
    parser.add_argument("--label", default="", help="Free text saved with the timing, e.g. 'E2 4 cores'")
    parser.add_argument("--partitions", type=int, default=0,
                        help="01_parse only: spread snapshots over N partitions (0 = one task per day)")
    return parser.parse_args()


def _exists(path):
    if path.startswith("s3://"):
        import boto3
        bucket, key = path[5:].split("/", 1)
        return boto3.client("s3").list_objects_v2(Bucket=bucket, Prefix=key).get("KeyCount", 0) > 0
    return os.path.exists(path)


def available_days(data, operator, days):
    """Days whose realtime archive exists (KoDa's archives for 2026-09-27/28 are corrupt)."""
    return [day for day in days if _exists(f"{data}/raw/{operator}/{day}/TripUpdates.7z")]


def spark_session(app, master=None):
    builder = (SparkSession.builder.appName(app)
               # GTFS times are Stockholm local time.
               .config("spark.sql.session.timeZone", "Europe/Stockholm")
               # Rerunning some days replaces only those days' partitions.
               .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
               # Keep folder names like service_date=2026-09-14 as plain strings.
               .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false"))
    if master:  # local run: Spark driver and executors share one JVM
        builder = builder.master(master).config("spark.driver.memory", "8g")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addPyFile(str(Path(__file__).with_name("gtfs.py")))  # ship GTFS rules to workers
    return spark


def log_result(spark, job, args, days, seconds, rows):
    """Print the timing and append it to experiments/results.csv (when running locally)."""
    row = {"timestamp": datetime.now().isoformat(timespec="seconds"), "job": job, "label": args.label,
           "master": spark.sparkContext.master, "cores": spark.sparkContext.defaultParallelism,
           "days": len(days), "start": days[0], "end": days[-1],
           "seconds": round(seconds, 1), "rows_out": rows}
    print(f"[{job}] {len(days)} days, {row['cores']} cores: {rows:,} rows in {seconds:.1f} s")
    if args.data.startswith("s3://"):
        return  # on EMR the log lines above are the record
    new_file = not RESULTS.exists()
    with RESULTS.open("a", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(row))
        if new_file:
            writer.writeheader()
        writer.writerow(row)
