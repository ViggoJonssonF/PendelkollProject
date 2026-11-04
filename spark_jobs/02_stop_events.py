"""Job 2, bronze -> silver: match observations to the timetable and compute delays.

    observations JOIN stop_times (service_date, trip_id, stop_sequence)
                 JOIN trips, broadcast(routes), broadcast(stops)
    delay = observed time - timetable time
    drop trips whose observed times go backwards (bad data, see experiments/README.md)

Course concepts: a shuffle join of two large datasets (observations x timetable),
broadcast joins for the small lookup tables (lecture 11: broadcast variables),
and a window function to check the order of events within each trip.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gtfs  # noqa: E402
from common import available_days, log_result, parse_args, spark_session  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402


def read_timetable(spark, data, operator, days, name, columns):
    """One timetable file for every day, with the day added as service_date."""
    frames = [spark.read.csv(f"{data}/raw/{operator}/{day}/static/{name}", header=True)
              .select(*columns).withColumn("service_date", F.lit(day)) for day in days]
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def gtfs_seconds(column):
    """'25:15:30' -> 90930 seconds, in Spark SQL (times can pass 24:00)."""
    parts = F.split(column, ":")
    return parts[0].cast("int") * 3600 + parts[1].cast("int") * 60 + parts[2].cast("int")


def run(spark, data, operator, days):
    observations = (spark.read.parquet(f"{data}/bronze/{operator}/observations")
                    .where(F.col("service_date").isin(days)))
    # Only read timetables for days that have observations (a day can be missing).
    days = sorted(r["service_date"] for r in observations.select("service_date").distinct().collect())
    stop_times = read_timetable(spark, data, operator, days, "stop_times.txt",
                                ["trip_id", "stop_sequence", "stop_id", "arrival_time",
                                 "departure_time", "pickup_type", "drop_off_type", "stop_headsign"])
    trips = read_timetable(spark, data, operator, days, "trips.txt", ["trip_id", "route_id", "direction_id"])
    # Route and stop names barely change: one copy of each is small enough to broadcast.
    routes = (read_timetable(spark, data, operator, days, "routes.txt",
                             ["route_id", "route_short_name", "route_type"])
              .drop("service_date").dropDuplicates(["route_id"]))
    stops = (read_timetable(spark, data, operator, days, "stops.txt", ["stop_id", "stop_name"])
             .drop("service_date").dropDuplicates(["stop_id"]))

    planned = stop_times.withColumn("stop_sequence", F.col("stop_sequence").cast("int"))
    events = (observations.alias("o")
              .join(planned.alias("p"), ["service_date", "trip_id", "stop_sequence"])
              .where((F.col("o.stop_id") == "") | (F.col("o.stop_id") == F.col("p.stop_id")))
              .select("service_date", "trip_id", "stop_sequence", "event_type", "observed_unix",
                      F.col("p.stop_id").alias("stop_id"), "pickup_type", "drop_off_type",
                      F.col("stop_headsign").alias("headsign"),  # "towards ..." shown to passengers
                      F.when(F.col("event_type") == "arrival", F.col("arrival_time"))
                       .otherwise(F.col("departure_time")).alias("scheduled_time"))
              .where(F.col("scheduled_time").isNotNull())
              .cache())  # used twice below: cache instead of recomputing the join (lecture 11)

    # Quality rule: if a trip's observed times run backwards, we cannot tell which
    # event is wrong, so the whole trip is dropped (0.4% of trips on our test day).
    order = Window.partitionBy("service_date", "trip_id").orderBy(
        "stop_sequence", F.when(F.col("event_type") == "arrival", 0).otherwise(1))
    backwards = (events.withColumn("previous", F.lag("observed_unix").over(order))
                 .where(F.col("observed_unix") < F.col("previous"))
                 .select("service_date", "trip_id").distinct())
    events = events.join(backwards, ["service_date", "trip_id"], "left_anti")

    # Only events passengers care about: no "departure" where nobody may board, etc.
    events = events.where(~(((F.col("event_type") == "departure") & (F.col("pickup_type") == "1")) |
                            ((F.col("event_type") == "arrival") & (F.col("drop_off_type") == "1"))))

    # GTFS times count from noon minus 12 h on the service date (correct across DST).
    noon = F.unix_timestamp(F.concat(F.col("service_date"), F.lit(" 12:00:00")))
    scheduled_unix = noon - 12 * 3600 + gtfs_seconds(F.col("scheduled_time"))
    weekday = F.dayofweek(F.col("service_date"))  # 1 = Sunday, 7 = Saturday
    silver = (events.join(trips, ["service_date", "trip_id"])
              .join(F.broadcast(routes), "route_id")
              .join(F.broadcast(stops), "stop_id", "left")
              .withColumn("scheduled_unix", scheduled_unix)
              .withColumn("delay_seconds", F.col("observed_unix") - F.col("scheduled_unix"))
              .withColumn("day_type", F.when(weekday == 1, "sunday").when(weekday == 7, "saturday")
                          .otherwise("weekday"))
              .select("service_date", "day_type", "trip_id", "route_id",
                      F.col("route_short_name").alias("route_name"), "route_type", "direction_id",
                      "stop_sequence", "stop_id", "stop_name", "headsign", "event_type", "scheduled_time",
                      "scheduled_unix", "observed_unix", "delay_seconds"))

    output = f"{data}/silver/{operator}/stop_events"
    silver.write.mode("overwrite").partitionBy("service_date").parquet(output)
    return spark.read.parquet(output).where(F.col("service_date").isin(days)).count()


def main():
    args = parse_args(__doc__)
    days = available_days(args.data, args.operator, gtfs.dates_between(args.start, args.end))
    spark = spark_session("pendelkoll-02-stop-events", args.master)
    started = time.perf_counter()
    rows = run(spark, args.data, args.operator, days)
    log_result(spark, "02_stop_events", args, days, time.perf_counter() - started, rows)


if __name__ == "__main__":
    main()
