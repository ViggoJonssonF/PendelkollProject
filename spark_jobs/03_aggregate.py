"""Job 3, silver -> gold: reliability statistics for every scheduled departure.

A "departure" is the same line, direction, stop, event and timetable time on the
same type of day (weekday / saturday / sunday), across all days in the period.

    (departure key, (1, on_time, late_5min, delay))  --reduceByKey(add)-->
    (departure key, (n, on_time, late_5min, delay_sum))  -->  on_time_pct, mean delay

Course concept (lab 5, Q1 "rating trap"): never average averages. We send the
mergeable summary (count, sums) through the shuffle and divide only at the end.
Adding tuples is commutative and associative, so Spark combines on the map side.
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gtfs  # noqa: E402
from common import available_days, log_result, parse_args, spark_session  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

ON_TIME_EARLY_S = -60   # leaving more than 1 minute early is not "on time"
ON_TIME_LATE_S = 180    # up to 3 minutes late counts as on time
LATE_S = 300            # "more than 5 minutes late"

KEY = ["route_id", "route_name", "route_type", "direction_id", "headsign", "stop_id", "stop_name",
       "event_type", "scheduled_time", "day_type"]
GOLD = T.StructType([T.StructField(name, T.StringType()) for name in KEY] + [
    T.StructField("observations", T.LongType()), T.StructField("on_time_pct", T.DoubleType()),
    T.StructField("late_5min_pct", T.DoubleType()), T.StructField("mean_delay_s", T.DoubleType()),
])


def to_pair(row):
    delay = row["delay_seconds"]
    on_time = 1 if ON_TIME_EARLY_S <= delay <= ON_TIME_LATE_S else 0
    late = 1 if delay > LATE_S else 0
    return tuple(row[k] for k in KEY), (1, on_time, late, delay)


def add(a, b):
    return a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3]


def to_gold(kv):
    key, (n, on_time, late, delay_sum) = kv
    return (*key, n, round(100 * on_time / n, 1), round(100 * late / n, 1), round(delay_sum / n, 1))


def run(spark, data, operator, days):
    silver = (spark.read.parquet(f"{data}/silver/{operator}/stop_events")
              .where(f"service_date between '{days[0]}' and '{days[-1]}'")
              .select(*KEY, "delay_seconds"))
    gold = silver.rdd.map(to_pair).reduceByKey(add).map(to_gold)
    output = f"{data}/gold/{operator}/departure_stats"
    spark.createDataFrame(gold, GOLD).write.mode("overwrite").parquet(output)
    return spark.read.parquet(output).count()


def main():
    args = parse_args(__doc__)
    days = available_days(args.data, args.operator, gtfs.dates_between(args.start, args.end))
    spark = spark_session("pendelkoll-03-aggregate", args.master)
    started = time.perf_counter()
    rows = run(spark, args.data, args.operator, days)
    log_result(spark, "03_aggregate", args, days, time.perf_counter() - started, rows)


if __name__ == "__main__":
    main()
