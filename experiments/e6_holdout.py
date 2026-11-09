"""E6: does the departure the app recommends stay reliable on days it has not seen?

We split the weekdays into two periods. In one period (train) we pick the most reliable
departure for every line, stop, destination and 3-hour window, with the same rule as the
app. In the other period (test) we measure how that departure actually did, and compare
it with the average departure in the same window. Then the two periods swap roles.

Rules compared: the minimum number of observed train days a departure needs to be picked.

Run from the repository root:
    docker compose run --rm spark python experiments/e6_holdout.py
"""

import csv
import importlib
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark_jobs"))
from common import spark_session  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402

aggregate = importlib.import_module("03_aggregate")

LAST_DAY_OF_FIRST_PERIOD = "2026-09-25"  # 10 weekdays before, 9 weekdays after (27-28 Sep are missing)
MIN_TRAIN_DAYS = [1, 5, 8]               # the rules we compare
MIN_TEST_DAYS = 3                        # a departure must be seen this often to be judged
SOLID_TRAIN_DAYS = max(MIN_TRAIN_DAYS)   # every window needs one departure this well observed
OUTPUT = ROOT / "experiments" / "e6_results.csv"


def departure_stats(spark, data):
    """One row per departure, with on-time counts for each of the two periods."""
    on_time = F.col("delay_seconds").between(aggregate.ON_TIME_EARLY_S, aggregate.ON_TIME_LATE_S)
    first = F.col("service_date") <= LAST_DAY_OF_FIRST_PERIOD
    count_if = lambda condition: F.sum(F.when(condition, 1).otherwise(0))
    return (spark.read.parquet(f"{data}/silver/sl/stop_events")
            .where("event_type = 'departure' AND day_type = 'weekday'")
            .groupBy("route_name", "route_type", "stop_id", "stop_name", "headsign", "scheduled_time")
            .agg(count_if(first).alias("n_first"), count_if(first & on_time).alias("on_first"),
                 count_if(~first).alias("n_second"), count_if(~first & on_time).alias("on_second"),
                 F.sum(F.when(first, F.col("delay_seconds")).otherwise(0)).alias("delay_first"),
                 F.sum(F.when(~first, F.col("delay_seconds")).otherwise(0)).alias("delay_second"))
            .withColumn("window", F.floor(F.substring("scheduled_time", 1, 2).cast("int") / 3)))


def evaluate(stats, train, test, min_train):
    """Pick one departure per window on the train period and score it on the test period."""
    group = ["route_name", "stop_name", "headsign", "window"]
    candidates = (stats.where(F.col(f"n_{train}") >= 1).where(F.col(f"n_{test}") >= MIN_TEST_DAYS)
                  .withColumn("train_pct", 100 * F.col(f"on_{train}") / F.col(f"n_{train}"))
                  .withColumn("train_delay", F.col(f"delay_{train}") / F.col(f"n_{train}"))
                  .withColumn("test_pct", 100 * F.col(f"on_{test}") / F.col(f"n_{test}")))
    windows = (candidates.groupBy(group)
               .agg(F.count("*").alias("departures"), F.avg("test_pct").alias("average_test_pct"),
                    F.max(f"n_{train}").alias("most_days"))
               .where(f"departures >= 2 AND most_days >= {SOLID_TRAIN_DAYS}"))
    order = Window.partitionBy(group).orderBy(F.desc("train_pct"), "train_delay", "scheduled_time")
    picked = (candidates.where(F.col(f"n_{train}") >= min_train)
              .withColumn("rank", F.row_number().over(order)).where("rank = 1")
              .join(windows, group))
    return picked.agg(F.count("*").alias("windows"), F.avg("train_pct").alias("claimed"),
                      F.avg("test_pct").alias("measured"), F.avg("average_test_pct").alias("average"),
                      F.avg(F.when(F.col("train_pct") == 100, 100).otherwise(0)).alias("share_100"),
                      F.avg(F.when(F.col("test_pct") >= F.col("average_test_pct"), 100).otherwise(0)).alias("at_least_average")
                      ).first()


def main():
    data = os.environ.get("DATA", str(ROOT / "data"))
    spark = spark_session("pendelkoll-e6", "local[*]")
    stats = departure_stats(spark, data).cache()
    with OUTPUT.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["train", "test", "min_train_days", "windows", "claimed_pct", "measured_pct",
                         "average_departure_pct", "share_claiming_100", "share_at_least_average"])
        for train, test in [("first", "second"), ("second", "first")]:
            for min_train in MIN_TRAIN_DAYS:
                r = evaluate(stats, train, test, min_train)
                row = [train, test, min_train, r["windows"], round(r["claimed"], 1), round(r["measured"], 1),
                       round(r["average"], 1), round(r["share_100"], 1), round(r["at_least_average"], 1)]
                writer.writerow(row)
                print(row, flush=True)


if __name__ == "__main__":
    main()
