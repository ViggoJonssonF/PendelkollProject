"""Experiment E5: is the app fast enough, and what does the database index buy us?

Simulates 1, 10 and 50 users who search at the same time. Each search is the app's
real query (queries.departures: open a connection, run the SQL, build a DataFrame)
for a random line + stop + day type. We measure every search's latency, with and
without the index on (route_name, stop_name, day_type, event_type), 3 times each.

Run (database must be loaded):
    docker compose run --rm app python experiments/e5_app_latency.py
Results are appended to experiments/e5_results.csv.
"""

from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime
import os
from pathlib import Path
import random
import statistics
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "app"), str(ROOT / "db")]
import psycopg  # noqa: E402
import queries  # noqa: E402  (the app's own SQL)
from load import INDEX  # noqa: E402  (the index the loader creates)

USERS = [1, 10, 50]
SEARCHES_PER_USER = 40
REPEATS = 3
RESULTS = ROOT / "experiments" / "e5_results.csv"


def sql(statement):
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        cursor = conn.execute(statement)
        return cursor.fetchall() if cursor.description else None  # CREATE/DROP return no rows


def set_index(on):
    sql(INDEX if on else "DROP INDEX IF EXISTS departure_lookup")
    sql("ANALYZE departure_stats")


def timed_search(search):
    started = time.perf_counter()
    queries.departures(*search)
    return (time.perf_counter() - started) * 1000  # ms


def run_load(users, searches):
    """users threads each run SEARCHES_PER_USER searches; returns latencies and wall time."""
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=users) as pool:
        latencies = list(pool.map(timed_search, searches[: users * SEARCHES_PER_USER]))
    return latencies, time.perf_counter() - started


def main():
    combos = sql("SELECT DISTINCT route_name, stop_name, day_type FROM departure_stats "
                 "WHERE event_type = 'departure' AND route_name IS NOT NULL AND stop_name IS NOT NULL")
    rng = random.Random(4651)  # same searches every time we run the experiment
    searches = [rng.choice(combos) for _ in range(max(USERS) * SEARCHES_PER_USER)]
    print(f"{len(combos):,} possible searches; {len(searches)} sampled")

    new_file = not RESULTS.exists()
    try:
        with RESULTS.open("a", newline="") as handle:
            writer = csv.writer(handle)
            if new_file:
                writer.writerow(["timestamp", "index", "users", "repeat", "searches",
                                 "p50_ms", "p95_ms", "mean_ms", "searches_per_s"])
            for index_on in (True, False):
                set_index(index_on)
                run_load(1, searches[:20])  # warm-up: fill PostgreSQL's cache first
                for users in USERS:
                    for repeat in range(1, REPEATS + 1):
                        latencies, wall = run_load(users, searches)
                        p50 = statistics.median(latencies)
                        p95 = statistics.quantiles(latencies, n=20)[-1]
                        row = [datetime.now().isoformat(timespec="seconds"), index_on, users, repeat,
                               len(latencies), round(p50, 1), round(p95, 1),
                               round(statistics.mean(latencies), 1), round(len(latencies) / wall, 1)]
                        writer.writerow(row)
                        handle.flush()
                        print(f"index={index_on!s:5} users={users:2} #{repeat}: "
                              f"p50 {p50:7.1f} ms  p95 {p95:7.1f} ms  {row[-1]:6.1f} searches/s")
    finally:
        set_index(True)  # always leave the app with its index


if __name__ == "__main__":
    main()
