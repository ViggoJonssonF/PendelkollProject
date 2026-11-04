"""Load the gold Parquet table into PostgreSQL (replaces the previous contents).

Run: docker compose run --rm app python db/load.py
"""

import os
from pathlib import Path
import time

import psycopg
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
GOLD = ROOT / "data" / "gold" / "sl" / "departure_stats"
INDEX = ("CREATE INDEX IF NOT EXISTS departure_lookup "
         "ON departure_stats (route_name, stop_name, day_type, event_type)")


def main():
    started = time.perf_counter()
    table = pq.read_table(GOLD)
    columns = table.column_names
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
        cur.execute((ROOT / "db" / "schema.sql").read_text())
        cur.execute("TRUNCATE departure_stats")
        cur.execute("DROP INDEX IF EXISTS departure_lookup")  # faster bulk load without it
        with cur.copy(f"COPY departure_stats ({', '.join(columns)}) FROM STDIN") as copy:
            for batch in table.to_batches(50_000):
                for row in zip(*(col.to_pylist() for col in batch.columns)):
                    copy.write_row(row)
        cur.execute(INDEX)
        cur.execute("ANALYZE departure_stats")
    print(f"Loaded {table.num_rows:,} rows into departure_stats in {time.perf_counter() - started:.1f} s")


if __name__ == "__main__":
    main()
