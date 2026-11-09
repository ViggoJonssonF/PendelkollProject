"""All SQL used by the app. Each function returns a pandas DataFrame."""

import os

import pandas as pd
import psycopg

MODES = {"401": "Metro", "100": "Train", "700": "Bus", "900": "Tram", "1000": "Ferry"}


def _query(sql, params=()):
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def lines():
    return _query("""
        SELECT DISTINCT route_name, route_type
        FROM departure_stats
        WHERE event_type = 'departure' AND route_name IS NOT NULL""")


def stops(route_name, route_type):
    return _query("""
        SELECT DISTINCT stop_name
        FROM departure_stats
        WHERE route_name = %s AND route_type = %s AND event_type = 'departure' AND stop_name IS NOT NULL
        ORDER BY stop_name""", (route_name, route_type))


def departures(route_name, stop_name, day_type):
    return _query("""
        SELECT route_type, scheduled_time, headsign, observations, on_time_pct, late_5min_pct, mean_delay_s
        FROM departure_stats
        WHERE route_name = %s AND stop_name = %s AND day_type = %s AND event_type = 'departure'
        ORDER BY scheduled_time""", (route_name, stop_name, day_type))
