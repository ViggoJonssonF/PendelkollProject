"""Pendelkoll: which departure should I actually take?

Run: docker compose up app   ->   http://localhost:8501
"""

import math

import streamlit as st

import queries

st.set_page_config(page_title="Pendelkoll", page_icon="🚆", layout="wide")
st.title("Pendelkoll")
st.caption("How reliable is each SL departure? Based on observed real-time data from "
           "14 Sep to 9 Oct 2026 (KoDa, Trafiklab).")

lines = queries.lines()
lines["label"] = lines["route_type"].map(queries.MODES).fillna("Line") + " " + lines["route_name"]
lines["order"] = lines["route_name"].str.extract(r"(\d+)", expand=False).astype(float)
lines = lines.sort_values(["order", "route_name"])

left, middle, right = st.columns(3)
line = left.selectbox("Line", lines["label"], index=None, placeholder="e.g. Bus 4")
if line is None:
    st.stop()
chosen = lines.loc[lines["label"] == line].iloc[0]
route_name, route_type = chosen["route_name"], chosen["route_type"]  # e.g. Metro 17 and Ferry 17 both exist
stop = middle.selectbox("Stop", queries.stops(route_name, route_type)["stop_name"], index=None)
day_type = right.radio("Day", ["weekday", "saturday", "sunday"], horizontal=True, format_func=str.capitalize)
if stop is None:
    st.stop()

table = queries.departures(route_name, stop, day_type)
table = table[table["route_type"] == route_type].copy()
if table.empty:
    st.info("No observed departures for this choice.")
    st.stop()


def clock(gtfs_time):  # "25:10:00" -> "01:10"
    hours, minutes, _ = gtfs_time.split(":")
    return f"{int(hours) % 24:02d}:{minutes}"


table["time"] = table["scheduled_time"].map(clock)
table["hour"] = table["scheduled_time"].str[:2].astype(int)
table["on_time_days"] = ((table["on_time_pct"] * table["observations"] / 100).round().astype(int).astype(str)
                         + " of " + table["observations"].astype(str))
first, last = int(table["hour"].min()), max(int(table["hour"].max()), int(table["hour"].min()) + 1)
default = (max(first, 7), min(last, 9)) if first <= 9 and last >= 7 else (first, last)  # morning rush
start, end = st.slider("Departure hour", first, last, default, format="%d:00")
shown = table[(table["hour"] >= start) & (table["hour"] <= end)]
if shown.empty:
    st.info("No departures in this time window.")
    st.stop()

# Most reliable = highest on-time share; ties broken by the lowest average delay. A departure must
# be seen on at least half as many days as the best-observed one, so one lucky day cannot win.
minimum_days = max(2, math.ceil(shown["observations"].max() / 2))
candidates = shown[shown["observations"] >= minimum_days]
if candidates.empty:
    st.warning("Too few observed days to recommend a departure in this time window.")
else:
    best = candidates.sort_values(["on_time_pct", "mean_delay_s"], ascending=[False, True]).iloc[0]
    title = "Most reliable" if len(candidates) > 1 else "Only well-observed departure"
    days = "weekdays" if day_type == "weekday" else day_type.capitalize() + "s"
    st.success(f"{title}: **{best['time']} towards {best['headsign']}**, "
               f"on time {best['on_time_days']} observed {days}.")

st.bar_chart(shown, x="time", y="on_time_pct", y_label="On time (%)", x_label="Departure")
st.dataframe(
    shown[["time", "headsign", "on_time_pct", "on_time_days", "late_5min_pct", "mean_delay_s"]],
    hide_index=True, width="stretch",
    column_config={
        "time": "Departure", "headsign": "Towards",
        "on_time_pct": st.column_config.ProgressColumn("On time", format="%.0f%%", min_value=0, max_value=100),
        "on_time_days": "Days on time",
        "late_5min_pct": st.column_config.NumberColumn(">5 min late", format="%.0f%%"),
        "mean_delay_s": st.column_config.NumberColumn("Average delay (s)", format="%.0f"),
    })
st.caption("On time = from 1 minute early to 3 minutes late. Days without an observation "
           "(missing data) are not counted.")
st.caption("The share shown is history, not a promise. When we tested on weekdays the app had not "
           "seen, the recommended departure was on time 77% of the time, and the average departure 71%.")
