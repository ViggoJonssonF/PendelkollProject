-- Gold table: reliability of every scheduled departure, written by spark_jobs/03_aggregate.py
-- and loaded with db/load.py. One row per line, stop, timetable time and day type.
CREATE TABLE IF NOT EXISTS departure_stats (
    route_id       text,
    route_name     text,      -- e.g. "4", "17", "43"
    route_type     text,      -- GTFS route type: 700 bus, 401 metro, 100 train, 900 tram, 1000 ferry
    direction_id   text,
    headsign       text,      -- "towards ..." as shown to passengers
    stop_id        text,
    stop_name      text,
    event_type     text,      -- arrival or departure
    scheduled_time text,      -- timetable time, may pass 24:00 (e.g. 25:10:00)
    day_type       text,      -- weekday, saturday or sunday
    observations   integer,   -- number of days this departure was observed
    on_time_pct    real,      -- share between 1 min early and 3 min late
    late_5min_pct  real,      -- share more than 5 min late
    mean_delay_s   real
);
