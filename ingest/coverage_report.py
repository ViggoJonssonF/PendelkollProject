"""Audit one GTFS service day's observation coverage, including overnight service.

Run as: python -m ingest.coverage_report --date 2026-09-14 [--download]
"""

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
import html
import json
from zoneinfo import ZoneInfo
import zipfile

from dotenv import dotenv_values
from google.transit import gtfs_realtime_pb2 as gtfs
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from ingest.download_sample import download
from ingest.parse_sample import (ROOT, SCHEMA, active_services, file_hash, gtfs_seconds,
                                 load_schedule, match_event, read_realtime, rows_in,
                                 service_epoch)


METHOD = {
    "denominator": "Timed arrival events with drop_off_type != 1 and departure events with pickup_type != 1 on active, non-frequency scheduled trips.",
    "observation": "Explicit uncertainty=0, absolute time <= feed and available trip timestamp, matched to static timetable; latest qualifying update retained.",
    "trip_coverage": "Trips with at least one qualifying passenger event / supported active scheduled trips.",
    "cancellation": "CANCELED ever reported for this trip and service date; not final operational status.",
    "early_review_threshold_seconds": -900,
    "late_review_threshold_seconds": 1800,
    "source_snapshot_gap_threshold_seconds": 300,
    "boundary": "Full calendar-day archive plus next-day hours through one hour after the final scheduled event. Actual span checked from feed timestamps.",
    "unsupported": "Frequency templates, modified/added trips and skipped stops are not treated as qualifying observations.",
}

def transport_mode(route_type):
    code = int(route_type)
    if code in (0, 5) or 900 <= code < 1000:
        return "Tram / light rail"
    if code in (1, 401, 402):
        return "Metro"
    if code == 2 or 100 <= code < 200 or code in (400, 403, 404):
        return "Rail"
    if code in (3, 11) or 200 <= code < 300 or 700 <= code < 900:
        return "Bus / coach"
    if code == 4 or 1000 <= code < 1100 or code == 1200:
        return "Ferry / water transport"
    return f"Other ({code})"


def passenger_event(stop_time, event_type):
    # No-drop-off arrivals and no-pickup departures are not passenger events.
    field = "drop_off_type" if event_type == "arrival" else "pickup_type"
    return stop_time.get(field, "0") != "1" and bool(stop_time.get(event_type + "_time"))


def pct(numerator, denominator):
    return round(100 * numerator / denominator, 2) if denominator else None


class FeedAudit:
    """Evidence of presence/cancellation; a cancellation message is not a final verdict."""

    def __init__(self, service_date):
        self.date = service_date.replace("-", "")
        self.seen = set()
        self.cancelled = set()
        self.skipped = set()
        self.timestamps = set()

    def __call__(self, feed):
        if not feed.IsInitialized() or not feed.header.HasField("timestamp"):
            raise ValueError("Incomplete feed in coverage audit.")
        self.timestamps.add(feed.header.timestamp)
        for entity in feed.entity:
            if entity.is_deleted or not entity.HasField("trip_update"):
                continue
            update = entity.trip_update
            trip = update.trip
            if trip.start_date != self.date or not trip.trip_id:
                continue
            self.seen.add(trip.trip_id)
            if trip.schedule_relationship == gtfs.TripDescriptor.CANCELED:
                self.cancelled.add(trip.trip_id)
            for stop in update.stop_time_update:
                if stop.schedule_relationship == gtfs.TripUpdate.StopTimeUpdate.SKIPPED:
                    self.skipped.add((trip.trip_id, stop.stop_sequence if stop.HasField("stop_sequence") else None, stop.stop_id))


def scheduled_trips(static, service_date):
    with zipfile.ZipFile(static) as archive:
        active = active_services(archive, service_date)
        return {r["trip_id"] for r in rows_in(archive, "trips.txt") if r["service_id"] in active}


def needed_archives(schedule, service_date, operator):
    """Calendar day plus archive hours through one hour after last scheduled event.

    The selected SL feeds use local calendar archive hours. Actual coverage is
    subsequently checked using protobuf timestamps, not trusted from filenames.
    """
    seconds = [gtfs_seconds(row[field]) for row in schedule["by_sequence"].values()
               for field in ("arrival_time", "departure_time") if row.get(field)]
    if not seconds:
        raise ValueError("No scheduled stop times on this service date.")
    last_hour = (max(seconds) + 3600) // 3600
    raw = ROOT / "data" / "raw" / operator
    specs = [(raw / service_date / "TripUpdates.7z", service_date, None)]
    for hour in range(24, last_hour + 1):
        day = (date.fromisoformat(service_date) + timedelta(days=hour // 24)).isoformat()
        specs.append((raw / day / f"TripUpdates_{hour % 24:02d}.7z", day, hour % 24))
    return specs


def match_observations(latest, schedule, service_date, destination):
    """Persist full events in batches; keep only compact facts for coverage."""
    chosen = {}
    excluded = Counter()
    # Raw identities can differ while resolving to the same scheduled event.
    for identity, event in latest.items():
        row, reason = match_event(event, schedule, service_date)
        if reason:
            excluded[reason] += 1
            continue
        key = (row["trip_id"], row["stop_sequence"], row["event_type"])
        previous = chosen.get(key)
        if previous is None or event["rank"] > latest[previous]["rank"]:
            chosen[key] = identity
    compact = {}
    partial = destination.with_suffix(".parquet.part")
    batch = []
    with pq.ParquetWriter(partial, SCHEMA, compression="snappy") as writer:
        for key, identity in chosen.items():
            row, _ = match_event(latest[identity], schedule, service_date)
            compact[key] = (row["delay_seconds"], row["reported_delay_difference_seconds"], row["observed_unix"])
            batch.append(row)
            if len(batch) >= 10000:
                writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
    partial.replace(destination)
    return compact, excluded


def gap_metrics(timestamps, start, end):
    # Interval endpoints count, so outages at the edges cannot disappear.
    times = sorted({start, end, *(t for t in timestamps if start < t < end)})
    gaps = [(left, right) for left, right in zip(times, times[1:]) if right - left > 300]
    return {
        "max_gap_seconds": max((b - a for a, b in zip(times, times[1:])), default=0),
        "gaps_over_five_minutes": len(gaps),
        "largest_gaps": [{"start_utc": datetime.fromtimestamp(a, timezone.utc).isoformat(),
                          "end_utc": datetime.fromtimestamp(b, timezone.utc).isoformat(),
                          "seconds": b - a} for a, b in sorted(gaps, key=lambda g: g[1] - g[0], reverse=True)[:10]],
    }


def temporal_order_checks(observed):
    """Flag observed time moving backwards along a trip; do not silently drop it."""
    trips = defaultdict(list)
    for (trip_id, sequence, kind), fact in observed.items():
        trips[trip_id].append((sequence, 0 if kind == "arrival" else 1, kind, fact[2]))
    conflicts = []
    for trip_id, events in trips.items():
        events.sort()
        for before, after in zip(events, events[1:]):
            if after[3] < before[3]:
                conflicts.append({"trip_id": trip_id, "before_stop_sequence": before[0],
                                  "before_event_type": before[2], "before_observed_unix": before[3],
                                  "after_stop_sequence": after[0], "after_event_type": after[2],
                                  "after_observed_unix": after[3], "backward_seconds": before[3] - after[3]})
    conflicts.sort(key=lambda r: r["backward_seconds"], reverse=True)
    affected = sorted({r["trip_id"] for r in conflicts})
    return {"backward_transitions": len(conflicts), "affected_trips": len(affected),
            "affected_trip_ids": affected, "worst_transitions": conflicts[:20],
            "transitions_over_one_minute": sum(r["backward_seconds"] > 60 for r in conflicts),
            "scope": "All matched events, including non-passenger events; flags only, no automatic removals."}


def build_coverage(schedule, observed, audit, service_date):
    mode_counts = defaultdict(Counter)
    route_counts = defaultdict(Counter)
    stop_counts = defaultdict(Counter)
    hours = defaultdict(Counter)
    trip_rows = []
    delays = []
    suspicious = []
    stop_rows = defaultdict(list)
    for (trip_id, sequence), stop in schedule["by_sequence"].items():
        stop_rows[trip_id].append(stop)
    span = (min(audit.timestamps), max(audit.timestamps))
    scheduled_epochs = []
    totals = Counter()
    for trip_id, trip in schedule["trips"].items():
        route = schedule["routes"][trip["route_id"]]
        mode = transport_mode(route["route_type"])
        agency_id = route.get("agency_id", "")
        agency = schedule["agencies"].get(agency_id)
        if agency is None and not agency_id and len(schedule["agencies"]) == 1:
            agency = next(iter(schedule["agencies"].values()))
        if agency is None:
            raise ValueError("Route has no matching agency timezone.")
        zone = agency["agency_timezone"]
        epoch = service_epoch(service_date, zone)
        current = Counter(scheduled_trips=1)
        if trip_id in schedule["frequencies"]:
            # A frequency template is not a count of actual trip instances.
            current["unsupported_frequency_templates"] = 1
            status = "unsupported_frequency_template"
        else:
            current["supported_scheduled_trips"] = 1
            for stop in stop_rows[trip_id]:
                sequence = int(stop["stop_sequence"])
                call = Counter()
                for kind in ("arrival", "departure"):
                    if not stop.get(kind + "_time"):
                        current["events_without_scheduled_time"] += 1
                        continue
                    if not passenger_event(stop, kind):
                        current["non_passenger_timed_events_excluded"] += 1
                        continue
                    scheduled = epoch + gtfs_seconds(stop[kind + "_time"])
                    scheduled_epochs.append(scheduled)
                    clock_hour = datetime.fromtimestamp(scheduled, ZoneInfo(zone)).strftime("%Y-%m-%d %H:00")
                    fact = observed.get((trip_id, sequence, kind))
                    approximate = stop.get("timepoint", "1") == "0"
                    call["expected_events"] += 1
                    call["expected_approximate_schedule_events"] += approximate
                    hours[clock_hour]["expected_events"] += 1
                    if scheduled < span[0] or scheduled > span[1]:
                        call["events_outside_feed_span"] += 1
                    if fact is not None:
                        delay, mismatch, observed_epoch = fact
                        call["observed_events"] += 1
                        call["observed_approximate_schedule_events"] += approximate
                        call["reported_delay_disagreements"] += mismatch not in (None, 0)
                        call["events_over_15_minutes_early"] += delay < -900
                        call["events_over_30_minutes_late"] += delay > 1800
                        hours[clock_hour]["observed_events"] += 1
                        delays.append(delay)
                        if delay < -900 or delay > 1800:
                            suspicious.append({"trip_id": trip_id, "route_name": route.get("route_short_name", ""),
                                               "stop_id": stop["stop_id"], "stop_sequence": sequence, "event_type": kind,
                                               "delay_seconds": delay, "reported_delay_difference_seconds": mismatch,
                                               "scheduled_local": datetime.fromtimestamp(scheduled, ZoneInfo(zone)).isoformat(),
                                               "observed_local": datetime.fromtimestamp(observed_epoch, ZoneInfo(zone)).isoformat(),
                                               "scheduled_timepoint": stop.get("timepoint", "1")})
                if call["expected_events"]:
                    call["expected_stop_calls"] = 1
                    call["observed_stop_calls"] = int(call["observed_events"] > 0)
                    call["fully_observed_stop_calls"] = int(call["observed_events"] == call["expected_events"])
                    current.update(call)
                    stop_counts[(mode, stop["stop_id"])].update(call)
            if current["observed_events"]:
                status = "observed"
                current["trips_with_observations"] = 1
                if current["observed_events"] == current["expected_events"]:
                    current["trips_with_all_expected_events"] = 1
            elif trip_id in audit.cancelled:
                status = "cancellation_reported_no_observations"
            elif trip_id in audit.seen:
                status = "present_in_feed_no_qualifying_observations"
            else:
                status = "not_seen_in_feed"
            current[status + "_trips"] += 1
        current["trips_seen_in_feed"] = int(trip_id in audit.seen)
        current["trips_with_cancellation_message"] = int(trip_id in audit.cancelled)
        current["cancellation_message_and_observations"] = int(trip_id in audit.cancelled and current["observed_events"] > 0)
        current["missing_events"] = current["expected_events"] - current["observed_events"]
        trip_rows.append({"trip_id": trip_id, "route_id": trip["route_id"], "route_name": route.get("route_short_name", ""),
                          "mode": mode, "status": status, "expected_events": current["expected_events"],
                          "observed_events": current["observed_events"], "missing_events": current["missing_events"],
                          "cancellation_ever_reported": trip_id in audit.cancelled})
        mode_counts[mode].update(current)
        route_counts[(mode, trip["route_id"])].update(current)
        totals.update(current)
    if totals["observed_events"] > totals["expected_events"]:
        raise AssertionError("Observed events exceeded the scheduled denominator.")
    def summary(counter):
        result = dict(counter)
        result["event_coverage_pct"] = pct(counter["observed_events"], counter["expected_events"])
        result["trip_coverage_pct"] = pct(counter["trips_with_observations"], counter["supported_scheduled_trips"])
        return result
    modes = [{"mode": mode, **summary(c)} for mode, c in sorted(mode_counts.items())]
    routes = [{"mode": mode, "route_id": route_id, "route_name": schedule["routes"][route_id].get("route_short_name", ""), **summary(c)}
              for (mode, route_id), c in sorted(route_counts.items())]
    stops = [{"mode": mode, "stop_id": stop_id, "stop_name": schedule["stops"].get(stop_id, {}).get("stop_name", ""),
              **dict(c), "missing_events": c["expected_events"] - c["observed_events"],
              "event_coverage_pct": pct(c["observed_events"], c["expected_events"])} for (mode, stop_id), c in sorted(stop_counts.items())]
    ordered_delays = sorted(delays)
    quantiles = {str(p): ordered_delays[round((len(ordered_delays) - 1) * p)] if ordered_delays else None for p in (0, .01, .5, .99, 1)}
    gaps = gap_metrics(audit.timestamps, min(scheduled_epochs), max(scheduled_epochs)) if scheduled_epochs else {}
    temporal = temporal_order_checks(observed)
    affected = set(temporal["affected_trip_ids"])
    for row in trip_rows:
        row["temporal_order_warning"] = row["trip_id"] in affected
    return {"totals": summary(totals), "by_mode": modes, "by_route": routes, "by_stop": stops,
            "by_scheduled_hour": [{"hour_local": hour, **dict(c), "coverage_pct": pct(c["observed_events"], c["expected_events"])} for hour, c in sorted(hours.items())],
            "trip_rows": trip_rows, "extreme_events": sorted(suspicious, key=lambda x: abs(x["delay_seconds"]), reverse=True),
            "delay_quantiles_seconds": quantiles, "snapshot_gaps_during_scheduled_service": gaps,
            "feed_span_utc": [datetime.fromtimestamp(s, timezone.utc).isoformat() for s in span],
            "temporal_order_checks": temporal}


def html_table(rows, columns):
    header = "".join(f"<th>{html.escape(label)}</th>" for label, _ in columns)
    body = []
    for row in rows:
        cells = []
        for _, key in columns:
            value = row.get(key, 0)
            text = "—" if value is None else f"{value:,}" if isinstance(value, int) else str(value)
            cells.append(f"<td>{html.escape(text)}</td>")
        body.append("<tr>" + "".join(cells) + "</tr>")
    return "<div class='scroll'><table><thead><tr>" + header + "</tr></thead><tbody>" + "".join(body) + "</tbody></table></div>"


def report_html(report):
    totals = report["totals"]
    mode_table = html_table(report["by_mode"], [("Mode", "mode"), ("Scheduled trips", "supported_scheduled_trips"),
        ("Trips with observations", "trips_with_observations"), ("Trip coverage %", "trip_coverage_pct"),
        ("Expected events", "expected_events"), ("Observed events", "observed_events"), ("Event coverage %", "event_coverage_pct")])
    status_table = html_table(report["by_mode"], [("Mode", "mode"), ("Not seen in feed", "not_seen_in_feed_trips"),
        ("Seen, no observations", "present_in_feed_no_qualifying_observations_trips"),
        ("Cancellation reported, no observations", "cancellation_reported_no_observations_trips"),
        ("Cancellation message + observations", "cancellation_message_and_observations")])
    routes = sorted(report["by_route"], key=lambda r: (r["event_coverage_pct"] if r["event_coverage_pct"] is not None else 101, r["mode"], r["route_name"]))
    route_table = html_table(routes, [("Mode", "mode"), ("Route", "route_name"), ("Expected events", "expected_events"),
                                    ("Observed events", "observed_events"), ("Coverage %", "event_coverage_pct")])
    hour_table = html_table(report["by_scheduled_hour"], [("Scheduled local hour", "hour_local"), ("Expected events", "expected_events"), ("Observed events", "observed_events"), ("Coverage %", "coverage_pct")])
    extremes = html_table(report["extreme_events"][:20], [("Route", "route_name"), ("Trip ID", "trip_id"), ("Stop ID", "stop_id"),
        ("Event", "event_type"), ("Scheduled", "scheduled_local"), ("Observed", "observed_local"), ("Delay seconds", "delay_seconds"),
        ("Difference from feed delay", "reported_delay_difference_seconds")])
    approx = pct(totals.get("observed_approximate_schedule_events", 0), totals["observed_events"])
    gaps = report["snapshot_gaps_during_scheduled_service"]
    temporal = report.get("temporal_order_checks", {})
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pendelkoll coverage — {report['service_date']}</title>
<style>body{{font:16px/1.5 system-ui;margin:0;background:#f3f6f8;color:#172d3b}}main{{max-width:1250px;margin:auto;padding:32px}}
h1,h2{{line-height:1.2}}h1{{font-size:36px}}h2{{margin-top:38px}}.cards{{display:flex;gap:16px;flex-wrap:wrap}}.card{{background:white;padding:20px;min-width:180px;border-top:4px solid #147d80;border-radius:8px}}.card b{{display:block;font-size:30px}}
.note{{background:#fff3d3;padding:18px;border-left:4px solid #af7b10}}.scroll{{overflow-x:auto}}table{{border-collapse:collapse;background:white;width:100%;font-size:14px}}td,th{{padding:10px 12px;text-align:left;border-bottom:1px solid #dce4e9}}th{{background:#174e5c;color:white}}details{{margin:20px 0}}summary{{cursor:pointer;font-weight:600}}a{{color:#086d80}}small{{color:#526674}}</style>
<main><small>PENDELKOLL · DATA COVERAGE CHECK</small><h1>Service day {report['service_date']}</h1>
<p>Full-day SL archive plus next-morning updates for overnight trips. This report measures whether usable observations exist, not whether services were on time.</p>
<div class="cards"><div class="card"><b>{totals['supported_scheduled_trips']:,}</b>scheduled trips</div><div class="card"><b>{totals['trip_coverage_pct']}%</b>trips with ≥1 observation</div><div class="card"><b>{totals['event_coverage_pct']}%</b>passenger-event coverage</div><div class="card"><b>{totals['missing_events']:,}</b>events without observations</div></div>
<p class="note">Coverage is measured before anomaly filtering. {temporal.get('affected_trips',0):,} trips have observations whose times move backwards along the stop sequence. These records are flagged for review, so they must not be used uncritically in reliability statistics.</p>
<h2>Coverage by transport type</h2>{mode_table}
<p>Trip coverage counts a trip if at least one eligible arrival/departure was observed. Event coverage is stricter: observed passenger-relevant events divided by all timed passenger-relevant events scheduled on this service date. Terminal arrivals with no drop-off and departures with no pickup are excluded.</p>
<h2>What missing trips mean</h2>{status_table}
<p class="note">Missing observations are not assumed to be cancellations or on-time services. “Cancellation reported” means at least one CANCELED message was seen; it is not a reconstructed final operating status. A trip can have observations and a cancellation message at different times.</p>
<h2>Data quality</h2><ul>
<li>{report['counts']['snapshot_files']:,} snapshot files; {report['counts'].get('identical_snapshot_files_skipped',0):,} identical payloads skipped.</li>
<li>Feed span (UTC): {report['feed_span_utc'][0]} through {report['feed_span_utc'][1]}.</li>
<li>{totals.get('events_outside_feed_span',0):,} expected events outside the feed timestamp span.</li>
<li>Largest snapshot gap during scheduled service: {gaps.get('max_gap_seconds',0):,} seconds; {gaps.get('gaps_over_five_minutes',0):,} gaps exceed five minutes. Broad time coverage does not guarantee every mode or stop is covered.</li>
<li>{approx}% of observed passenger events have approximate scheduled stop times (GTFS timepoint=0).</li>
<li>{totals.get('reported_delay_disagreements',0):,} calculated delays disagree with supplied realtime delay values.</li>
<li>{temporal.get('backward_transitions',0):,} backwards event-time transitions across {temporal.get('affected_trips',0):,} trips; {temporal.get('transitions_over_one_minute',0):,} exceed one minute. Matching reported delays alone does not establish validity.</li>
<li>{totals.get('events_over_15_minutes_early',0):,} observed events are more than 15 minutes early; {totals.get('events_over_30_minutes_late',0):,} are more than 30 minutes late. These are review thresholds, not automatic errors.</li>
</ul>
<details><summary>Coverage by scheduled hour</summary>{hour_table}</details>
<details><summary>All routes, lowest coverage first</summary>{route_table}</details>
<details><summary>20 largest absolute delays for review</summary>{extremes}</details>
<h2>Method and limits</h2><p>Use explicit uncertainty=0 and absolute event timestamps no later than the feed and available trip-update timestamps. Keep the newest qualifying observation per service date, trip, stop sequence and event type. Require an active static service and matching trip/stop identifiers. Calculate delay from static scheduled time using the agency timezone and GTFS service-day time rules. Unknown uncertainty, forecasts, skipped stops and unsupported trip types do not become observations.</p>
<p>Single-day coverage is not evidence of long-term reliability. Extreme values need follow-up in source snapshots; agreement with a reported delay checks consistency, not real-world accuracy. Rail is the source's generic rail category; ferries are included because they are present in SL's schedule.</p>
<p>Inputs and hashes are in the accompanying JSON. Per-trip, per-stop and extreme-event Parquet tables accompany this report.</p>
<p>References: <a href="https://www.trafiklab.se/api/our-apis/koda/">KoDa</a>, <a href="https://gtfs.org/documentation/realtime/reference/">GTFS Realtime</a>, <a href="https://gtfs.org/documentation/schedule/reference/">GTFS Schedule</a>, <a href="https://developers.google.com/transit/gtfs/reference/extended-route-types">extended route types</a>.</p></main></html>"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--operator", default="sl")
    parser.add_argument("--download", action="store_true", help="Download missing full-day and overnight archives")
    args = parser.parse_args()
    service_date = date.fromisoformat(args.date).isoformat()
    if not args.operator or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789-" for c in args.operator):
        parser.error("Invalid operator")
    raw = ROOT / "data" / "raw" / args.operator / service_date
    static = raw / "static.zip"
    values = dotenv_values(ROOT / ".env") if args.download else {}
    params = {"key": values.get("TRAFIKLAB_KODA_KEY", ""), "date": service_date}
    with requests.Session() as session:
        if args.download:
            if not params["key"]:
                parser.error("Set TRAFIKLAB_KODA_KEY in .env")
            download(session, f"gtfs-static/{args.operator}", params, static, "static")
        print("Loading active service-day timetable...", flush=True)
        schedule = load_schedule(static, service_date, scheduled_trips(static, service_date))
        specs = needed_archives(schedule, service_date, args.operator)
        for path, archive_date, hour in specs:
            if args.download:
                request_params = {**params, "date": archive_date}
                if hour is not None:
                    request_params["hour"] = hour
                download(session, f"gtfs-rt/{args.operator}/TripUpdates", request_params, path, "realtime")
            if not path.is_file():
                parser.error(f"Missing {path}; run with --download")
    output = ROOT / "data" / "reports" / args.operator / service_date
    output.mkdir(parents=True, exist_ok=True)
    scratch = ROOT / "data" / "work"
    scratch.mkdir(parents=True, exist_ok=True)
    audit = FeedAudit(service_date)
    paths = [s[0] for s in specs]
    latest, counts, _ = read_realtime(paths, service_date, scratch, max_unpacked_gib=16, on_feed=audit)
    print("Matching full-day observations...", flush=True)
    observed, excluded = match_observations(latest, schedule, service_date, output / "observed_events.parquet")
    del latest
    print("Computing scheduled denominators and coverage...", flush=True)
    report = build_coverage(schedule, observed, audit, service_date)
    report.update(service_date=service_date, operator=args.operator, counts=dict(counts),
                  join_exclusions=dict(excluded), matched_all_events=len(observed),
                  method=METHOD,
                  source_files=[{"path": str(p.relative_to(ROOT)), "sha256": file_hash(p)} for p in [static, *paths]])
    for key, filename in [("trip_rows", "trip_coverage.parquet"), ("by_stop", "stop_coverage.parquet"), ("extreme_events", "extreme_events.parquet")]:
        pq.write_table(pa.Table.from_pylist(report[key]), output / filename, compression="snappy")
    (output / "coverage.html").write_text(report_html(report), encoding="utf-8")
    summary = {k: v for k, v in report.items() if k not in ("trip_rows", "by_stop", "extreme_events")}
    summary["extreme_event_count"] = len(report["extreme_events"])
    (output / "coverage.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({"totals": report["totals"], "by_mode": report["by_mode"], "join_exclusions": dict(excluded)}, indent=2), flush=True)
    print(f"Report saved to {output}", flush=True)


if __name__ == "__main__":
    main()
