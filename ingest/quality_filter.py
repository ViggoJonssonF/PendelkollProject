"""Apply versioned observation quality rules without changing scheduled denominators.

Run: python -m ingest.quality_filter --date 2026-09-14
"""

import argparse
from datetime import date
import html
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ingest.coverage_report import passenger_event, pct, scheduled_trips, html_table
from ingest.parse_sample import ROOT, file_hash, load_schedule


POLICY = {
    "version": "observation-quality-v1",
    "trip_chronology": "Quarantine every observed event on a service-date/trip with any backwards adjacent event timestamp, ordered by stop sequence then arrival before departure. Both events in a conflict are flagged. Equal times are allowed; zero tolerance is conservative.",
    "invalid_observation": "Quarantine events with missing required timestamps, nonpositive observed/feed times, nonzero or missing uncertainty, an event after the feed/available trip timestamp, or inconsistent calculated delay.",
    "extreme_delay": "Review flag only: delay < -900 or > 1800 seconds. Large delays alone do not cause exclusion.",
    "approximate_schedule": "GTFS timepoint=0 is labelled, retained and counted separately. It is not a precise timing-point measurement.",
    "reported_delay_difference": "Disagreement with the optional feed delay is a review flag, not automatic exclusion: absolute event time takes precedence in GTFS.",
    "eligibility": "Passenger-relevant event AND no blocking quality flag. No-drop-off arrivals/no-pickup departures remain in the labelled source table but are not reliability inputs.",
    "denominator": "Retain the original full scheduled passenger-event denominator. Missing and quarantined events are separate unknown outcomes, never assumed on time or cancelled.",
    "limits": "Passing these checks is not ground-truth verification. Trip-wide quarantine may remove valid neighbouring events and can cause selection bias; impacts must accompany later statistics.",
}

FLAGS = ["flag_invalid_observation", "flag_trip_chronology", "flag_conflict_endpoint",
         "flag_extreme_delay", "flag_approximate_schedule", "flag_reported_delay_difference"]


def annotate_events(table):
    """Return flags in original row order; never repair, clamp or discard values."""
    columns = ["service_date", "trip_id", "stop_sequence", "event_type", "observed_unix",
               "scheduled_unix", "feed_timestamp", "trip_update_timestamp", "delay_seconds",
               "uncertainty_seconds", "scheduled_timepoint", "reported_delay_seconds"]
    frame = table.select(columns).to_pandas().reset_index(drop=True)
    key_columns = ["service_date", "trip_id", "stop_sequence", "event_type"]
    if frame[key_columns].isna().any().any() or frame.duplicated(key_columns).any():
        raise ValueError("Missing or duplicate event identities; rerun the coverage parser.")
    if not frame["event_type"].isin(["arrival", "departure"]).all():
        raise ValueError("Unsupported event type.")
    required = ["observed_unix", "scheduled_unix", "feed_timestamp", "delay_seconds", "uncertainty_seconds"]
    invalid = frame[required].isna().any(axis=1)
    invalid |= (frame["observed_unix"] <= 0) | (frame["feed_timestamp"] <= 0)
    invalid |= frame["uncertainty_seconds"] != 0
    invalid |= frame["observed_unix"] > frame["feed_timestamp"]
    has_update = frame["trip_update_timestamp"].notna() & (frame["trip_update_timestamp"] > 0)
    invalid |= has_update & (frame["observed_unix"] > frame["trip_update_timestamp"])
    invalid |= frame["delay_seconds"] != frame["observed_unix"] - frame["scheduled_unix"]
    frame["flag_invalid_observation"] = invalid
    ordered = frame.assign(event_order=frame["event_type"].map({"arrival": 0, "departure": 1})).sort_values(
        ["service_date", "trip_id", "stop_sequence", "event_order"], kind="stable")
    same_trip = (ordered["trip_id"] == ordered["trip_id"].shift()) & (ordered["service_date"] == ordered["service_date"].shift())
    backwards = same_trip & (ordered["observed_unix"] < ordered["observed_unix"].shift())
    affected = pd.MultiIndex.from_frame(ordered.loc[backwards, ["service_date", "trip_id"]]).unique()
    frame["flag_trip_chronology"] = pd.MultiIndex.from_frame(frame[["service_date", "trip_id"]]).isin(affected)
    conflict_indices = list(ordered.index[backwards]) + list(pd.Series(ordered.index, index=ordered.index).shift().loc[backwards].dropna().astype(int))
    frame["flag_conflict_endpoint"] = frame.index.isin(conflict_indices)
    frame["flag_extreme_delay"] = (frame["delay_seconds"] < -900) | (frame["delay_seconds"] > 1800)
    frame["flag_approximate_schedule"] = frame["scheduled_timepoint"] == "0"
    difference = frame["observed_unix"] - frame["scheduled_unix"] - frame["reported_delay_seconds"]
    frame["flag_reported_delay_difference"] = frame["reported_delay_seconds"].notna() & (difference != 0)
    frame["quality_accepted"] = ~(frame["flag_invalid_observation"] | frame["flag_trip_chronology"])
    return frame, {"backward_transitions": int(backwards.sum()), "quarantined_trip_instances": len(affected)}


def apply_passenger_scope(frame, schedule, service_date):
    if not (frame["service_date"] == service_date).all():
        raise ValueError("Input contains a different service date.")
    def classify(trip_id, sequence, kind):
        row = schedule["by_sequence"].get((trip_id, sequence))
        if row is None:
            raise ValueError("Observation no longer matches the static timetable.")
        return passenger_event(row, kind)
    frame["is_passenger_event"] = [classify(t, s, k) for t, s, k in
                                   frame[["trip_id", "stop_sequence", "event_type"]].itertuples(index=False, name=None)]
    frame["eligible_for_reliability"] = frame["is_passenger_event"] & frame["quality_accepted"]
    frame["quality_status"] = frame["quality_accepted"].map({True: "accepted", False: "quarantined"})
    return frame


def reconcile_coverage(frame, trips, baseline):
    """Check the unchanged baseline before measuring the policy impact."""
    passenger = frame[frame["is_passenger_event"]]
    by_trip = passenger.groupby("trip_id").size()
    expected_baseline = trips.set_index("trip_id")["observed_events"]
    if trips["trip_id"].duplicated().any():
        raise ValueError("Duplicate trips in coverage baseline.")
    if not by_trip.index.isin(expected_baseline.index).all():
        raise ValueError("Observed trip missing from coverage baseline.")
    if not by_trip.reindex(expected_baseline.index, fill_value=0).eq(expected_baseline).all():
        raise ValueError("Coverage baseline does not match the observed input; regenerate it.")
    if len(passenger) != baseline["totals"]["observed_events"] or int(trips["expected_events"].sum()) != baseline["totals"]["expected_events"]:
        raise ValueError("Coverage totals do not reconcile with input tables.")


def summarize(frame, trips, baseline, diagnostics):
    reconcile_coverage(frame, trips, baseline)
    impact = trips.copy()
    accepted = frame[frame["eligible_for_reliability"]]
    accepted_counts = accepted.groupby("trip_id").size()
    impact["accepted_events"] = impact["trip_id"].map(accepted_counts).fillna(0).astype("int64")
    impact["quarantined_events"] = impact["observed_events"] - impact["accepted_events"]
    affected = set(frame.loc[frame["flag_trip_chronology"], "trip_id"])
    impact["trip_chronology_quarantined"] = impact["trip_id"].isin(affected)
    modes = []
    for mode, group in impact.groupby("mode", sort=True):
        expected = int(group["expected_events"].sum())
        before = int(group["observed_events"].sum())
        after = int(group["accepted_events"].sum())
        modes.append({"mode": mode, "scheduled_events": expected, "before_events": before, "accepted_events": after,
                      "quarantined_events": before - after, "before_coverage_pct": pct(before, expected),
                      "after_coverage_pct": pct(after, expected), "trips_with_accepted_events": int((group["accepted_events"] > 0).sum()),
                      "trip_chronology_quarantined": int(group["trip_chronology_quarantined"].sum())})
    passenger = frame[frame["is_passenger_event"]]
    rejected = passenger[~passenger["quality_accepted"]]
    totals = {
        "all_labelled_events": len(frame), "scheduled_passenger_events": int(impact["expected_events"].sum()),
        "baseline_observed_passenger_events": len(passenger), "accepted_passenger_events": len(accepted),
        "quarantined_passenger_events": len(rejected), "missing_passenger_events": int(impact["missing_events"].sum()),
        "scheduled_trips": len(impact), "trips_with_accepted_events": int((impact["accepted_events"] > 0).sum()),
        "extreme_passenger_events": int(passenger["flag_extreme_delay"].sum()),
        "extreme_passenger_events_retained": int(accepted["flag_extreme_delay"].sum()),
        "accepted_approximate_schedule_events": int(accepted["flag_approximate_schedule"].sum()),
        "accepted_precise_schedule_events": int((accepted["scheduled_timepoint"] == "1").sum()),
        "accepted_other_or_unspecified_timepoint_events": int((~accepted["scheduled_timepoint"].isin(["0", "1"])).sum()),
        "invalid_observation_events": int(frame["flag_invalid_observation"].sum()),
        "conflict_endpoint_events": int(frame["flag_conflict_endpoint"].sum()),
        "reported_delay_difference_events": int(frame["flag_reported_delay_difference"].sum()),
    }
    totals["before_coverage_pct"] = pct(len(passenger), totals["scheduled_passenger_events"])
    totals["after_coverage_pct"] = pct(len(accepted), totals["scheduled_passenger_events"])
    if totals["accepted_passenger_events"] + totals["quarantined_passenger_events"] + totals["missing_passenger_events"] != totals["scheduled_passenger_events"]:
        raise ValueError("Accepted + quarantined + missing does not equal the full schedule.")
    return {"totals": totals, "by_mode": modes, "diagnostics": diagnostics, "policy": POLICY}, impact


def quality_html(report):
    t = report["totals"]
    modes = html_table(report["by_mode"], [("Mode", "mode"), ("Scheduled events", "scheduled_events"),
        ("Before", "before_events"), ("Accepted", "accepted_events"), ("Quarantined", "quarantined_events"),
        ("Before coverage %", "before_coverage_pct"), ("After coverage %", "after_coverage_pct")])
    rules = "".join(f"<li><b>{html.escape(key.replace('_',' ').capitalize())}:</b> {html.escape(value)}</li>"
                    for key, value in POLICY.items() if key != "version")
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pendelkoll quality filters — {report['service_date']}</title>
<style>body{{font:16px/1.5 system-ui;margin:0;background:#f3f6f8;color:#172d3b}}main{{max-width:1220px;margin:auto;padding:32px}}h1,h2{{line-height:1.2}}h2{{margin-top:34px}}.cards{{display:flex;flex-wrap:wrap;gap:16px}}.card{{background:white;padding:20px;border-top:4px solid #147d80;border-radius:8px}}.card b{{display:block;font-size:28px}}.note{{background:#fff3d3;padding:18px;border-left:4px solid #af7b10}}table{{border-collapse:collapse;background:white;width:100%;font-size:14px}}th,td{{padding:10px;text-align:left;border-bottom:1px solid #dce4e9}}th{{background:#174e5c;color:white}}.scroll{{overflow-x:auto}}li{{margin:12px 0}}small{{color:#526674}}</style>
<main><small>PENDELKOLL · QUALITY POLICY {POLICY['version']}</small><h1>Observation quality: {report['service_date']}</h1>
<p>The original observations are preserved. This report shows what remains eligible for later reliability calculations after conservative quality checks.</p>
<div class="cards"><div class="card"><b>{t['before_coverage_pct']}% → {t['after_coverage_pct']}%</b>scheduled-event coverage</div>
<div class="card"><b>{t['accepted_passenger_events']:,}</b>accepted passenger events</div>
<div class="card"><b>{t['quarantined_passenger_events']:,}</b>passenger events quarantined</div>
<div class="card"><b>{report['diagnostics']['quarantined_trip_instances']:,}</b>trips with chronology conflicts</div></div>
<h2>Impact by transport type</h2>{modes}
<p>The scheduled denominator stays at {t['scheduled_passenger_events']:,} passenger events: {t['accepted_passenger_events']:,} accepted + {t['quarantined_passenger_events']:,} quarantined + {t['missing_passenger_events']:,} missing. These are coverage figures, not on-time percentages.</p>
<h2>What is retained</h2><ul>
<li>{t['extreme_passenger_events_retained']:,} of {t['extreme_passenger_events']:,} extreme-delay passenger events remain eligible. A delay larger than 30 minutes or an early event more than 15 minutes ahead is a review flag, not automatic exclusion.</li>
<li>{t['accepted_approximate_schedule_events']:,} accepted events use approximate scheduled stop times; {t['accepted_precise_schedule_events']:,} use explicit timing points. These should remain distinguishable in later analysis.</li>
<li>{t['invalid_observation_events']:,} events failed timestamp, uncertainty or delay-arithmetic checks; {t['reported_delay_difference_events']:,} disagree with the optional feed delay.</li>
</ul><p class="note">Trip-wide quarantine is conservative: some valid events may be removed together with contradictory ones. All events and flags remain in the labelled dataset. Accepted observations still need coverage-aware analysis; missing and quarantined outcomes must never be silently counted as on time.</p>
<h2>Rules</h2><ul>{rules}</ul>
<p>No raw data was modified. Source file hashes, rule version and counts are recorded in the JSON report. The accepted dataset contains passenger events only; the review dataset contains blocking flags or extreme/reported-delay warnings.</p></main></html>"""


def run(service_date, operator="sl"):
    base = ROOT / "data" / "reports" / operator / service_date
    baseline_path = base / "coverage.json"
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    if baseline["service_date"] != service_date or baseline["operator"] != operator:
        raise ValueError("Wrong coverage baseline date or operator.")
    static = ROOT / "data" / "raw" / operator / service_date / "static.zip"
    matching = [entry for entry in baseline["source_files"] if (ROOT / entry["path"]).resolve() == static.resolve()]
    if len(matching) != 1 or matching[0]["sha256"] != file_hash(static):
        raise ValueError("Static timetable hash does not match the coverage audit.")
    observed_path = base / "observed_events.parquet"
    trip_path = base / "trip_coverage.parquet"
    table = pq.read_table(observed_path)
    if table.num_rows != baseline["matched_all_events"]:
        raise ValueError("Observed event count does not match the coverage audit.")
    print("Applying observation and trip chronology flags...", flush=True)
    frame, diagnostics = annotate_events(table)
    schedule = load_schedule(static, service_date, scheduled_trips(static, service_date))
    frame = apply_passenger_scope(frame, schedule, service_date)
    del schedule
    trips = pq.read_table(trip_path).to_pandas()
    report, impact = summarize(frame, trips, baseline, diagnostics)
    report.update(service_date=service_date, operator=operator,
                  source_files=[{"path": str(p.relative_to(ROOT)), "sha256": file_hash(p)}
                                for p in (observed_path, trip_path, baseline_path, static)])
    for column in FLAGS + ["quality_accepted", "is_passenger_event", "eligible_for_reliability", "quality_status"]:
        table = table.append_column(column, pa.array(frame[column]))
    table = table.append_column("quality_policy_version", pa.array([POLICY["version"]] * len(frame)))
    output = ROOT / "data" / "quality" / operator / service_date
    output.mkdir(parents=True, exist_ok=True)
    review = (~frame["quality_accepted"]) | frame["flag_extreme_delay"] | frame["flag_reported_delay_difference"]
    products = {
        "labelled_events.parquet": table,
        "eligible_events.parquet": table.filter(pa.array(frame["eligible_for_reliability"])),
        "review_events.parquet": table.filter(pa.array(review)),
        "trip_quality.parquet": pa.Table.from_pandas(impact, preserve_index=False),
    }
    for name, product in products.items():
        partial = output / (name + ".part")
        pq.write_table(product, partial, compression="snappy")
        partial.replace(output / name)
    report["review_event_rows"] = int(review.sum())
    (output / "quality.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (output / "quality.html").write_text(quality_html(report), encoding="utf-8")
    print(json.dumps(report["totals"], indent=2), flush=True)
    print(f"Saved quality outputs to {output}", flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True)
    parser.add_argument("--operator", default="sl")
    args = parser.parse_args()
    service_date = date.fromisoformat(args.date).isoformat()
    if not args.operator or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789-" for c in args.operator):
        parser.error("Invalid operator")
    run(service_date, args.operator)


if __name__ == "__main__":
    main()
