r"""Download historical timetables and TripUpdates from KoDa, one folder per day.

Usage (from the repository root; dates default to START_DATE/END_DATE in .env):
    python -m ingest.download --start 2026-09-14 --end 2026-10-09

Writes data/raw/<operator>/<date>/static.zip and TripUpdates.7z, and unpacks the
timetable files Spark needs into data/raw/<operator>/<date>/static/.
Files that already exist are reused, so an interrupted run can be restarted.
API documentation: https://www.trafiklab.se/api/our-apis/koda/
"""

import argparse
import os
from pathlib import Path
import re
import sys
import time
import zipfile

from dotenv import load_dotenv
import py7zr
import requests

from spark_jobs.gtfs import dates_between

ROOT = Path(__file__).resolve().parents[1]
BASE_URL = "https://api.koda.trafiklab.se/KoDa/api/v2"
STATIC_FILES = ("stop_times.txt", "trips.txt", "routes.txt", "stops.txt")  # what Spark reads


class DownloadError(Exception):
    """An error safe to display without exposing the API key."""


def validate_archive(path, kind):
    """Check archive structure before treating a download as complete."""
    try:
        if kind == "static":
            with zipfile.ZipFile(path) as archive:
                names = {Path(name).name for name in archive.namelist()}
                required = {"stops.txt", "trips.txt", "stop_times.txt", "routes.txt"}
                if not required.issubset(names):
                    raise DownloadError("Timetable archive is missing required GTFS files.")
                if archive.testzip() is not None:
                    raise DownloadError("Timetable archive failed its integrity check.")
        else:
            with py7zr.SevenZipFile(path, mode="r") as archive:
                if not any(not item.is_directory for item in archive.list()):
                    raise DownloadError("TripUpdates archive contains no files.")
    except DownloadError:
        raise
    except Exception:
        raise DownloadError(f"Invalid {kind} archive; rerun to download it again.") from None


def download(session, endpoint, params, destination, kind, max_wait=3900, max_bytes=1024**3):
    """Poll pending archives, stream to a partial file, then validate and rename.

    Never print URLs, response bodies or Requests exception messages: these
    can contain the API key supplied in the query string.
    """
    if destination.exists():
        validate_archive(destination, kind)
        print(f"Already downloaded: {destination.name}", flush=True)
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(destination.suffix + ".part")
    deadline = time.monotonic() + max_wait
    attempts = 0
    try:
        while True:
            delay = None
            with session.get(BASE_URL + "/" + endpoint, params=params,
                             stream=True, timeout=(15, 90)) as response:
                status = response.status_code
                if status == 202:
                    delay = 30
                    print("KoDa is preparing the archive; checking again in 30 seconds.", flush=True)
                elif status == 429 or status in (500, 502, 503, 504):
                    attempts += 1
                    if attempts > 3:
                        raise DownloadError(f"KoDa returned HTTP {status} repeatedly. Try later.")
                    retry_after = response.headers.get("Retry-After", "30")
                    delay = max(30, int(retry_after)) if retry_after.isdigit() else 30
                    print(f"KoDa returned HTTP {status}; retrying in {delay} seconds.", flush=True)
                elif status in (401, 403):
                    raise DownloadError("KoDa rejected access. Check TRAFIKLAB_KODA_KEY in .env.")
                elif status == 404:
                    raise DownloadError("KoDa has no archive for this operator, date or hour.")
                elif status != 200:
                    raise DownloadError(f"KoDa returned HTTP {status}. Check the request settings.")
                else:
                    length = response.headers.get("Content-Length", "")
                    expected = int(length) if length.isdigit() else None
                    if expected is not None and expected > max_bytes:
                        raise DownloadError("Archive exceeds --max-mb. Use an hourly sample or raise the limit.")
                    count = 0
                    last_report = time.monotonic()
                    with partial.open("wb") as output:
                        for chunk in response.iter_content(chunk_size=1024**2):
                            if not chunk:
                                continue
                            count += len(chunk)
                            if count > max_bytes:
                                raise DownloadError("Download exceeded --max-mb; partial file removed.")
                            output.write(chunk)
                            if time.monotonic() - last_report >= 10:
                                print(f"  {destination.name}: {count / 1024**2:.1f} MiB", flush=True)
                                last_report = time.monotonic()
                    if count == 0 or (expected is not None and count != expected
                                      and not response.headers.get("Content-Encoding")):
                        raise DownloadError("Incomplete download; rerun to try again.")
                    validate_archive(partial, kind)
                    partial.replace(destination)
                    print(f"Saved {destination.name}: {count / 1024**2:.1f} MiB", flush=True)
                    return destination
            if time.monotonic() + delay > deadline:
                raise DownloadError("Archive is not ready within --max-wait. Rerun later.")
            time.sleep(delay)
    except requests.RequestException:
        raise DownloadError("Network request failed. Check your connection and rerun.") from None
    finally:
        if partial.exists():
            partial.unlink()


def unpack_static(day_folder):
    """Spark cannot read CSV inside a ZIP, so extract the timetable files it needs."""
    target = day_folder / "static"
    if all((target / name).is_file() for name in STATIC_FILES):
        return
    target.mkdir(exist_ok=True)
    with zipfile.ZipFile(day_folder / "static.zip") as archive:
        for name in STATIC_FILES:
            (target / name).write_bytes(archive.read(name))


def main():
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", default=os.getenv("START_DATE"), help="YYYY-MM-DD; defaults to START_DATE in .env")
    parser.add_argument("--end", default=os.getenv("END_DATE"), help="YYYY-MM-DD; defaults to END_DATE in .env (or --start)")
    parser.add_argument("--operator", default=os.getenv("OPERATOR", "sl"))
    parser.add_argument("--max-wait", type=int, default=3900, help="Maximum polling wait in seconds (default: 3900)")
    parser.add_argument("--max-mb", type=int, default=1024, help="Maximum size of each download in MiB (default: 1024)")
    args = parser.parse_args()
    try:
        days = list(dates_between(args.start or "", args.end or args.start or ""))
    except ValueError:
        parser.error("Provide --start/--end as YYYY-MM-DD or set START_DATE/END_DATE in .env.")
    if not days:
        parser.error("--end is before --start.")
    if not re.fullmatch(r"[a-z0-9-]+", args.operator):
        parser.error("Operator must contain only lowercase letters, digits or hyphens.")
    key = os.getenv("TRAFIKLAB_KODA_KEY", "").strip()
    if not key:
        parser.error("Add TRAFIKLAB_KODA_KEY to the repository's .env file first.")

    max_bytes = args.max_mb * 1024**2
    failed = []
    try:
        with requests.Session() as session:
            for day in days:
                print(f"Downloading {args.operator} {day}", flush=True)
                output = ROOT / "data" / "raw" / args.operator / day
                params = {"date": day, "key": key}
                try:
                    download(session, f"gtfs-static/{args.operator}", params,
                             output / "static.zip", "static", args.max_wait, max_bytes)
                    download(session, f"gtfs-rt/{args.operator}/TripUpdates", params,
                             output / "TripUpdates.7z", "realtime", args.max_wait, max_bytes)
                    unpack_static(output)
                except DownloadError as error:  # e.g. KoDa's archive for 2026-09-27 is corrupt
                    print(f"Skipping {day}: {error}", file=sys.stderr, flush=True)
                    failed.append(day)
    except OSError:
        print("Error: could not write local files. Check disk space and folder permissions.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Download cancelled. Completed archives are kept; rerun to continue.", file=sys.stderr)
        return 130
    print(f"Done: {len(days) - len(failed)} of {len(days)} day(s) in data/raw/{args.operator}/", flush=True)
    if failed:
        print(f"Failed: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
