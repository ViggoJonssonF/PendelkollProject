"""Copy the runtimes of finished EMR runs into experiments/results.csv.

On EMR each job prints a line like "[01_parse] 24 days, 48 cores: 27,668,845 rows in 4560.1 s".
That line ends up in the step's log in S3; this script reads it and appends one row per
step to results.csv, next to the local runs. Clusters already in the file are skipped.

    python cloud/collect_timings.py <bucket> <cluster-id> [<cluster-id> ...]
Needs only the AWS CLI (no extra Python packages).
"""

import csv
import gzip
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

RESULTS = Path(__file__).resolve().parents[1] / "experiments" / "results.csv"
AWS = shutil.which("aws") or r"C:\Program Files\Amazon\AWSCLIV2\aws.exe"
LINE = re.compile(r"\[(\w+)\] (\d+) days, \d+ cores: ([\d,]+) rows in ([\d.]+) s")


def aws(*args, raw=False):
    out = subprocess.run([AWS, *args, "--region", "us-east-1"], check=True, capture_output=True).stdout
    return out if raw else json.loads(out)


def arg(args, name):
    return args[args.index(name) + 1] if name in args else ""


def collect(bucket, cluster):
    groups = aws("emr", "describe-cluster", "--cluster-id", cluster)["Cluster"]["InstanceGroups"]
    core = next(g for g in groups if g["InstanceGroupType"] == "CORE")
    vcpus = aws("ec2", "describe-instance-types", "--instance-types", core["InstanceType"])[
        "InstanceTypes"][0]["VCpuInfo"]["DefaultVCpus"]
    nodes = core["RequestedInstanceCount"]
    master = f"emr:{cluster} {nodes}x{core['InstanceType']}"
    rows = []
    for step in aws("emr", "list-steps", "--cluster-id", cluster, "--step-states", "COMPLETED")["Steps"]:
        log = aws("s3", "cp", f"s3://{bucket}/logs/{cluster}/steps/{step['Id']}/stdout.gz", "-", raw=True)
        match = LINE.search(gzip.decompress(log).decode())
        if not match:
            continue
        job, days, rows_out, seconds = match.groups()
        args = step["Config"]["Args"]
        rows.append({"timestamp": step["Status"]["Timeline"]["EndDateTime"][:19], "job": job,
                     "label": arg(args, "--label"), "master": master, "cores": nodes * vcpus,
                     "days": days, "start": arg(args, "--start"), "end": arg(args, "--end"),
                     "seconds": seconds, "rows_out": rows_out.replace(",", "")})
    return sorted(rows, key=lambda r: r["timestamp"])


def main():
    bucket, clusters = sys.argv[1], sys.argv[2:]
    with RESULTS.open(newline="") as handle:
        reader = csv.DictReader(handle)
        fields, known = reader.fieldnames, {row["master"].split()[0] for row in reader}
    with RESULTS.open("a", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        for cluster in clusters:
            if f"emr:{cluster}" in known:
                print(f"{cluster}: already in results.csv")
                continue
            for row in collect(bucket, cluster):
                writer.writerow(row)
                print(f"{cluster}: {row['job']} {row['days']} days on {row['master'].split()[1]}: "
                      f"{int(row['rows_out']):,} rows in {row['seconds']} s")


if __name__ == "__main__":
    main()
