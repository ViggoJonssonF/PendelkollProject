#!/bin/bash
# EMR bootstrap action: runs on every node before Spark starts. Argument: the S3 bucket name.
set -euo pipefail
BUCKET=$1

# Python packages our jobs need on the workers (EMR already has PySpark).
sudo python3 -m pip install --quiet py7zr gtfs-realtime-bindings boto3

# Our job code, with the same layout as locally (jobs next to gtfs.py and common.py).
mkdir -p /home/hadoop/pendelkoll
aws s3 cp --recursive --quiet "s3://$BUCKET/code/spark_jobs" /home/hadoop/pendelkoll/spark_jobs

# Scratch space for unpacking one day's archive (~4.4 GB) on the large data disk,
# not the small root disk.
sudo mkdir -p /mnt/tmp
sudo chmod 1777 /mnt/tmp
