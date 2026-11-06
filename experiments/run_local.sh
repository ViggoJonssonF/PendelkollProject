#!/usr/bin/env bash
# Local experiments E1, E2, E3 and E4 (free: they run in Docker on this machine).
# Every run appends a row to experiments/results.csv. Takes a few hours.
#
#   bash experiments/run_local.sh            # all experiments
#   bash experiments/run_local.sh E2 E1      # only some of them
# Leave the computer idle while it runs: other programs make the timings unreliable.
set -euo pipefail
WANTED=${*:-E4 E3 E2 E1}
want() { [[ " $WANTED " == *" $1 "* ]]; }
export MSYS_NO_PATHCONV=1  # Git Bash on Windows
cd "$(dirname "$0")/.."
DAY=2026-09-15             # a normal weekday, the same day we use on EMR

spark() {  # spark <job> <start> <end> <label> [extra job arguments]
  local job=$1 start=$2 end=$3 label=$4
  shift 4
  docker compose run --rm spark python "spark_jobs/$job.py" --master "local[*]" \
    --start "$start" --end "$end" --label "$label" "$@" 2>&1 | grep -o "\[$job\].*"  # Spark's progress bar shares the line
}

for repeat in 1 2 3; do
  if want E4; then  # one day: one task per day vs snapshots spread over 32 partitions
    spark 01_parse "$DAY" "$DAY" "E4 partitions=0" --partitions 0
    spark 01_parse "$DAY" "$DAY" "E4 partitions=32" --partitions 32
  fi
  if want E3; then  # the same day on one Python process, without Spark (raw -> silver)
    docker compose run --rm spark python -m experiments.baseline_python --date "$DAY" --label E3 2>&1 \
      | grep "stop events"
  fi
done

# E2 (local part): the same one-day job on 1, 2, 4, 8 and 16 cores of this machine.
want E2 && for repeat in 1 2 3; do
  for cores in 1 2 4 8 16; do
    docker compose run --rm spark python spark_jobs/01_parse.py --master "local[$cores]" \
      --start "$DAY" --end "$DAY" --label "E2 local cores=$cores" --partitions 32 2>&1 | grep -o "\[01_parse\].*"
  done
done

# E1: the whole pipeline on more and more days (the production setting, --partitions 0).
want E1 && for repeat in 1 2 3; do
  for end in 2026-09-14 2026-09-20 2026-09-29 2026-10-09; do  # 1, 7, 14 and 24 available days
    for job in 01_parse 02_stop_events 03_aggregate; do
      spark "$job" 2026-09-14 "$end" "E1"
    done
  done
done
