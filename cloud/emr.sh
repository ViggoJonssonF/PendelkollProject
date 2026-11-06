#!/usr/bin/env bash
# Run the Spark pipeline on a temporary EMR cluster (the lab 6 workflow), then shut it down.
#
#   cloud/emr.sh <bucket> [core-nodes] [start] [end] [label]
#
# 1. Upload the job code and the bootstrap script to s3://<bucket>/code/.
# 2. Start 1 primary + <core-nodes> core nodes with Spark.
# 3. Run jobs 01, 02, 03 as EMR steps on s3://<bucket>/data.
# 4. The cluster terminates itself when the last step finishes, or when a step fails.
#
# Instance type: m4.large as in lab 6. Override with INSTANCE_TYPE=m5.xlarge cloud/emr.sh ...
# EMR release: emr-7.0.0 as in lab 6 (newer releases run PySpark on a different Python
# than the one bootstrap.sh installs packages into). Override with RELEASE=...
#
# Experiments (optional environment variables):
#   JOBS="01_parse"     which jobs to run (default: all three)
#   PARTITIONS=32       job 01's --partitions (default 0 = one task per day)
#   REPEATS=3           run the job list this many times
#   EXECUTORS="1 2 4"   each run uses exactly this many executors, one per core node
#                       (EXECUTOR_CORES=4, EXECUTOR_MEMORY=8g by default; use 2 and 4g on
#                       m4.large), so one cluster can measure 1, 2 and 4 workers
set -euo pipefail
export MSYS_NO_PATHCONV=1  # Git Bash on Windows: do not rewrite /home/... paths

BUCKET=${1:?usage: cloud/emr.sh <bucket> [core-nodes] [start] [end] [label]}
NODES=${2:-2}
START=${3:-2026-09-14}
END=${4:-2026-10-09}
LABEL=${5:-${NODES}nodes}
TYPE=${INSTANCE_TYPE:-m4.large}
RELEASE=${RELEASE:-emr-7.0.0}
JOBS=${JOBS:-01_parse 02_stop_events 03_aggregate}
PARTITIONS=${PARTITIONS:-0}
REPEATS=${REPEATS:-1}
EXECUTORS=${EXECUTORS:-all}
cd "$(dirname "$0")/.."

aws s3 cp cloud/bootstrap.sh "s3://$BUCKET/code/bootstrap.sh" --only-show-errors
aws s3 sync spark_jobs "s3://$BUCKET/code/spark_jobs" --exclude "*" --include "*.py" --delete --only-show-errors

# step <job> <executors> <repeat>
# A fixed number of partitions, so runs with different cluster sizes split the work the
# same way (otherwise it depends on how many executors happen to be up at that moment).
step() {
  local job=$1 executors=$2 repeat=$3 spark="" args="" label=$LABEL
  if [ "$executors" != all ]; then
    spark=",--conf,spark.dynamicAllocation.enabled=false,--num-executors,$executors,--executor-cores,${EXECUTOR_CORES:-4},--executor-memory,${EXECUTOR_MEMORY:-8g}"
    label="$label-${executors}workers"
  fi
  if [ "$job" = 01_parse ]; then
    args=",--partitions,$PARTITIONS"
  fi
  echo "Type=CUSTOM_JAR,Name=$job-$label-r$repeat,ActionOnFailure=TERMINATE_CLUSTER,Jar=command-runner.jar,\
Args=[spark-submit,--deploy-mode,client,--conf,spark.default.parallelism=48$spark,\
--conf,spark.executorEnv.TMPDIR=/mnt/tmp,/home/hadoop/pendelkoll/spark_jobs/$job.py,\
--data,s3://$BUCKET/data,--start,$START,--end,$END,--label,$label$args]"
}

STEPS=()
for repeat in $(seq "$REPEATS"); do
  for executors in $EXECUTORS; do
    for job in $JOBS; do
      STEPS+=("$(step "$job" "$executors" "$repeat")")
    done
  done
done

aws emr create-cluster --region us-east-1 \
  --name "pendelkoll-$LABEL" --release-label "$RELEASE" --applications Name=Spark \
  --instance-groups "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=$TYPE" \
                    "InstanceGroupType=CORE,InstanceCount=$NODES,InstanceType=$TYPE" \
  --service-role EMR_DefaultRole --ec2-attributes InstanceProfile=EMR_EC2_DefaultRole \
  --log-uri "s3://$BUCKET/logs/" \
  --bootstrap-actions "Path=s3://$BUCKET/code/bootstrap.sh,Args=[$BUCKET]" \
  --steps "${STEPS[@]}" \
  --auto-terminate
