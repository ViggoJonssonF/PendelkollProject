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
set -euo pipefail
export MSYS_NO_PATHCONV=1  # Git Bash on Windows: do not rewrite /home/... paths

BUCKET=${1:?usage: cloud/emr.sh <bucket> [core-nodes] [start] [end] [label]}
NODES=${2:-2}
START=${3:-2026-09-14}
END=${4:-2026-10-09}
LABEL=${5:-${NODES}nodes}
TYPE=${INSTANCE_TYPE:-m4.large}
RELEASE=${RELEASE:-emr-7.0.0}
cd "$(dirname "$0")/.."

aws s3 cp cloud/bootstrap.sh "s3://$BUCKET/code/bootstrap.sh" --only-show-errors
aws s3 sync spark_jobs "s3://$BUCKET/code/spark_jobs" --exclude "*" --include "*.py" --delete --only-show-errors

# A fixed number of partitions, so runs with different cluster sizes split the work the
# same way (otherwise it depends on how many executors happen to be up at that moment).
step() {
  echo "Type=CUSTOM_JAR,Name=$1,ActionOnFailure=TERMINATE_CLUSTER,Jar=command-runner.jar,\
Args=[spark-submit,--deploy-mode,client,--conf,spark.default.parallelism=48,\
--conf,spark.executorEnv.TMPDIR=/mnt/tmp,/home/hadoop/pendelkoll/spark_jobs/$1.py,\
--data,s3://$BUCKET/data,--start,$START,--end,$END,--label,$LABEL]"
}

aws emr create-cluster --region us-east-1 \
  --name "pendelkoll-$LABEL" --release-label "$RELEASE" --applications Name=Spark \
  --instance-groups "InstanceGroupType=MASTER,InstanceCount=1,InstanceType=$TYPE" \
                    "InstanceGroupType=CORE,InstanceCount=$NODES,InstanceType=$TYPE" \
  --service-role EMR_DefaultRole --ec2-attributes InstanceProfile=EMR_EC2_DefaultRole \
  --log-uri "s3://$BUCKET/logs/" \
  --bootstrap-actions "Path=s3://$BUCKET/code/bootstrap.sh,Args=[$BUCKET]" \
  --steps "$(step 01_parse)" "$(step 02_stop_events)" "$(step 03_aggregate)" \
  --auto-terminate
