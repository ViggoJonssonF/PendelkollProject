# Running the pipeline on AWS (EMR + S3)

Same workflow as lab 6: data and code go to S3, an EMR cluster runs the Spark jobs as
steps, results are written back to S3, and the cluster is terminated.

```
S3: data/raw  ->  EMR steps 01, 02, 03 (Spark on YARN)  ->  S3: data/bronze, silver, gold
```

## One-time setup

1. Start the AWS Academy Learner Lab, then open *AWS Details -> AWS CLI: Show* and paste
   the three lines into `~/.aws/credentials` (they expire when the lab session ends).
2. Create a bucket (bucket names are global, so add something unique):

   ```bash
   aws s3 mb s3://pendelkoll-<unique> --region us-east-1
   ```

3. Upload the raw data: only the archives and the four timetable files per day (~5 GB).

   ```bash
   aws s3 sync data/raw/sl s3://pendelkoll-<unique>/data/raw/sl \
     --exclude "*" --include "2026-*/TripUpdates.7z" --include "2026-*/static/*.txt"
   ```

## Run

```bash
bash cloud/emr.sh pendelkoll-<unique> 1 2026-09-15 2026-09-15 test   # small test: 1 node, 1 day
bash cloud/emr.sh pendelkoll-<unique> 2                               # all days, 2 core nodes
```

Our full run used `INSTANCE_TYPE=m5.xlarge bash cloud/emr.sh <bucket> 2` (1 primary + 2 core
nodes, about 1.5 hours).

Follow progress in the console (EMR -> Clusters -> Steps). Each job prints its runtime,
which ends up in `s3://<bucket>/logs/<cluster-id>/steps/<step-id>/stdout.gz`. Copy the
runtimes into `experiments/results.csv`:

```bash
python cloud/collect_timings.py pendelkoll-<unique> <cluster-id>
```

Download the gold table and load it into the app's database:

```bash
aws s3 sync s3://pendelkoll-<unique>/data/gold data/gold
```

## Limits of AWS Academy Learner Lab

The Learner Lab terminates any EMR cluster of 5 instances within about a minute. We tried
5 × m5.xlarge and 5 × m4.large, and the lab's own system user terminated both. Clusters of
3 instances (1 primary + 2 core nodes) run fine, so our cloud scaling experiment (E2) uses
1 and 2 workers. m5.large is not available on EMR 7.0; m4.large and m5.xlarge are.

## Cost

m4.large is about $0.13/hour per node including EMR, so a 3-node cluster costs about
$0.40/hour. S3 storage for ~6 GB is a few cents per month. When the course is over,
empty and delete the bucket (lab 6, "After the test").
