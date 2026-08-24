#!/usr/bin/env bash
# Create S3 bucket, Glue DB, an IAM role for the Glue job, upload the script, and create the job.
# Mirrors hands_on/aws_hudi/setup.sh — the difference is --datalake-formats delta.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION (e.g. export AWS_REGION=us-east-1)}"
: "${DELTA_BUCKET:?set DELTA_BUCKET to a globally-unique name (e.g. export DELTA_BUCKET=delta-lab-yourname)}"
DB=delta_lab
ROLE=GlueDeltaLabRole
JOB=delta-lab-job

ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ROLE_ARN="arn:aws:iam::${ACCOUNT}:role/${ROLE}"

echo "Region: $AWS_REGION  Bucket: $DELTA_BUCKET  Account: $ACCOUNT"
echo

echo "1/5  S3 bucket ..."
if [ "$AWS_REGION" = "us-east-1" ]; then
  aws s3api create-bucket --bucket "$DELTA_BUCKET" --region "$AWS_REGION" 2>/dev/null || echo "     (exists)"
else
  aws s3api create-bucket --bucket "$DELTA_BUCKET" --region "$AWS_REGION" \
    --create-bucket-configuration LocationConstraint="$AWS_REGION" 2>/dev/null || echo "     (exists)"
fi

echo "2/5  Glue database ..."
aws glue create-database --region "$AWS_REGION" --database-input "{\"Name\":\"$DB\"}" 2>/dev/null || echo "     (exists)"

echo "3/5  IAM role for the Glue job ..."
TRUST='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam create-role --role-name "$ROLE" --assume-role-policy-document "$TRUST" 2>/dev/null || echo "     (role exists)"
aws iam attach-role-policy --role-name "$ROLE" \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole 2>/dev/null || true
S3POL="{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:*\"],\"Resource\":[\"arn:aws:s3:::$DELTA_BUCKET\",\"arn:aws:s3:::$DELTA_BUCKET/*\"]}]}"
aws iam put-role-policy --role-name "$ROLE" --policy-name S3Access --policy-document "$S3POL"
echo "     waiting 10s for IAM role to propagate ..."
sleep 10

echo "4/5  Uploading the Glue script ..."
aws s3 cp delta_job.py "s3://$DELTA_BUCKET/scripts/delta_job.py"

echo "5/5  Creating the Glue job (Glue 4.0, --datalake-formats delta) ..."
aws glue create-job --region "$AWS_REGION" --name "$JOB" --role "$ROLE_ARN" \
  --glue-version "4.0" \
  --number-of-workers 2 --worker-type G.1X \
  --command "Name=glueetl,ScriptLocation=s3://$DELTA_BUCKET/scripts/delta_job.py,PythonVersion=3" \
  --default-arguments "{\"--datalake-formats\":\"delta\",\"--BUCKET\":\"$DELTA_BUCKET\",\"--job-language\":\"python\"}" \
  2>/dev/null || echo "     (job may already exist — re-run teardown.sh first to recreate)"

echo
echo "Run it:"
echo "  aws glue start-job-run --region $AWS_REGION --job-name $JOB --arguments '{\"--BUCKET\":\"$DELTA_BUCKET\"}'"
echo "  # watch:  aws glue get-job-runs --region $AWS_REGION --job-name $JOB --query 'JobRuns[0].JobRunState'"
echo "Then register + query the Delta table in Athena with query.sql.  Cleanup:  ./teardown.sh"
