#!/usr/bin/env bash
# Delete the Glue job, IAM role, Glue database (+ its tables), and the S3 bucket.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION}"
: "${DELTA_BUCKET:?set DELTA_BUCKET}"
DB=delta_lab
ROLE=GlueDeltaLabRole
JOB=delta-lab-job

echo "1/4  Deleting Glue job ..."
aws glue delete-job --region "$AWS_REGION" --job-name "$JOB" 2>/dev/null || echo "     (job already gone)"

echo "2/4  Deleting IAM role ..."
aws iam delete-role-policy --role-name "$ROLE" --policy-name S3Access 2>/dev/null || true
aws iam detach-role-policy --role-name "$ROLE" \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole 2>/dev/null || true
aws iam delete-role --role-name "$ROLE" 2>/dev/null || echo "     (role already gone)"

echo "3/4  Deleting Glue database (and its tables) ..."
aws glue delete-database --region "$AWS_REGION" --name "$DB" 2>/dev/null || echo "     (database already gone)"

echo "4/4  Emptying + deleting S3 bucket ..."
aws s3 rm "s3://$DELTA_BUCKET" --recursive 2>/dev/null || true
aws s3api delete-bucket --bucket "$DELTA_BUCKET" --region "$AWS_REGION" 2>/dev/null \
  || echo "     (bucket already gone or not empty — check the console)"

echo
echo "Done. Verify in the console that the job, role, database, and bucket are gone."
