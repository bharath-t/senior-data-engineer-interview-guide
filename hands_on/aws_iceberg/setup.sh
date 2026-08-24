#!/usr/bin/env bash
# Create the S3 bucket, Glue database, and point Athena's result location at the bucket.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION (e.g. export AWS_REGION=us-east-1)}"
: "${ICEBERG_BUCKET:?set ICEBERG_BUCKET to a globally-unique name (e.g. export ICEBERG_BUCKET=iceberg-lab-yourname)}"
DB=iceberg_lab

echo "Region: $AWS_REGION   Bucket: $ICEBERG_BUCKET   Glue DB: $DB"
echo

echo "1/3  Creating S3 bucket ..."
if [ "$AWS_REGION" = "us-east-1" ]; then
  aws s3api create-bucket --bucket "$ICEBERG_BUCKET" --region "$AWS_REGION" 2>/dev/null \
    || echo "     (bucket may already exist / be owned by you)"
else
  aws s3api create-bucket --bucket "$ICEBERG_BUCKET" --region "$AWS_REGION" \
    --create-bucket-configuration LocationConstraint="$AWS_REGION" 2>/dev/null \
    || echo "     (bucket may already exist / be owned by you)"
fi

echo "2/3  Creating Glue database ..."
aws glue create-database --region "$AWS_REGION" \
  --database-input "{\"Name\":\"$DB\"}" 2>/dev/null \
  || echo "     (database may already exist)"

echo "3/3  Pointing Athena 'primary' workgroup output at s3://$ICEBERG_BUCKET/athena-results/ ..."
aws athena update-work-group --region "$AWS_REGION" --work-group primary \
  --configuration-updates "ResultConfigurationUpdates={OutputLocation=s3://$ICEBERG_BUCKET/athena-results/}" \
  2>/dev/null || echo "     (set the Athena query result location manually in the console if this failed)"

echo
echo "Done. Next:"
echo "  sed \"s|__BUCKET__|$ICEBERG_BUCKET|g\" iceberg.sql > iceberg.generated.sql"
echo "  Open Athena (engine v3), workgroup 'primary', and run iceberg.generated.sql top to bottom."
echo "  When finished:  ./teardown.sh"
