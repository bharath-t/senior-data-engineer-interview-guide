#!/usr/bin/env bash
# Drop the Iceberg tables, delete the Glue database, and empty + delete the S3 bucket.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION}"
: "${ICEBERG_BUCKET:?set ICEBERG_BUCKET}"
DB=iceberg_lab
RESULTS="s3://$ICEBERG_BUCKET/athena-results/"

echo "1/3  Dropping Iceberg tables via Athena (this also removes their data files) ..."
for t in events changes; do
  qid=$(aws athena start-query-execution --region "$AWS_REGION" \
        --query-string "DROP TABLE IF EXISTS $DB.$t" \
        --work-group primary \
        --result-configuration "OutputLocation=$RESULTS" \
        --query QueryExecutionId --output text 2>/dev/null) \
    && echo "     drop $t -> $qid" \
    || echo "     (could not submit drop for $t — will still delete the bucket)"
done
sleep 6

echo "2/3  Deleting Glue database ..."
aws glue delete-database --region "$AWS_REGION" --name "$DB" 2>/dev/null \
  || echo "     (database already gone)"

echo "3/3  Emptying + deleting S3 bucket ..."
aws s3 rm "s3://$ICEBERG_BUCKET" --recursive 2>/dev/null || true
aws s3api delete-bucket --bucket "$ICEBERG_BUCKET" --region "$AWS_REGION" 2>/dev/null \
  || echo "     (bucket already gone or not empty — check the console)"

echo
echo "Done. Verify in the console that s3://$ICEBERG_BUCKET no longer exists."
